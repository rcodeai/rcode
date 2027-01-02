//! Internal in-memory `SessionStore` fallback (`AGT-DEC-02`).
//!
//! Used only when no `SessionStore` service is registered in the composition; the fallback keeps
//! message history for the lifetime of the agent runtime so minimal presets still work. It
//! provides the same exclusive per-session lease surface as a shared store, with process-local
//! exclusion (`AGT-API-07`, `PROTO-API-06`).

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::child_history_prefix;
use rcode_protocol::prompt_cache::SessionPromptCacheState;
use rcode_protocol::{
    session_metadata_keys, AgentId, AgentRecovery, ChildConversation, DialogMessage,
    ModelFieldPatch, ModelSpec, PrivateResultBuffer, PrivateToolResult, SessionId, SessionLease,
    SessionMeta, SessionModelConfig, SessionModelPatch, SessionPromptCache,
    SessionSettingsInitializer, SessionStore, StoreDeleteOutcome, StoreModelPatchOutcome,
    TurnMetricsPage, TurnMetricsRecord, TurnMetricsSummary, TurnMetricsTotals, TurnMetricsView,
    TURN_METRICS_PAGE_MAX_LIMIT,
};
use crate::MAX_TURN_METRICS_RECORD_IDS;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::util::lock_or_recover;

/// Extension identity reported by this fallback in `CoreError::External` (`PROTO-API-06`).
const EXTENSION_IDENTITY: &str = crate::SOURCE;

/// Store-layer external error carrying this extension's identity (`PROTO-API-06`, `CTR-ERR-01`).
fn external(message: String) -> CoreError {
    CoreError::External {
        extension: EXTENSION_IDENTITY.to_string(),
        message,
    }
}

fn apply_model_patch(meta: &mut SessionMeta, patch: SessionModelPatch) -> CoreResult<StoreModelPatchOutcome> {
        if matches!(&patch.primary, ModelFieldPatch::Prepend(_) | ModelFieldPatch::PrependReset(_) | ModelFieldPatch::SetResolved(_))
            || matches!(&patch.fallbacks, ModelFieldPatch::PrependReset(_)) {
            return Err(CoreError::Config("unresolved model patch".to_string()));
        }
        let requires_validation = matches!(&patch.primary, ModelFieldPatch::SetIfAbsent(_))
            || matches!(&patch.fallbacks, ModelFieldPatch::SetIfAbsent(_) | ModelFieldPatch::Prepend(_) | ModelFieldPatch::SetResolved(_));
        if requires_validation {
            SessionModelConfig::from_metadata(&meta.metadata)?;
        }
        let mut changed = false;

        match patch.primary {
            ModelFieldPatch::Preserve => {}
            ModelFieldPatch::Prepend(_) | ModelFieldPatch::PrependReset(_) | ModelFieldPatch::SetResolved(_) => unreachable!("unresolved patch rejected before mutation"),
            ModelFieldPatch::Clear => {
                changed |= meta.metadata.remove(session_metadata_keys::MODEL).is_some();
            }
            ModelFieldPatch::Set(model) => {
                let matches = meta
                    .metadata
                    .get(session_metadata_keys::MODEL)
                    .map_or(false, |raw| {
                        ModelSpec::parse(raw).map_or(false, |current| current == model)
                    });
                if !matches {
                    meta.metadata
                        .insert(session_metadata_keys::MODEL.to_string(), model.to_string());
                    changed = true;
                }
            }
            ModelFieldPatch::SetIfAbsent(model) => {
                if !meta.metadata.contains_key(session_metadata_keys::MODEL) {
                    meta.metadata
                        .insert(session_metadata_keys::MODEL.to_string(), model.to_string());
                    changed = true;
                }
            }
        }

        match patch.fallbacks {
            ModelFieldPatch::Preserve => {}
            ModelFieldPatch::Clear => {
                changed |= meta
                    .metadata
                    .remove(session_metadata_keys::MODEL_FALLBACKS)
                    .is_some();
            }
            ModelFieldPatch::Set(fallbacks) => {
                let matches = meta
                    .metadata
                    .get(session_metadata_keys::MODEL_FALLBACKS)
                    .map_or(false, |raw| {
                        ModelSpec::parse_list(raw).map_or(false, |current| current == fallbacks)
                    });
                if !matches {
                    meta.metadata.insert(
                        session_metadata_keys::MODEL_FALLBACKS.to_string(),
                        ModelSpec::format_list(&fallbacks),
                    );
                    changed = true;
                }
            }
            ModelFieldPatch::SetIfAbsent(fallbacks) => {
                if !meta.metadata.contains_key(session_metadata_keys::MODEL_FALLBACKS) {
                    meta.metadata.insert(
                        session_metadata_keys::MODEL_FALLBACKS.to_string(),
                        ModelSpec::format_list(&fallbacks),
                    );
                    changed = true;
                }
            }
            ModelFieldPatch::PrependReset(_) => unreachable!("unresolved patch rejected before mutation"),
            ModelFieldPatch::SetResolved(fallbacks) => {
                let current = SessionModelConfig::from_metadata(&meta.metadata)?;
                let mut unique = Vec::new();
                for model in fallbacks {
                    if current.primary.as_ref() != Some(&model) && !unique.contains(&model) {
                        unique.push(model);
                    }
                }
                let raw = ModelSpec::format_list(&unique);
                if meta.metadata.get(session_metadata_keys::MODEL_FALLBACKS) != Some(&raw) {
                    meta.metadata.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), raw);
                    changed = true;
                }
            }
            ModelFieldPatch::Prepend(mut fallbacks) => {
                let current = SessionModelConfig::from_metadata(&meta.metadata)?;
                fallbacks.extend(current.fallbacks);
                let mut unique = Vec::new();
                for model in fallbacks {
                    if current.primary.as_ref() != Some(&model) && !unique.contains(&model) {
                        unique.push(model);
                    }
                }
                let raw = ModelSpec::format_list(&unique);
                if meta.metadata.get(session_metadata_keys::MODEL_FALLBACKS) != Some(&raw) {
                    meta.metadata.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), raw);
                    changed = true;
                }
            }
        }

        Ok(StoreModelPatchOutcome {
            meta: meta.clone(),
            changed,
        })
}

fn apply_child_fork_locked(
    messages: &mut HashMap<AgentId, Vec<DialogMessage>>,
    source_agent: &AgentId,
    target_agent: &AgentId,
    active_call_ids: Option<Arc<[String]>>,
) -> CoreResult<()> {
    if source_agent == target_agent {
        return Err(external(
            "child fork source and target must differ".to_string(),
        ));
    }
    let source_history = messages
        .get(source_agent)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let child_history = child_history_prefix(source_history, active_call_ids.as_deref())
        .map_err(external)?
        .to_vec();
    messages.insert(target_agent.clone(), child_history);
    Ok(())
}

/// Runs one missing-only session settings initialization on a private candidate under the
/// already-held fallback lease (`PROTO-API-06`, `CQC-INV-90`). Returns `None` for a no-op.
fn initialize_session_settings_meta(
    authoritative: &SessionMeta,
    initializer: &dyn SessionSettingsInitializer,
) -> CoreResult<Option<SessionMeta>> {
    match authoritative.extra.get(session_metadata_keys::SESSION_SETTINGS) {
        None | Some(serde_json::Value::Object(_)) => {}
        Some(_) => {
            return Err(external(
                "reserved session settings must be a JSON object".to_string(),
            ))
        }
    }
    SessionModelConfig::from_metadata(&authoritative.metadata)?;

    let mut candidate = authoritative.clone();
    initializer.initialize(&mut candidate)?;

    match candidate.extra.get(session_metadata_keys::SESSION_SETTINGS) {
        None | Some(serde_json::Value::Object(_)) => {}
        Some(_) => {
            return Err(external(
                "reserved session settings must be a JSON object".to_string(),
            ))
        }
    }
    SessionModelConfig::from_metadata(&candidate.metadata)?;

    let mut merged = authoritative.clone();
    let mut changed = false;
    if let Some(serde_json::Value::Object(candidate_settings)) =
        candidate.extra.get(session_metadata_keys::SESSION_SETTINGS)
    {
        match merged.extra.get_mut(session_metadata_keys::SESSION_SETTINGS) {
            Some(serde_json::Value::Object(existing)) => {
                for (key, value) in candidate_settings {
                    if !existing.contains_key(key) {
                        existing.insert(key.clone(), value.clone());
                        changed = true;
                    }
                }
            }
            None => {
                if !candidate_settings.is_empty() {
                    merged.extra.insert(
                        session_metadata_keys::SESSION_SETTINGS.to_string(),
                        serde_json::Value::Object(candidate_settings.clone()),
                    );
                    changed = true;
                }
            }
            Some(_) => {
                return Err(external(
                    "reserved session settings must be a JSON object".to_string(),
                ))
            }
        }
    }
    for key in [session_metadata_keys::MODEL, session_metadata_keys::MODEL_FALLBACKS] {
        if !merged.metadata.contains_key(key) {
            if let Some(value) = candidate.metadata.get(key) {
                merged.metadata.insert(key.to_string(), value.clone());
                changed = true;
            }
        }
    }
    if !changed {
        return Ok(None);
    }
    SessionModelConfig::from_metadata(&merged.metadata)?;
    Ok(Some(merged))
}

type FallbackData = HashMap<(rcode_protocol::SessionDataOwner, rcode_protocol::DataNamespace), BTreeMap<String, rcode_protocol::DataEntry>>;

fn data_key_valid(key: &str) -> CoreResult<()> {
    if key.is_empty() || key.len() > 512 || key.contains('\0') {
        return Err(external("invalid session data key".to_string()));
    }
    Ok(())
}

fn data_owner_valid(owner: &rcode_protocol::SessionDataOwner) -> CoreResult<()> {
    if let rcode_protocol::SessionDataOwner::Agent(agent) = owner {
        let id = agent.0.as_str();
        if id.is_empty() || id == "." || id == ".." || !id.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')) {
            return Err(external("invalid session data owner".to_string()));
        }
    }
    Ok(())
}

fn data_expectation_matches(expected: rcode_protocol::DataExpectation, current: Option<&rcode_protocol::DataEntry>) -> bool {
    match expected {
        rcode_protocol::DataExpectation::Any => true,
        rcode_protocol::DataExpectation::Absent => current.is_none(),
        rcode_protocol::DataExpectation::Revision(revision) => current.is_some_and(|entry| entry.revision == revision),
    }
}

fn data_limit(resource: &str, limit: usize) -> CoreError {
    CoreError::LimitExceeded { resource: resource.to_string(), limit }
}

fn validate_fallback_namespace(namespace: &rcode_protocol::DataNamespace, entries: &BTreeMap<String, rcode_protocol::DataEntry>) -> CoreResult<()> {
    if entries.len() > 8192 { return Err(data_limit("session data keys", 8192)); }
    #[derive(serde::Serialize)]
    struct Key<'a> { key: &'a str, revision: u64, value: &'a serde_json::Value }
    #[derive(serde::Serialize)]
    struct Namespace<'a> { namespace: &'a str, keys: Vec<Key<'a>> }
    let keys = entries.iter().map(|(key, entry)| Key { key, revision: entry.revision, value: &entry.value }).collect();
    let bytes = serde_json::to_vec(&Namespace { namespace: namespace.as_str(), keys })
        .map_err(|_| external("invalid session data namespace".to_string()))?;
    if bytes.len() > 16 * 1024 * 1024 { return Err(data_limit("session data namespace bytes", 16 * 1024 * 1024)); }
    Ok(())
}

/// One process-local session's mutable state. Its exclusive lease is keyed by `SessionId` in the
/// store, so deletion and recreation cannot replace the lock while an operation is waiting.
struct SessionSlot {
    meta: Mutex<SessionMeta>,
    messages: Mutex<HashMap<AgentId, Vec<DialogMessage>>>,
    turn_metrics: Mutex<Vec<TurnMetricsRecord>>,
    child_conversations: Mutex<HashMap<AgentId, ChildConversation>>,
    recoveries: Mutex<HashMap<AgentId, AgentRecovery>>,
    blobs: Mutex<HashMap<AgentId, HashMap<String, rcode_protocol::AgentBlob>>>,
    data: Mutex<FallbackData>,
    private_results: Mutex<PrivateResultBuffer>,
    prompt_cache: Mutex<SessionPromptCacheState>,
}


/// Bounded, process-local session/message store used when no sibling storage extension exists.
pub(crate) struct InMemorySessionStore {
    sessions: Mutex<HashMap<SessionId, Arc<SessionSlot>>>,
    /// Weak references keep the lease identity stable for active holders/waiters without retaining
    /// a semaphore forever for every session ID ever used.
    leases: Arc<Mutex<HashMap<SessionId, Weak<Semaphore>>>>,
}

impl Default for InMemorySessionStore {
    fn default() -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
            leases: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl InMemorySessionStore {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn slot(&self, session_id: &SessionId) -> CoreResult<Arc<SessionSlot>> {
        lock_or_recover(&self.sessions)
            .get(session_id)
            .cloned()
            .ok_or_else(|| external(format!("session not found: {}", session_id.0)))
    }


    fn session_semaphore(&self, session_id: &SessionId) -> Arc<Semaphore> {
        let mut leases = lock_or_recover(&self.leases);
        match leases.get(session_id).and_then(Weak::upgrade) {
            Some(semaphore) => semaphore,
            None => {
                let semaphore = Arc::new(Semaphore::new(1));
                leases.insert(session_id.clone(), Arc::downgrade(&semaphore));
                semaphore
            }
        }
    }

    /// Acquires the stable exclusive gate for a session ID.
    async fn acquire_internal(&self, session_id: &SessionId) -> CoreResult<InMemorySessionGate> {
        let semaphore = self.session_semaphore(session_id);
        let permit = Arc::clone(&semaphore)
            .acquire_owned()
            .await
            .map_err(|_| external("session lease is unavailable".to_string()))?;
        Ok(InMemorySessionGate {
            session_id: session_id.clone(),
            leases: Arc::clone(&self.leases),
            semaphore,
            permit: Some(permit),
        })
    }
}

#[async_trait]
impl SessionStore for InMemorySessionStore {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        let _lease = self.acquire_internal(&meta.session_id).await?;
        let mut sessions = lock_or_recover(&self.sessions);
        if sessions.contains_key(&meta.session_id) {
            return Err(external(format!(
                "session already exists: {}",
                meta.session_id.0
            )));
        }
        sessions.insert(
            meta.session_id.clone(),
            Arc::new(SessionSlot {
                meta: Mutex::new(meta),
                messages: Mutex::new(HashMap::new()),
                turn_metrics: Mutex::new(Vec::new()),
                child_conversations: Mutex::new(HashMap::new()),
                recoveries: Mutex::new(HashMap::new()),
                blobs: Mutex::new(HashMap::new()),
                data: Mutex::new(HashMap::new()),
                private_results: Mutex::new(PrivateResultBuffer::default()),
                prompt_cache: Mutex::new(SessionPromptCacheState::default()),
            }),
        );
        Ok(())
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        let mut metas: Vec<SessionMeta> = lock_or_recover(&self.sessions)
            .values()
            .map(|slot| lock_or_recover(&slot.meta).clone())
            .collect();
        metas.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
        Ok(metas)
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        let _lease = self.acquire_internal(session_id).await?;
        let meta = {
            let sessions = lock_or_recover(&self.sessions);
            sessions
                .get(session_id)
                .map(|slot| lock_or_recover(&slot.meta).clone())
        };
        meta.ok_or_else(|| external(format!("session not found: {}", session_id.0)))
    }

    /// Atomically merges a metadata patch into the latest stored metadata under the session's
    /// internal lease: omitted keys survive, `Some` sets, and `None` deletes.
    ///
    /// Spec: STR-API-03, STR-API-05, STR-ACC-17, PROTO-API-06
    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: std::collections::BTreeMap<String, Option<String>>,
    ) -> CoreResult<SessionMeta> {
        let _lease = self.acquire_internal(session_id).await?;
        let slot = self.slot(session_id)?;
        let mut meta = lock_or_recover(&slot.meta);
        for (key, value) in metadata {
            match value {
                Some(value) => {
                    meta.metadata.insert(key, value);
                }
                None => {
                    meta.metadata.remove(&key);
                }
            }
        }
        Ok(meta.clone())
    }

    /// Applies explicit model field patches to the latest stored metadata (`PROTO-API-06`).
    /// Missing sessions are never created by this internally leased operation.
    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        let _lease = self.acquire_internal(session_id).await?;
        let slot = self.slot(session_id)?;
        let mut meta = lock_or_recover(&slot.meta);
        apply_model_patch(&mut meta, patch)
    }

    async fn patch_session_metadata_and_model(
        &self,
        session_id: &SessionId,
        metadata: std::collections::BTreeMap<String, Option<String>>,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        if metadata.contains_key(session_metadata_keys::MODEL)
            || metadata.contains_key(session_metadata_keys::MODEL_FALLBACKS) {
            return Err(CoreError::Config("reserved model keys must use model patch".to_string()));
        }
        let _lease = self.acquire_internal(session_id).await?;
        let slot = self.slot(session_id)?;
        let mut meta = lock_or_recover(&slot.meta);
        let mut candidate = meta.clone();
        for (key, value) in metadata {
            match value {
                Some(value) => { candidate.metadata.insert(key, value); }
                None => { candidate.metadata.remove(&key); }
            }
        }
        apply_model_patch(&mut candidate, patch)?;
        let changed = candidate != *meta;
        *meta = candidate;
        Ok(StoreModelPatchOutcome { meta: meta.clone(), changed })
    }

    /// Atomically initializes only missing session settings and model selections under the
    /// session's exclusive lease (`PROTO-API-06`, `CQC-INV-90`). Errors and no-ops write nothing.
    async fn initialize_session_settings(
        &self,
        session_id: &SessionId,
        initializer: &dyn SessionSettingsInitializer,
    ) -> CoreResult<StoreModelPatchOutcome> {
        let _lease = self.acquire_internal(session_id).await?;
        let slot = self.slot(session_id)?;
        let mut meta = lock_or_recover(&slot.meta);
        match initialize_session_settings_meta(&meta, initializer)? {
            Some(merged) => {
                *meta = merged.clone();
                Ok(StoreModelPatchOutcome { meta: merged, changed: true })
            }
            None => Ok(StoreModelPatchOutcome { meta: meta.clone(), changed: false }),
        }
    }

    /// Removes the session and reports whether it existed under the same-ID lease (`PROTO-API-06`).
    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<StoreDeleteOutcome> {
        let _lease = self.acquire_internal(session_id).await?;
        let slot = lock_or_recover(&self.sessions).remove(session_id);
        let Some(slot) = slot else {
            return Ok(StoreDeleteOutcome::NotFound);
        };

        lock_or_recover(&slot.messages).clear();
        lock_or_recover(&slot.turn_metrics).clear();
        lock_or_recover(&slot.child_conversations).clear();
        lock_or_recover(&slot.recoveries).clear();
        lock_or_recover(&slot.blobs).clear();
        lock_or_recover(&slot.data).clear();
        *lock_or_recover(&slot.private_results) = PrivateResultBuffer::default();
        *lock_or_recover(&slot.prompt_cache) = SessionPromptCacheState::default();
        Ok(StoreDeleteOutcome::Deleted)
    }

    async fn lease_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Arc<dyn SessionLease>> {
        let gate = self.acquire_internal(session_id).await?;
        let slot = self.slot(session_id)?;
        Ok(Arc::new(InMemorySessionLease {
            session_id: session_id.clone(),
            slot,
            gate: Mutex::new(Some(gate)),
        }))
    }

    async fn try_lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        let semaphore = self.session_semaphore(session_id);
        let permit = Arc::clone(&semaphore).try_acquire_owned().map_err(|_| CoreError::External {
            extension: "session_store".to_string(),
            message: "session is busy".to_string(),
        })?;
        let gate = InMemorySessionGate {
            session_id: session_id.clone(),
            leases: Arc::clone(&self.leases),
            semaphore,
            permit: Some(permit),
        };
        let slot = self.slot(session_id)?;
        Ok(Arc::new(InMemorySessionLease {
            session_id: session_id.clone(),
            slot,
            gate: Mutex::new(Some(gate)),
        }))
    }
}

/// Stable process-local lease for one session ID, shared by current, absent, and recreated slots.
struct InMemorySessionGate {
    session_id: SessionId,
    leases: Arc<Mutex<HashMap<SessionId, Weak<Semaphore>>>>,
    semaphore: Arc<Semaphore>,
    permit: Option<OwnedSemaphorePermit>,
}

impl Drop for InMemorySessionGate {
    fn drop(&mut self) {
        drop(self.permit.take());
        if Arc::strong_count(&self.semaphore) != 1 {
            return;
        }

        let mut leases = lock_or_recover(&self.leases);
        if Arc::strong_count(&self.semaphore) == 1
            && leases
                .get(&self.session_id)
                .map_or(false, |registered| {
                    registered.ptr_eq(&Arc::downgrade(&self.semaphore))
                })
        {
            leases.remove(&self.session_id);
        }
    }
}

/// Process-local exclusive lease backing the fallback store.
struct InMemorySessionLease {
    session_id: SessionId,
    slot: Arc<SessionSlot>,
    gate: Mutex<Option<InMemorySessionGate>>,
}

impl InMemorySessionLease {
    fn ensure_active(
        &self,
    ) -> CoreResult<MutexGuard<'_, Option<InMemorySessionGate>>> {
        let gate = lock_or_recover(&self.gate);
        if gate.is_none() {
            return Err(external(format!(
                "session lease already released: {}",
                self.session_id.0
            )));
        }
        Ok(gate)
    }

    fn with_active<T>(
        &self,
        operation: impl FnOnce() -> CoreResult<T>,
    ) -> CoreResult<T> {
        let _active = self.ensure_active()?;
        operation()
    }
}

impl Drop for InMemorySessionLease {
    fn drop(&mut self) {
        // Dropping the last handle releases process-local exclusion without an async flush.
        drop(lock_or_recover(&self.gate).take());
    }
}

#[async_trait]
impl SessionLease for InMemorySessionLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn route_metadata(&self) -> CoreResult<SessionMeta> {
        self.with_active(|| Ok(lock_or_recover(&self.slot.meta).clone()))
    }

    async fn data_get(&self, owner: &rcode_protocol::SessionDataOwner, namespace: &rcode_protocol::DataNamespace, key: &str) -> CoreResult<Option<rcode_protocol::DataEntry>> {
        self.with_active(|| {
            data_owner_valid(owner)?;
            data_key_valid(key)?;
            Ok(lock_or_recover(&self.slot.data).get(&(owner.clone(), namespace.clone())).and_then(|entries| entries.get(key)).cloned())
        })
    }

    async fn data_contains(&self, owner: &rcode_protocol::SessionDataOwner, namespace: &rcode_protocol::DataNamespace, key: &str) -> CoreResult<bool> {
        Ok(self.data_get(owner, namespace, key).await?.is_some())
    }

    async fn data_keys(&self, owner: &rcode_protocol::SessionDataOwner, namespace: &rcode_protocol::DataNamespace) -> CoreResult<Vec<String>> {
        self.with_active(|| {
            data_owner_valid(owner)?;
            Ok(lock_or_recover(&self.slot.data).get(&(owner.clone(), namespace.clone())).map(|entries| entries.keys().cloned().collect()).unwrap_or_default())
        })
    }

    async fn data_set(&self, owner: &rcode_protocol::SessionDataOwner, namespace: &rcode_protocol::DataNamespace, key: &str, expectation: rcode_protocol::DataExpectation, value: serde_json::Value) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        self.with_active(|| {
            data_owner_valid(owner)?;
            data_key_valid(key)?;
            let mut data = lock_or_recover(&self.slot.data);
            let identity = (owner.clone(), namespace.clone());
            let current = data.get(&identity).and_then(|entries| entries.get(key));
            if !data_expectation_matches(expectation, current) {
                return Ok(rcode_protocol::DataMutationOutcome::Conflict { current: current.cloned() });
            }
            let revision = match current { Some(entry) => entry.revision.checked_add(1).ok_or_else(|| external("session data revision overflow".to_string()))?, None => 1 };
            let encoded = serde_json::to_vec(&value).map_err(|_| external("invalid session data value".to_string()))?;
            if encoded.len() > 1024 * 1024 { return Err(data_limit("session data value bytes", 1024 * 1024)); }
            let entry = rcode_protocol::DataEntry { value, revision };
            let mut candidate = data.get(&identity).cloned().unwrap_or_default();
            candidate.insert(key.to_string(), entry.clone());
            validate_fallback_namespace(namespace, &candidate)?;
            data.insert(identity, candidate);
            Ok(rcode_protocol::DataMutationOutcome::Applied(rcode_protocol::DataCommit { applied: rcode_protocol::DataApplied::Set(entry) }))
        })
    }

    async fn data_remove(&self, owner: &rcode_protocol::SessionDataOwner, namespace: &rcode_protocol::DataNamespace, key: &str, expectation: rcode_protocol::DataExpectation) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        self.with_active(|| {
            data_owner_valid(owner)?;
            data_key_valid(key)?;
            let mut data = lock_or_recover(&self.slot.data);
            let identity = (owner.clone(), namespace.clone());
            let current = data.get(&identity).and_then(|entries| entries.get(key));
            if !data_expectation_matches(expectation, current) { return Ok(rcode_protocol::DataMutationOutcome::Conflict { current: current.cloned() }); }
            if current.is_none() { return Ok(rcode_protocol::DataMutationOutcome::Unchanged); }
            let entries = data.get_mut(&identity).expect("existing namespace");
            entries.remove(key);
            if entries.is_empty() { data.remove(&identity); }
            Ok(rcode_protocol::DataMutationOutcome::Applied(rcode_protocol::DataCommit { applied: rcode_protocol::DataApplied::Removed }))
        })
    }

    async fn data_clear(&self, owner: &rcode_protocol::SessionDataOwner, namespace: &rcode_protocol::DataNamespace) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        self.with_active(|| {
            data_owner_valid(owner)?;
            let Some(entries) = lock_or_recover(&self.slot.data).remove(&(owner.clone(), namespace.clone())) else { return Ok(rcode_protocol::DataMutationOutcome::Unchanged); };
            Ok(rcode_protocol::DataMutationOutcome::Applied(rcode_protocol::DataCommit { applied: rcode_protocol::DataApplied::Cleared { removed: entries.len() } }))
        })
    }

    // Spec: PROTO-API-16
    async fn put_private_result(&self, result: &PrivateToolResult) -> CoreResult<bool> {
        self.with_active(|| lock_or_recover(&self.slot.private_results).put(result))
    }

    // Spec: PROTO-API-16
    async fn get_private_result(&self, id: &str) -> CoreResult<Option<PrivateToolResult>> {
        self.with_active(|| lock_or_recover(&self.slot.private_results).get(id))
    }

    async fn load_agent_blob(&self, agent_id: &AgentId, namespace: &str) -> CoreResult<Option<rcode_protocol::AgentBlob>> {
        self.with_active(|| {
            Ok(lock_or_recover(&self.slot.blobs)
                .get(agent_id).and_then(|entries| entries.get(namespace)).cloned())
        })
    }

    async fn save_agent_blob(&self, agent_id: &AgentId, namespace: &str, expected_revision: Option<u64>, blob: &rcode_protocol::AgentBlob) -> CoreResult<bool> {
        self.with_active(|| {
            let mut blobs = lock_or_recover(&self.slot.blobs);
            let current = blobs.get(agent_id).and_then(|entries| entries.get(namespace));
            if current.map(|value| value.revision) != expected_revision {
                return Err(external("agent blob revision conflict".to_string()));
            }
            let next = match expected_revision {
                None => 1,
                Some(revision) => revision.checked_add(1)
                    .ok_or_else(|| external("agent blob revision overflow".to_string()))?,
            };
            if blob.revision != next {
                return Err(external("invalid agent blob revision".to_string()));
            }
            blobs.entry(agent_id.clone()).or_default().insert(namespace.to_owned(), blob.clone());
            Ok(true)
        })
    }

    async fn append_message(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<()> {
        self.with_active(|| {
            lock_or_recover(&self.slot.messages)
                .entry(agent_id.clone())
                .or_default()
                .push(message);
            Ok(())
        })
    }

    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        self.with_active(|| {
            Ok(lock_or_recover(&self.slot.messages)
                .get(agent_id)
                .cloned()
                .unwrap_or_default())
        })
    }

    async fn load_prompt_cache(
        &self,
        agent_id: &AgentId,
    ) -> CoreResult<Vec<SessionPromptCache>> {
        self.with_active(|| {
            Ok(lock_or_recover(&self.slot.prompt_cache).records(agent_id))
        })
    }

    async fn store_prompt_cache(
        &self,
        agent_id: &AgentId,
        records: &[SessionPromptCache],
    ) -> CoreResult<bool> {
        self.with_active(|| {
            match lock_or_recover(&self.slot.prompt_cache).merge(agent_id, records) {
                Ok(_) => Ok(true),
                Err(_) => Err(external("prompt cache merge rejected".to_string())),
            }
        })
    }

    async fn fork_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()> {
        self.with_active(|| {
            let mut messages = lock_or_recover(&self.slot.messages);
            let mut blobs = lock_or_recover(&self.slot.blobs);
            let snapshot = messages.get(source_agent).cloned().unwrap_or_default();
            let inherited = blobs.get(source_agent).cloned();
            messages.insert(target_agent.clone(), snapshot);
            blobs.remove(target_agent);
            if let Some(inherited) = inherited {
                blobs.insert(target_agent.clone(), inherited);
            }
            Ok(())
        })
    }
    async fn fork_child_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
        active_call_ids: Option<Arc<[String]>>,
    ) -> CoreResult<()> {
        self.with_active(|| {
            let mut messages = lock_or_recover(&self.slot.messages);
            apply_child_fork_locked(&mut messages, source_agent, target_agent, active_call_ids)?;
            let mut blobs = lock_or_recover(&self.slot.blobs);
            let inherited = blobs.get(source_agent).cloned();
            blobs.remove(target_agent);
            if let Some(inherited) = inherited {
                blobs.insert(target_agent.clone(), inherited);
            }
            Ok(())
        })
    }
    async fn record_turn_metrics(&self, record: &TurnMetricsRecord) -> CoreResult<bool> {
        self.with_active(|| {
            record.validate_intervals().map_err(|_| {
                external("turn metrics intervals are invalid".to_string())
            })?;
            let mut records = lock_or_recover(&self.slot.turn_metrics);
            if records
                .iter()
                .any(|existing| existing.record_id == record.record_id)
            {
                return Ok(true);
            }
            records.push(record.clone());
            Ok(true)
        })
    }

    async fn summarize_turn_metrics(&self) -> CoreResult<Option<TurnMetricsSummary>> {
        self.with_active(|| {
            let records = lock_or_recover(&self.slot.turn_metrics);
            let mut summary = TurnMetricsSummary {
                subagent_totals: Some(TurnMetricsTotals::default()),
                ..TurnMetricsSummary::default()
            };
            for record in records.iter() {
                summary.push(record);
            }
            Ok(Some(summary))
        })
    }


    /// Loads an append-ordered page of the session's terminal execution journal.
    async fn load_turn_metrics_page(
        &self,
        after_record_id: Option<&str>,
        limit: usize,
    ) -> CoreResult<Option<TurnMetricsPage>> {
        self.with_active(|| {
            if !(1..=TURN_METRICS_PAGE_MAX_LIMIT).contains(&limit) {
                return Err(external("invalid turn metrics page limit".to_string()));
            }

            let records = lock_or_recover(&self.slot.turn_metrics);
            let start = match after_record_id {
                Some(cursor) => records
                    .iter()
                    .position(|record| record.record_id.as_str() == cursor)
                    .map(|index| index + 1)
                    .ok_or_else(|| external("turn metrics cursor not found".to_string()))?,
                None => 0,
            };
            let end = start.saturating_add(limit).min(records.len());
            let next_cursor = if end < records.len() {
                Some(records[end - 1].record_id.clone())
            } else {
                None
            };
            let page_records = records[start..end]
                .iter()
                .cloned()
                .map(TurnMetricsView::from)
                .collect();

            Ok(Some(TurnMetricsPage {
                records: page_records,
                next_cursor,
            }))
        })
    }
    /// Loads exactly the requested journal records, in append order.
    async fn load_turn_metrics_by_record_ids(
        &self,
        record_ids: &[String],
    ) -> CoreResult<Option<Vec<TurnMetricsView>>> {
        self.with_active(|| {
            if record_ids.len() > MAX_TURN_METRICS_RECORD_IDS {
                return Err(CoreError::LimitExceeded {
                    resource: "turn_metrics_record_ids".to_string(),
                    limit: MAX_TURN_METRICS_RECORD_IDS,
                });
            }

            let mut requested: HashSet<&str> =
                record_ids.iter().map(String::as_str).collect();
            if requested.is_empty() {
                return Ok(Some(Vec::new()));
            }

            let records = lock_or_recover(&self.slot.turn_metrics);
            let matching = records
                .iter()
                .filter(|record| requested.remove(record.record_id.as_str()))
                .cloned()
                .map(TurnMetricsView::from)
                .collect();
            Ok(Some(matching))
        })
    }


    async fn register_child_conversation(
        &self,
        child: &ChildConversation,
    ) -> CoreResult<bool> {
        self.with_active(|| {
            let mut children = lock_or_recover(&self.slot.child_conversations);
            match children.get(&child.child_agent_id) {
                Some(existing)
                    if existing.child_agent_id == child.child_agent_id
                        && existing.parent_agent_id == child.parent_agent_id
                        && existing.role == child.role
                        && existing.title == child.title
                        && existing.context_mode == child.context_mode
                        && existing.created_at == child.created_at =>
                {
                    Ok(true)
                }
                Some(_) => Err(external(
                    "child conversation registration conflicts".to_string(),
                )),
                None => {
                    children.insert(child.child_agent_id.clone(), child.clone());
                    Ok(true)
                }
            }
        })
    }

    async fn register_named_child_conversation(
        &self,
        child: &ChildConversation,
        fork: Option<(&AgentId, Option<Arc<[String]>>)>,
    ) -> CoreResult<bool> {
        self.with_active(|| {
            let mut children = lock_or_recover(&self.slot.child_conversations);
            if let Some(existing) = children.get(&child.child_agent_id) {
                if existing.child_agent_id == child.child_agent_id
                    && existing.parent_agent_id == child.parent_agent_id
                    && existing.role == child.role
                    && existing.title == child.title
                    && existing.context_mode == child.context_mode
                    && existing.created_at == child.created_at
                {
                    return Ok(true);
                }
                return Err(external(
                    "child conversation registration conflicts".to_string(),
                ));
            }
            let title = child
                .title
                .as_deref()
                .map(str::trim)
                .filter(|title| !title.is_empty());
            if let Some(title) = title {
                let conflict = children.values().any(|existing| {
                    existing
                        .title
                        .as_deref()
                        .map(str::trim)
                        .filter(|title| !title.is_empty())
                        == Some(title)
                });
                if conflict {
                    return Err(external(
                        "child conversation title conflicts".to_string(),
                    ));
                }
            }
            if let Some((source_agent, active_call_ids)) = fork {
                let mut messages = lock_or_recover(&self.slot.messages);
                apply_child_fork_locked(
                    &mut messages,
                    source_agent,
                    &child.child_agent_id,
                    active_call_ids,
                )?;
                let mut blobs = lock_or_recover(&self.slot.blobs);
                let inherited = blobs.get(source_agent).cloned();
                blobs.remove(&child.child_agent_id);
                if let Some(inherited) = inherited {
                    blobs.insert(child.child_agent_id.clone(), inherited);
                }
            }
            children.insert(child.child_agent_id.clone(), child.clone());
            Ok(true)
        })
    }
    async fn record_child_resume(
        &self,
        child_agent_id: &AgentId,
        resumed_at: u64,
    ) -> CoreResult<bool> {
        self.with_active(|| {
            let mut children = lock_or_recover(&self.slot.child_conversations);
            let child = children.get_mut(child_agent_id).ok_or_else(|| {
                external("child conversation is not registered".to_string())
            })?;
            child.resumed_at = Some(resumed_at);
            Ok(true)
        })
    }

    async fn load_child_conversation(
        &self,
        child_agent_id: &AgentId,
    ) -> CoreResult<Option<ChildConversation>> {
        self.with_active(|| {
            Ok(lock_or_recover(&self.slot.child_conversations)
                .get(child_agent_id)
                .cloned())
        })
    }
    /// Lists registered child identities once in exact identity order.
    async fn list_child_conversations(&self) -> CoreResult<Option<Vec<ChildConversation>>> {
        self.with_active(|| {
            let children = lock_or_recover(&self.slot.child_conversations);
            let mut registrations: Vec<_> = children.values().cloned().collect();
            registrations.sort_by(|left, right| {
                left.child_agent_id.0.cmp(&right.child_agent_id.0)
            });
            Ok(Some(registrations))
        })
    }

    /// Loads one agent's recovery record under the bound lease; missing and unsupported return
    /// `None` (`PROTO-API-06`). Never forks recovery data.
    async fn load_agent_recovery(
        &self,
        agent_id: &AgentId,
    ) -> CoreResult<Option<AgentRecovery>> {
        self.with_active(|| {
            let recovery = lock_or_recover(&self.slot.recoveries)
                .get(agent_id)
                .cloned();
            if let Some(record) = &recovery {
                if crate::recovery::validate_agent_recovery(
                    record,
                    &self.session_id,
                    agent_id,
                )
                .is_err()
                {
                    return Err(external("agent recovery record is invalid".to_string()));
                }
            }
            Ok(recovery)
        })
    }

    /// Atomically replaces one agent's recovery record under the bound lease (`PROTO-API-06`).
    async fn store_agent_recovery(
        &self,
        agent_id: &AgentId,
        recovery: &AgentRecovery,
    ) -> CoreResult<bool> {
        self.with_active(|| {
            if crate::recovery::validate_agent_recovery(
                recovery,
                &self.session_id,
                agent_id,
            )
            .is_err()
            {
                return Err(external("agent recovery record is invalid".to_string()));
            }
            lock_or_recover(&self.slot.recoveries)
                .insert(agent_id.clone(), recovery.clone());
            Ok(true)
        })
    }

    async fn release(&self) -> CoreResult<()> {
        drop(lock_or_recover(&self.gate).take());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::CoreError;
    use rcode_protocol::{
        ToolCallRequest, ToolCallResult, TurnCompletionStatus, TurnId, TurnMetricCount,
        TurnMetricsTotals,
    };

    fn session_meta(id: &str) -> SessionMeta {
        SessionMeta {
            session_id: SessionId::new(id),
            title: Some("original".to_string()),
            directory: None,
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: std::collections::BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }

    struct SettingsInit<F> {
        calls: Arc<std::sync::atomic::AtomicUsize>,
        apply: F,
    }

    impl<F> SessionSettingsInitializer for SettingsInit<F>
    where
        F: Fn(&mut SessionMeta) -> CoreResult<()> + Send + Sync,
    {
        fn initialize(&self, meta: &mut SessionMeta) -> CoreResult<()> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            (self.apply)(meta)
        }
    }

    fn settings_init<F>(
        calls: &Arc<std::sync::atomic::AtomicUsize>,
        apply: F,
    ) -> SettingsInit<F>
    where
        F: Fn(&mut SessionMeta) -> CoreResult<()> + Send + Sync,
    {
        SettingsInit { calls: Arc::clone(calls), apply }
    }

    struct ConcurrentFallbackInitializer {
        calls: Arc<std::sync::atomic::AtomicUsize>,
        provider: &'static str,
        unique_key: &'static str,
        other_key: &'static str,
        saw_other: Arc<std::sync::atomic::AtomicBool>,
    }

    impl SessionSettingsInitializer for ConcurrentFallbackInitializer {
        fn initialize(&self, meta: &mut SessionMeta) -> CoreResult<()> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut settings = meta
                .extra
                .get(session_metadata_keys::SESSION_SETTINGS)
                .and_then(serde_json::Value::as_object)
                .cloned()
                .unwrap_or_default();
            if settings.contains_key(self.other_key) {
                self.saw_other
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            settings.insert(
                "agent_runtime.default_provider".to_string(),
                serde_json::json!(self.provider),
            );
            settings.insert(self.unique_key.to_string(), serde_json::json!(self.provider));
            meta.extra.insert(
                session_metadata_keys::SESSION_SETTINGS.to_string(),
                serde_json::Value::Object(settings),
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

    fn turn_metrics_record(agent_id: AgentId) -> TurnMetricsRecord {
        let empty_count = TurnMetricCount {
            known_sum: 0,
            reported_responses: 0,
            overflowed: false,
        };
        TurnMetricsRecord {
            record_id: "record-1".to_string(),
            parent_record_id: None,
            agent_id,
            turn_id: TurnId::new("turn-1"),
            status: TurnCompletionStatus::Completed,
            completed_at_ms: 2,
            duration_ms: 1,
            totals: TurnMetricsTotals {
                completed_responses: 0,
                tool_successes: 0,
                tool_failures: 0,
                input_tokens: empty_count,
                output_tokens: empty_count,
                cache_read_input_tokens: empty_count,
                cache_write_input_tokens: empty_count,
                uncached_input_tokens: empty_count,
                cache_usage: None,
                stream_output: None,
                request_output: None,
            },
            intervals: Vec::new(),
            response_ledger: false,
        }
    }
    fn external_identity(error: &CoreError) -> &str {
        match error {
            CoreError::External { extension, .. } => extension.as_str(),
            other => panic!("expected CoreError::External, got {other:?}"),
        }
    }

    /// `PROTO-API-06`: duplicate create fails without overwriting metadata or history.
    #[tokio::test]
    async fn duplicate_create_rejects_without_overwriting_metadata_or_history() {
        let store = InMemorySessionStore::new();
        let original = session_meta("s1");
        let session_id = original.session_id.clone();
        let agent_id = AgentId::new("agent-a");
        store
            .create_session(original)
            .await
            .expect("create original session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease original session");
        lease
            .append_message(&agent_id, DialogMessage::user("hello", 1))
            .await
            .expect("append history");
        lease.release().await.expect("release lease");

        let mut duplicate = session_meta("s1");
        duplicate.title = Some("replacement".to_string());
        store
            .create_session(duplicate)
            .await
            .expect_err("duplicate create must fail");

        let sessions = store.list_sessions().await.expect("list sessions");
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].title.as_deref(), Some("original"));
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease original session");
        let history = lease
            .load_messages(&agent_id)
            .await
            .expect("history remains readable");
        assert_eq!(history, vec![DialogMessage::user("hello", 1)]);
        lease.release().await.expect("release lease");
    }

    /// `PROTO-API-06`: deletion reports whether it removed a session and clears stored state.
    #[tokio::test]
    async fn delete_reports_outcome_and_clears_existing_state() {
        let store = InMemorySessionStore::new();
        let missing = SessionId::new("missing");
        assert_eq!(
            store
                .delete_session(&missing)
                .await
                .expect("deleting a missing session succeeds"),
            StoreDeleteOutcome::NotFound
        );
        assert_eq!(
            store
                .delete_session(&missing)
                .await
                .expect("repeated delete succeeds"),
            StoreDeleteOutcome::NotFound
        );

        let created = session_meta("s1");
        let session_id = created.session_id.clone();
        let agent_id = AgentId::new("agent-a");
        store
            .create_session(created)
            .await
            .expect("create session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");
        lease
            .append_message(&agent_id, DialogMessage::user("hello", 1))
            .await
            .expect("append history");

        let cache_record = SessionPromptCache {
            version: 1,
            binding: rcode_protocol::PromptCacheBinding {
                version: 1,
                digest: format!("{:064x}", 1),
            },
            strategy: rcode_protocol::PromptCacheStrategy::Implicit,
            usage: None,
        };
        assert!(lease
            .store_prompt_cache(&agent_id, std::slice::from_ref(&cache_record))
            .await
            .expect("store prompt cache"));
        lease.release().await.expect("release lease");

        assert_eq!(
            store
                .delete_session(&session_id)
                .await
                .expect("delete existing session"),
            StoreDeleteOutcome::Deleted
        );
        assert!(store.list_sessions().await.expect("list").is_empty());
        let error = store
            .lease_session(&session_id)
            .await
            .err()
            .expect("deleted session lease must be gone");
        assert_eq!(external_identity(&error), EXTENSION_IDENTITY);
        assert_eq!(
            store
                .delete_session(&session_id)
                .await
                .expect("deleting the already-removed session succeeds"),
            StoreDeleteOutcome::NotFound
        );

        store
            .create_session(session_meta("s1"))
            .await
            .expect("a deleted session ID may be created again");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease re-created session");
        assert!(
            lease
                .load_messages(&agent_id)
                .await
                .expect("re-created session has an empty history")
                .is_empty(),
            "delete must not leave prior agent history behind"
        );
        assert!(
            lease
                .load_prompt_cache(&agent_id)
                .await
                .expect("re-created session has an empty prompt cache")
                .is_empty(),
            "delete must not leave prior agent cache behind"
        );
        lease.release().await.expect("release lease");
    }
    #[tokio::test]
    async fn absent_delete_and_create_wait_on_the_same_session_id_lease() {
        let store = InMemorySessionStore::new();
        let session_id = SessionId::new("raced");
        let gate = store
            .acquire_internal(&session_id)
            .await
            .expect("hold absent session ID lease");

        let mut delete = Box::pin(store.delete_session(&session_id));
        tokio::select! {
            biased;
            result = &mut delete => panic!("absent delete bypassed the ID lease: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        let mut create = Box::pin(store.create_session(session_meta("raced")));
        tokio::select! {
            biased;
            result = &mut create => panic!("create bypassed the ID lease: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }

        drop(gate);
        let (deleted, created) = tokio::join!(delete, create);
        assert_eq!(
            deleted.expect("absent delete completes"),
            StoreDeleteOutcome::NotFound
        );
        created.expect("create follows the absent delete");
        assert_eq!(
            store
                .list_sessions()
                .await
                .expect("list sessions")
                .iter()
                .map(|meta| meta.session_id.clone())
                .collect::<Vec<_>>(),
            vec![session_id]
        );
    }

    #[tokio::test]
    async fn competing_deletes_remove_a_session_only_once() {
        let store = InMemorySessionStore::new();
        let session_id = SessionId::new("competing-delete");
        store
            .create_session(session_meta(&session_id.0))
            .await
            .expect("create session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("hold session lease");

        let mut first = Box::pin(store.delete_session(&session_id));
        tokio::select! {
            biased;
            result = &mut first => panic!("first delete bypassed the held lease: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        let mut second = Box::pin(store.delete_session(&session_id));
        tokio::select! {
            biased;
            result = &mut second => panic!("second delete bypassed the held lease: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }

        lease.release().await.expect("release session lease");
        let (first, second) = tokio::join!(first, second);
        let mut outcomes = [
            first.expect("first delete succeeds"),
            second.expect("second delete succeeds"),
        ];
        outcomes.sort_by_key(|outcome| match outcome {
            StoreDeleteOutcome::Deleted => 0,
            StoreDeleteOutcome::NotFound => 1,
        });
        assert_eq!(
            outcomes,
            [StoreDeleteOutcome::Deleted, StoreDeleteOutcome::NotFound]
        );
    }

    #[tokio::test]
    async fn delete_then_recreate_preserves_the_replacement_slot() {
        let store = InMemorySessionStore::new();
        let session_id = SessionId::new("delete-recreate");
        store
            .create_session(session_meta(&session_id.0))
            .await
            .expect("create original session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("hold original session lease");
        let agent_id = AgentId::new("agent-a");
        lease
            .append_message(&agent_id, DialogMessage::user("old history", 1))
            .await
            .expect("append original history");

        let mut delete = Box::pin(store.delete_session(&session_id));
        tokio::select! {
            biased;
            result = &mut delete => panic!("delete bypassed the held lease: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        let mut replacement = session_meta(&session_id.0);
        replacement.title = Some("replacement".to_string());
        let mut create = Box::pin(store.create_session(replacement));
        tokio::select! {
            biased;
            result = &mut create => panic!("re-create bypassed the held lease: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }

        lease.release().await.expect("release original session lease");
        let (deleted, created) = tokio::join!(delete, create);
        assert_eq!(
            deleted.expect("delete original session"),
            StoreDeleteOutcome::Deleted
        );
        created.expect("recreate the same ID after deletion");

        let replacement = store
            .load_session(&session_id)
            .await
            .expect("load replacement session");
        assert_eq!(replacement.title.as_deref(), Some("replacement"));
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease replacement session");
        assert!(
            lease
                .load_messages(&agent_id)
                .await
                .expect("load replacement history")
                .is_empty(),
            "delete cleanup must not leak history into the replacement"
        );
        lease.release().await.expect("release replacement lease");
    }

    // Spec: PROTO-API-01, PROTO-API-06
    #[tokio::test]
    async fn preset_tail_merges_atomically_with_latest_fallbacks() {
        let store = InMemorySessionStore::new();
        let mut meta = session_meta("preset-patch");
        meta.metadata.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), "p/old:default,p/tail:default".to_string());
        let session_id = meta.session_id.clone();
        store.create_session(meta).await.unwrap();
        let primary = ModelSpec::parse("p/main:default").unwrap();
        let tail = ModelSpec::parse("p/tail:default").unwrap();
        let outcome = store.patch_session_metadata_and_model(
            &session_id,
            [("note".to_string(), Some("kept".to_string()))].into_iter().collect(),
            SessionModelPatch {
                primary: ModelFieldPatch::Set(primary.clone()),
                fallbacks: ModelFieldPatch::Prepend(vec![tail.clone(), primary]),
            },
        ).await.unwrap();
        let models = SessionModelConfig::from_metadata(&outcome.meta.metadata).unwrap();
        assert_eq!(models.fallbacks, vec![tail, ModelSpec::parse("p/old:default").unwrap()]);
        assert_eq!(outcome.meta.metadata.get("note").map(String::as_str), Some("kept"));
        let new_primary = ModelSpec::parse("p/new:default").unwrap();
        store.patch_session_model(&session_id, SessionModelPatch {
            primary: ModelFieldPatch::Set(new_primary.clone()),
            fallbacks: ModelFieldPatch::Preserve,
        }).await.unwrap();
        let outcome = store.patch_session_metadata_and_model(
            &session_id,
            Default::default(),
            SessionModelPatch {
                primary: ModelFieldPatch::Preserve,
                fallbacks: ModelFieldPatch::SetResolved(vec![
                    new_primary, ModelSpec::parse("p/old:default").unwrap(),
                    ModelSpec::parse("p/old:default").unwrap(),
                ]),
            },
        ).await.unwrap();
        assert_eq!(outcome.meta.metadata.get(session_metadata_keys::MODEL_FALLBACKS).map(String::as_str), Some("p/old:default"));
    }

    #[tokio::test]
    async fn session_model_patches_merge_fields_and_preserve_other_metadata() {
        let store = InMemorySessionStore::new();
        let mut meta = session_meta("model-patch");
        meta.metadata.insert("user.key".to_string(), "keep".to_string());
        let session_id = meta.session_id.clone();
        store.create_session(meta).await.expect("create session");

        let primary = ModelSpec::parse("provider/main:default").expect("parse primary model");
        let fallbacks = vec![
            ModelSpec::parse("provider/fallback-a:default").expect("parse fallback model"),
            ModelSpec::parse("provider/fallback-b:default").expect("parse fallback model"),
        ];
        let (primary_result, fallback_result) = tokio::join!(
            store.patch_session_model(
                &session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(primary.clone()),
                    fallbacks: ModelFieldPatch::Preserve,
                },
            ),
            store.patch_session_model(
                &session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Preserve,
                    fallbacks: ModelFieldPatch::Set(fallbacks.clone()),
                },
            ),
        );
        assert!(primary_result.expect("set primary model").changed);
        assert!(fallback_result.expect("set model fallbacks").changed);

        let unchanged = store
            .patch_session_model(
                &session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(primary.clone()),
                    fallbacks: ModelFieldPatch::Set(fallbacks.clone()),
                },
            )
            .await
            .expect("repeat identical model patch");
        assert!(!unchanged.changed);
        assert_eq!(
            unchanged.meta.metadata.get(session_metadata_keys::MODEL),
            Some(&primary.to_string())
        );
        assert_eq!(
            unchanged
                .meta
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS),
            Some(&ModelSpec::format_list(&fallbacks))
        );
        assert_eq!(
            unchanged.meta.metadata.get("user.key").map(String::as_str),
            Some("keep")
        );

        let cleared = store
            .patch_session_model(
                &session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Clear,
                    fallbacks: ModelFieldPatch::Clear,
                },
            )
            .await
            .expect("clear model selections");
        assert!(cleared.changed);
        assert!(!cleared
            .meta
            .metadata
            .contains_key(session_metadata_keys::MODEL));
        assert!(!cleared
            .meta
            .metadata
            .contains_key(session_metadata_keys::MODEL_FALLBACKS));
        assert_eq!(
            cleared.meta.metadata.get("user.key").map(String::as_str),
            Some("keep")
        );

        let empty_fallbacks = store
            .patch_session_model(
                &session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Preserve,
                    fallbacks: ModelFieldPatch::Set(Vec::new()),
                },
            )
            .await
            .expect("empty fallbacks are stored as a present empty string");
        assert!(empty_fallbacks.changed);
        assert_eq!(
            empty_fallbacks
                .meta
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("")
        );
        assert!(!empty_fallbacks
            .meta
            .metadata
            .contains_key(session_metadata_keys::MODEL));

        let repeated_empty = store
            .patch_session_model(
                &session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Preserve,
                    fallbacks: ModelFieldPatch::Set(Vec::new()),
                },
            )
            .await
            .expect("repeating present empty fallbacks is a no-op");
        assert!(!repeated_empty.changed);
        assert_eq!(repeated_empty.meta, empty_fallbacks.meta);

        let conditional = store
            .patch_session_model(
                &session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::SetIfAbsent(primary.clone()),
                    fallbacks: ModelFieldPatch::SetIfAbsent(fallbacks.clone()),
                },
            )
            .await
            .expect("conditional init fills only absent keys");
        assert!(conditional.changed);
        assert_eq!(
            conditional.meta.metadata.get(session_metadata_keys::MODEL),
            Some(&primary.to_string())
        );
        assert_eq!(
            conditional
                .meta
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some(""),
            "a present empty fallback list stays empty"
        );

        let repeated_conditional = store
            .patch_session_model(
                &session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::SetIfAbsent(ModelSpec::parse("ignored/primary:default")
                        .expect("parse ignored primary")),
                    fallbacks: ModelFieldPatch::SetIfAbsent(vec![ModelSpec::parse(
                        "ignored/fallback:default",
                    )
                    .expect("parse ignored fallback")]),
                },
            )
            .await
            .expect("set-if-absent preserves present values");
        assert!(!repeated_conditional.changed);
        assert_eq!(repeated_conditional.meta, conditional.meta);

        let cleared_fallbacks = store
            .patch_session_model(
                &session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Preserve,
                    fallbacks: ModelFieldPatch::Clear,
                },
            )
            .await
            .expect("low-level clear removes the fallback key");
        assert!(cleared_fallbacks.changed);
        assert!(!cleared_fallbacks
            .meta
            .metadata
            .contains_key(session_metadata_keys::MODEL_FALLBACKS));

        let refilled_fallbacks = store
            .patch_session_model(
                &session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Preserve,
                    fallbacks: ModelFieldPatch::SetIfAbsent(fallbacks.clone()),
                },
            )
            .await
            .expect("set-if-absent fills the cleared fallback key");
        assert!(refilled_fallbacks.changed);
        assert_eq!(
            refilled_fallbacks
                .meta
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS),
            Some(&ModelSpec::format_list(&fallbacks))
        );

        let invalid_session_id = SessionId::new("invalid-legacy-model-patch");
        let mut invalid_meta = session_meta(&invalid_session_id.0);
        invalid_meta
            .metadata
            .insert(session_metadata_keys::MODEL.to_string(), "legacy/suffixless".to_string());
        store
            .create_session(invalid_meta.clone())
            .await
            .expect("create invalid legacy session");
        let invalid = store
            .patch_session_model(
                &invalid_session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::SetIfAbsent(primary.clone()),
                    fallbacks: ModelFieldPatch::SetIfAbsent(vec![ModelSpec::parse(
                        "ignored/fallback:default",
                    )
                    .expect("parse ignored fallback")]),
                },
            )
            .await
            .expect_err("conditional init validates existing model metadata");
        assert!(matches!(invalid, CoreError::Config(_)));
        let stored_invalid = store
            .list_sessions()
            .await
            .expect("list invalid legacy session")
            .into_iter()
            .find(|meta| meta.session_id == invalid_session_id)
            .expect("invalid session remains");
        assert_eq!(
            stored_invalid, invalid_meta,
            "rejected conditional patch leaves metadata unchanged"
        );

        let missing = SessionId::new("missing-model-patch");
        assert!(store
            .patch_session_model(
                &missing,
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(primary),
                    fallbacks: ModelFieldPatch::Preserve,
                },
            )
            .await
            .is_err());
        let listed = store.list_sessions().await.expect("list sessions");
        assert_eq!(
            listed.len(),
            2,
            "patching a missing session must not create it"
        );
        assert!(
            !listed.iter().any(|meta| meta.session_id == missing),
            "patching a missing session must not create it"
        );
    }

    #[tokio::test]
    async fn deleting_a_session_drops_its_fallback_metrics() {
        let store = InMemorySessionStore::new();
        let meta = session_meta("s1");
        let session_id = meta.session_id.clone();
        store.create_session(meta).await.expect("create session");

        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");
        let record = turn_metrics_record(AgentId::new("agent-a"));
        assert!(lease
            .record_turn_metrics(&record)
            .await
            .expect("record metrics"));
        assert!(lease
            .record_turn_metrics(&record)
            .await
            .expect("duplicate record is idempotent"));
        assert_eq!(
            lease
                .summarize_turn_metrics()
                .await
                .expect("summary")
                .expect("supported journal")
                .root_turns,
            1
        );
        lease.release().await.expect("release lease");

        store
            .delete_session(&session_id)
            .await
            .expect("delete session");
        store
            .create_session(session_meta("s1"))
            .await
            .expect("recreate session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease recreated session");
        assert_eq!(
            lease
                .summarize_turn_metrics()
                .await
                .expect("summary")
                .expect("supported empty journal")
                .root_turns,
            0
        );
        lease.release().await.expect("release lease");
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

    /// `PROTO-API-16`: fallback private results are session-local, collision-safe, deleted with
    /// the session, and rejected through a released lease.
    #[tokio::test]
    async fn private_results_are_session_local_collision_safe_and_release_fenced() {
        let store = InMemorySessionStore::new();
        let meta = session_meta("s1");
        let session_id = meta.session_id.clone();
        store.create_session(meta).await.expect("create session");
        store
            .create_session(session_meta("s2"))
            .await
            .expect("create other session");

        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");
        let first = private_tool_result("amber-fox-glow", "agent-a", "retained payload", true);
        assert_eq!(
            lease
                .get_private_result("amber-fox-glow")
                .await
                .expect("missing result"),
            None
        );
        assert!(lease.put_private_result(&first).await.expect("store result"));
        assert_eq!(
            lease
                .get_private_result("amber-fox-glow")
                .await
                .expect("load result"),
            Some(first.clone())
        );
        let mut collision = first.clone();
        collision.text = "replacement payload".to_string();
        assert!(!lease
            .put_private_result(&collision)
            .await
            .expect("collision reported"));
        assert_eq!(
            lease
                .get_private_result("amber-fox-glow")
                .await
                .expect("collision preserved"),
            Some(first.clone())
        );
        let invalid = private_tool_result("Invalid ID", "agent-a", "invalid payload", true);
        assert!(lease.put_private_result(&invalid).await.is_err());

        lease
            .fork_messages(&AgentId::new("agent-a"), &AgentId::new("child-a"))
            .await
            .expect("fork history");
        assert_eq!(
            lease
                .get_private_result("amber-fox-glow")
                .await
                .expect("fork keeps session result"),
            Some(first.clone())
        );

        let other = store
            .lease_session(&SessionId::new("s2"))
            .await
            .expect("lease other session");
        assert_eq!(
            other
                .get_private_result("amber-fox-glow")
                .await
                .expect("other session miss"),
            None
        );
        other.release().await.expect("release other lease");

        lease.release().await.expect("release lease");
        assert!(lease.get_private_result("amber-fox-glow").await.is_err());
        assert!(lease.put_private_result(&first).await.is_err());

        store
            .delete_session(&session_id)
            .await
            .expect("delete session");
        store
            .create_session(session_meta("s1"))
            .await
            .expect("recreate session");
        let recreated = store
            .lease_session(&session_id)
            .await
            .expect("lease recreated session");
        assert_eq!(
            recreated
                .get_private_result("amber-fox-glow")
                .await
                .expect("deleted result is not restored"),
            None
        );
        recreated.release().await.expect("release recreated lease");
    }

    #[tokio::test]
    async fn released_lease_rejects_turn_metrics_operations() {
        let store = InMemorySessionStore::new();
        let meta = session_meta("s1");
        let session_id = meta.session_id.clone();
        store.create_session(meta).await.expect("create session");

        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");
        lease.release().await.expect("release lease");

        let error = lease
            .record_turn_metrics(&turn_metrics_record(AgentId::new("agent-a")))
            .await
            .expect_err("released lease must reject metric writes");
        assert_eq!(external_identity(&error), EXTENSION_IDENTITY);
        let error = lease
            .summarize_turn_metrics()
            .await
            .expect_err("released lease must reject metric summaries");
        assert_eq!(external_identity(&error), EXTENSION_IDENTITY);

        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease unchanged session");
        assert_eq!(
            lease
                .summarize_turn_metrics()
                .await
                .expect("summary")
                .expect("supported empty journal")
                .root_turns,
            0
        );
        lease.release().await.expect("release lease");
    }

    #[tokio::test]
    async fn turn_metrics_page_preserves_append_order_and_exact_cursor() {
        let store = InMemorySessionStore::new();
        let meta = session_meta("s1");
        let session_id = meta.session_id.clone();
        store.create_session(meta).await.expect("create session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");

        let empty = lease
            .load_turn_metrics_page(None, 1)
            .await
            .expect("read empty journal")
            .expect("page reads are supported");
        assert!(empty.records.is_empty());
        assert!(empty.next_cursor.is_none());

        let mut child = turn_metrics_record(AgentId::new("s1.agent-child"));
        child.record_id = "child-record".to_string();
        child.parent_record_id = Some("root-record".to_string());
        let mut root = turn_metrics_record(AgentId::new("s1.agent-0"));
        root.record_id = "root-record".to_string();
        assert!(lease
            .record_turn_metrics(&child)
            .await
            .expect("append child record"));
        assert!(lease
            .record_turn_metrics(&root)
            .await
            .expect("append root record"));

        let first = lease
            .load_turn_metrics_page(None, 1)
            .await
            .expect("read first page")
            .expect("page reads are supported");
        assert_eq!(first.records.len(), 1);
        assert_eq!(first.records[0].record.record_id, "child-record");
        assert_eq!(
            first.records[0].record.agent_id,
            AgentId::new("s1.agent-child")
        );
        assert_eq!(first.next_cursor.as_deref(), Some("child-record"));

        let mut later_child = turn_metrics_record(AgentId::new("s1.agent-child-2"));
        later_child.record_id = "later-child-record".to_string();
        later_child.parent_record_id = Some("root-record".to_string());
        assert!(lease
            .record_turn_metrics(&later_child)
            .await
            .expect("append later child record"));

        let second = lease
            .load_turn_metrics_page(first.next_cursor.as_deref(), 1)
            .await
            .expect("continue page")
            .expect("page reads are supported");
        assert_eq!(second.records.len(), 1);
        assert_eq!(second.records[0].record.record_id, "root-record");
        assert_eq!(
            second.records[0].record.agent_id,
            AgentId::new("s1.agent-0")
        );
        assert_eq!(second.next_cursor.as_deref(), Some("root-record"));

        let third = lease
            .load_turn_metrics_page(second.next_cursor.as_deref(), 1)
            .await
            .expect("read appended record")
            .expect("page reads are supported");
        assert_eq!(third.records.len(), 1);
        assert_eq!(
            third.records[0].record.record_id,
            "later-child-record"
        );
        assert!(third.next_cursor.is_none());

        for invalid_limit in [0, rcode_protocol::TURN_METRICS_PAGE_MAX_LIMIT + 1] {
            let error = lease
                .load_turn_metrics_page(None, invalid_limit)
                .await
                .expect_err("invalid page limit must fail");
            assert_eq!(external_identity(&error), EXTENSION_IDENTITY);
        }
        let error = lease
            .load_turn_metrics_page(Some("unknown-record"), 1)
            .await
            .expect_err("unknown cursor must fail");
        assert_eq!(external_identity(&error), EXTENSION_IDENTITY);

        lease.release().await.expect("release lease");
        let error = lease
            .load_turn_metrics_page(None, 1)
            .await
            .expect_err("released lease must reject page reads");
        assert_eq!(external_identity(&error), EXTENSION_IDENTITY);
    }

    #[test]
    fn in_flight_journal_work_holds_the_release_guard() {
        let session_id = SessionId::new("s1");
        let leases = Arc::new(Mutex::new(HashMap::new()));
        let semaphore = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&semaphore)
            .try_acquire_owned()
            .expect("acquire test lease");
        lock_or_recover(&leases).insert(session_id.clone(), Arc::downgrade(&semaphore));
        let gate = InMemorySessionGate {
            session_id: session_id.clone(),
            leases,
            semaphore,
            permit: Some(permit),
        };
        let slot = Arc::new(SessionSlot {
            meta: Mutex::new(session_meta("s1")),
            messages: Mutex::new(HashMap::new()),
            turn_metrics: Mutex::new(Vec::new()),
            child_conversations: Mutex::new(HashMap::new()),
            recoveries: Mutex::new(HashMap::new()),
            blobs: Mutex::new(HashMap::new()),
            data: Mutex::new(HashMap::new()),
            private_results: Mutex::new(PrivateResultBuffer::default()),
            prompt_cache: Mutex::new(SessionPromptCacheState::default()),
        });
        let lease = Arc::new(InMemorySessionLease {
            session_id,
            slot,
            gate: Mutex::new(Some(gate)),
        });
        let operation_lease = Arc::clone(&lease);
        let record = turn_metrics_record(AgentId::new("agent-a"));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (finish_tx, finish_rx) = std::sync::mpsc::channel();
        let operation = std::thread::spawn(move || {
            operation_lease.with_active(|| {
                lock_or_recover(&operation_lease.slot.turn_metrics).push(record);
                entered_tx.send(()).expect("signal in-flight journal write");
                finish_rx.recv().expect("finish in-flight journal write");
                Ok(true)
            })
        });

        entered_rx.recv().expect("journal operation entered guard");
        assert!(matches!(
            lease.gate.try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ));
        finish_tx.send(()).expect("finish journal operation");
        assert!(operation.join().expect("journal operation thread").is_ok());
        assert!(lease.gate.try_lock().is_ok());
    }

    /// `PROTO-API-06`: missing-session operations are external errors carrying the store identity.
    #[tokio::test]
    async fn missing_session_operations_return_external_with_store_identity() {
        let store = InMemorySessionStore::new();
        let session_id = SessionId::new("nowhere");

        let error = store
            .load_session(&session_id)
            .await
            .expect_err("load of a missing session must fail");
        assert_eq!(external_identity(&error), EXTENSION_IDENTITY);

        let error = store
            .lease_session(&session_id)
            .await
            .err()
            .expect("lease of a missing session must fail");
        assert_eq!(external_identity(&error), EXTENSION_IDENTITY);

        assert!(
            store.list_sessions().await.expect("list").is_empty(),
            "failed operations must not create a session"
        );
    }

    /// `PROTO-API-06`: a missing agent in an existing session is not a session error.
    #[tokio::test]
    async fn missing_agent_in_existing_session_loads_empty_history() {
        let store = InMemorySessionStore::new();
        let created = session_meta("s1");
        let session_id = created.session_id.clone();
        store
            .create_session(created)
            .await
            .expect("create session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");
        let missing_agent = AgentId::new("missing-agent");
        let empty = lease
            .load_messages(&missing_agent)
            .await
            .expect("a missing agent is not a session error");
        assert!(empty.is_empty());

        let present_agent = AgentId::new("present-agent");
        lease
            .append_message(&present_agent, DialogMessage::user("hi", 1))
            .await
            .expect("append to a new agent in an existing session");
        let history = lease
            .load_messages(&present_agent)
            .await
            .expect("load newly written history");
        assert_eq!(history, vec![DialogMessage::user("hi", 1)]);
        assert!(
            lease
                .load_messages(&missing_agent)
                .await
                .expect("missing agent remains empty")
                .is_empty()
        );
        lease.release().await.expect("release lease");
    }


    #[tokio::test]
    async fn fallback_prompt_cache_rejects_malformed_update_without_replacing_valid_record() {
        let store = InMemorySessionStore::new();
        let meta = session_meta("s1");
        let session_id = meta.session_id.clone();
        let agent_id = AgentId::new("agent-a");
        store.create_session(meta).await.expect("create session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");
        let valid = SessionPromptCache {
            version: 1,
            binding: rcode_protocol::PromptCacheBinding {
                version: 1,
                digest: format!("{:064x}", 1),
            },
            strategy: rcode_protocol::PromptCacheStrategy::Implicit,
            usage: None,
        };
        assert!(lease
            .store_prompt_cache(&agent_id, std::slice::from_ref(&valid))
            .await
            .expect("store valid cache record"));

        let malformed = SessionPromptCache {
            version: 1,
            binding: rcode_protocol::PromptCacheBinding {
                version: 1,
                digest: "invalid".to_string(),
            },
            strategy: rcode_protocol::PromptCacheStrategy::Implicit,
            usage: None,
        };
        let error = lease
            .store_prompt_cache(&agent_id, std::slice::from_ref(&malformed))
            .await
            .expect_err("malformed cache update must be rejected");
        assert_eq!(external_identity(&error), EXTENSION_IDENTITY);
        match error {
            CoreError::External { message, .. } => {
                assert_eq!(message, "prompt cache merge rejected")
            }
            other => panic!("expected cache-local CoreError::External, got {other:?}"),
        }
        assert_eq!(
            lease
                .load_prompt_cache(&agent_id)
                .await
                .expect("load prior valid cache record"),
            vec![valid]
        );
        lease.release().await.expect("release lease");
    }
    #[tokio::test]
    async fn proto_acc_23_nonblocking_fallback_lease_reports_busy() {
        let store = InMemorySessionStore::new();
        let meta = session_meta("try-lease");
        let session = meta.session_id.clone();
        store.create_session(meta).await.unwrap();
        let held = store.lease_session(&session).await.unwrap();
        assert!(matches!(store.try_lease_session(&session).await, Err(CoreError::External { extension, message }) if extension == "session_store" && message == "session is busy"));
        held.release().await.unwrap();
        let next = store.try_lease_session(&session).await.unwrap();
        next.release().await.unwrap();
        assert!(store.try_lease_session(&SessionId::new("missing")).await.is_err());
    }

    #[tokio::test]
    async fn proto_acc_23_fallback_session_data_cas_fork_and_delete() {
        use rcode_protocol::{DataExpectation, DataMutationOutcome, DataNamespace, SessionDataOwner};
        let store = Arc::new(InMemorySessionStore::new());
        let meta = session_meta("session-data");
        let session = meta.session_id.clone();
        let parent = AgentId::new("parent");
        let child = AgentId::new("child");
        let owner = SessionDataOwner::Agent(parent.clone());
        let namespace = DataNamespace::new("runtime", "state").unwrap();
        store.create_session(meta).await.unwrap();
        let lease = store.lease_session(&session).await.unwrap();
        assert!(matches!(lease.data_set(&owner, &namespace, "z", DataExpectation::Absent, serde_json::Value::Null).await.unwrap(), DataMutationOutcome::Applied(_)));
        assert!(matches!(lease.data_set(&owner, &namespace, "z", DataExpectation::Absent, serde_json::json!(1)).await.unwrap(), DataMutationOutcome::Conflict { current: Some(_) }));
        assert!(matches!(lease.data_set(&owner, &namespace, "a", DataExpectation::Any, serde_json::json!(2)).await.unwrap(), DataMutationOutcome::Applied(_)));
        assert_eq!(lease.data_keys(&owner, &namespace).await.unwrap(), vec!["a", "z"]);
        lease.fork_child_messages(&parent, &child, None).await.unwrap();
        assert!(!lease.data_contains(&SessionDataOwner::Agent(child), &namespace, "z").await.unwrap());
        assert!(matches!(lease.data_remove(&owner, &namespace, "z", DataExpectation::Revision(2)).await.unwrap(), DataMutationOutcome::Conflict { .. }));
        assert!(lease.data_set(&owner, &namespace, "bad\0key", DataExpectation::Any, serde_json::Value::Null).await.is_err());
        lease.release().await.unwrap();
        assert!(lease.data_get(&owner, &namespace, "z").await.is_err());
        store.delete_session(&session).await.unwrap();
        store.create_session(session_meta("session-data")).await.unwrap();
        let lease = store.lease_session(&session).await.unwrap();
        assert!(lease.data_keys(&owner, &namespace).await.unwrap().is_empty());
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn child_context_blob_lease_reacquisition_rejects_stale_writes() {
        let store = InMemorySessionStore::new();
        let meta = session_meta("phase2-child-lease");
        let session = meta.session_id.clone();
        let parent = AgentId::new("parent");
        let child = AgentId::new("child");
        let sibling = AgentId::new("sibling");
        let parent_blob = rcode_protocol::AgentBlob { version: 1, revision: 1, payload: b"parent".to_vec() };
        let child_blob = rcode_protocol::AgentBlob { version: 1, revision: 1, payload: b"child".to_vec() };
        let sibling_blob = rcode_protocol::AgentBlob { version: 1, revision: 1, payload: b"sibling".to_vec() };
        let stale_blob = rcode_protocol::AgentBlob { version: 1, revision: 2, payload: b"stale".to_vec() };
        store.create_session(meta).await.unwrap();
        let stale = store.lease_session(&session).await.unwrap();
        for (agent, blob) in [(&parent, &parent_blob), (&child, &child_blob), (&sibling, &sibling_blob)] {
            assert!(stale.save_agent_blob(agent, "context", None, blob).await.unwrap());
        }
        stale.release().await.unwrap();

        let reattached = store.lease_session(&session).await.unwrap();
        assert!(stale.save_agent_blob(&child, "context", Some(1), &stale_blob).await.is_err());
        assert_eq!(reattached.load_agent_blob(&child, "context").await.unwrap(), Some(child_blob));
        assert_eq!(reattached.load_agent_blob(&parent, "context").await.unwrap(), Some(parent_blob));
        assert_eq!(reattached.load_agent_blob(&sibling, "context").await.unwrap(), Some(sibling_blob));
        reattached.release().await.unwrap();
    }

    #[tokio::test]
    async fn fallback_agent_blob_cas_fork_and_deletion_proto_api_06() {
        let store = Arc::new(InMemorySessionStore::new());
        let meta = session_meta("blob-session");
        let session = meta.session_id.clone();
        store.create_session(meta).await.unwrap();
        let lease = store.lease_session(&session).await.unwrap();
        let parent = AgentId::new("parent");
        let child = AgentId::new("child");
        let sibling = AgentId::new("sibling");
        let first = rcode_protocol::AgentBlob { version: 0, revision: 1, payload: vec![0, 255] };
        let second = rcode_protocol::AgentBlob { version: 7, revision: 2, payload: vec![3] };
        assert!(lease.save_agent_blob(&parent, "opaque/path", None, &first).await.unwrap());
        assert!(lease.save_agent_blob(&parent, "opaque/path", None, &first).await.is_err());
        assert!(lease.save_agent_blob(&parent, "opaque/path", Some(1), &first).await.is_err());
        assert!(lease.save_agent_blob(&parent, "opaque/path", Some(1), &second).await.unwrap());
        lease.append_message(&parent, DialogMessage::user("history", 1)).await.unwrap();
        lease.fork_child_messages(&parent, &child, None).await.unwrap();
        assert_eq!(lease.load_agent_blob(&child, "opaque/path").await.unwrap(), Some(second.clone()));
        assert_eq!(lease.load_agent_blob(&sibling, "opaque/path").await.unwrap(), None);
        lease.append_message(&parent, DialogMessage::assistant("", vec![ToolCallRequest {
            id: "active".to_string(), name: "tool".to_string(), arguments: serde_json::Map::new(),
        }], 2)).await.unwrap();
        lease.fork_child_messages(&parent, &sibling, Some(Arc::from(["active".to_string()]))).await.unwrap();
        assert_eq!(lease.load_agent_blob(&sibling, "opaque/path").await.unwrap(), Some(second.clone()));
        assert_eq!(lease.load_messages(&sibling).await.unwrap(), vec![DialogMessage::user("history", 1)]);
        assert!(lease.fork_child_messages(&parent, &child, Some(Arc::from(["absent".to_string()]))).await.is_err());
        assert_eq!(lease.load_agent_blob(&child, "opaque/path").await.unwrap(), Some(second));
        lease.release().await.unwrap();
        assert!(lease.load_agent_blob(&parent, "opaque/path").await.is_err());
        store.delete_session(&session).await.unwrap();
        store.create_session(session_meta("blob-session")).await.unwrap();
        let recreated = store.lease_session(&session).await.unwrap();
        assert_eq!(recreated.load_agent_blob(&parent, "opaque/path").await.unwrap(), None);
        recreated.release().await.unwrap();
    }

    #[tokio::test]
    async fn fallback_exact_fork_copies_blobs_and_replaces_stale_target_blobs() {
        let store = InMemorySessionStore::new();
        let meta = session_meta("exact-blob-fork");
        let session = meta.session_id.clone();
        store.create_session(meta).await.unwrap();
        let lease = store.lease_session(&session).await.unwrap();
        let source = AgentId::new("source");
        let target = AgentId::new("target");
        let blob_less_source = AgentId::new("blob-less-source");

        let context_blob = rcode_protocol::AgentBlob {
            version: 1,
            revision: 1,
            payload: br#"{"notes":{"entries":["keep"]},"projection":{"logical_start":4}}"#.to_vec(),
        };
        let extra_blob = rcode_protocol::AgentBlob {
            version: 2,
            revision: 1,
            payload: vec![9, 8, 7],
        };
        let stale_blob = rcode_protocol::AgentBlob {
            version: 5,
            revision: 1,
            payload: vec![0, 0, 0],
        };
        assert!(lease.save_agent_blob(&source, "context_management", None, &context_blob).await.unwrap());
        // Advance the source context revision so fork copies the current revision, not an initial one.
        let updated_context_blob = rcode_protocol::AgentBlob {
            version: 1,
            revision: 2,
            payload: context_blob.payload.clone(),
        };
        assert!(lease.save_agent_blob(&source, "context_management", Some(1), &updated_context_blob).await.unwrap());
        assert!(lease.save_agent_blob(&source, "notes/opaque", None, &extra_blob).await.unwrap());
        assert!(lease.save_agent_blob(&target, "context_management", None, &stale_blob).await.unwrap());
        assert!(lease.save_agent_blob(&target, "stale/only", None, &stale_blob).await.unwrap());
        lease.append_message(&source, DialogMessage::user("source history", 1)).await.unwrap();
        lease.append_message(&target, DialogMessage::user("stale target history", 2)).await.unwrap();

        lease.fork_messages(&source, &target).await.unwrap();

        assert_eq!(lease.load_messages(&target).await.unwrap(), vec![DialogMessage::user("source history", 1)]);
        assert_eq!(
            lease.load_agent_blob(&target, "context_management").await.unwrap(),
            Some(updated_context_blob)
        );
        assert_eq!(lease.load_agent_blob(&target, "notes/opaque").await.unwrap(), Some(extra_blob));
        assert_eq!(lease.load_agent_blob(&target, "stale/only").await.unwrap(), None);

        lease.fork_messages(&blob_less_source, &target).await.unwrap();
        assert!(lease.load_messages(&target).await.unwrap().is_empty());
        assert_eq!(lease.load_agent_blob(&target, "context_management").await.unwrap(), None);
        assert_eq!(lease.load_agent_blob(&target, "notes/opaque").await.unwrap(), None);
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn fallback_prompt_cache_is_agent_scoped_and_replaced_without_cross_agent_loss() {
        let store = Arc::new(InMemorySessionStore::new());
        let meta = session_meta("s1");
        let session_id = meta.session_id.clone();
        store.create_session(meta).await.expect("create session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");

        let agent_lower = AgentId::new("agent-a");
        let agent_upper = AgentId::new("Agent-A");
        let record = |digest: u8, strategy| SessionPromptCache {
            version: 1,
            binding: rcode_protocol::PromptCacheBinding {
                version: 1,
                digest: format!("{:064x}", digest),
            },
            strategy,
            usage: None,
        };
        let lower_original = record(1, rcode_protocol::PromptCacheStrategy::Implicit);
        let upper_original = record(2, rcode_protocol::PromptCacheStrategy::Implicit);
        let (lower_write, upper_write) = tokio::join!(
            lease.store_prompt_cache(&agent_lower, std::slice::from_ref(&lower_original)),
            lease.store_prompt_cache(&agent_upper, std::slice::from_ref(&upper_original)),
        );
        assert!(lower_write.expect("store lower-agent cache"));
        assert!(upper_write.expect("store upper-agent cache"));

        let lower_replacement = record(
            1,
            rcode_protocol::PromptCacheStrategy::AnthropicMessagesAuto,
        );
        let upper_additional = record(
            3,
            rcode_protocol::PromptCacheStrategy::AnthropicMessagesAuto,
        );
        let (lower_replace, upper_merge) = tokio::join!(
            lease.store_prompt_cache(&agent_lower, std::slice::from_ref(&lower_replacement)),
            lease.store_prompt_cache(&agent_upper, std::slice::from_ref(&upper_additional)),
        );
        assert!(lower_replace.expect("replace lower-agent cache"));
        assert!(upper_merge.expect("merge upper-agent cache"));
        assert_eq!(
            lease
                .load_prompt_cache(&agent_lower)
                .await
                .expect("load lower-agent cache"),
            vec![lower_replacement]
        );
        let upper_records = lease
            .load_prompt_cache(&agent_upper)
            .await
            .expect("load upper-agent cache");
        assert_eq!(upper_records.len(), 2);
        assert!(upper_records.contains(&upper_original));
        assert!(upper_records.contains(&upper_additional));

        let ordinary_fork = AgentId::new("ordinary-fork");
        let child_fork = AgentId::new("child-fork");
        lease
            .fork_messages(&agent_lower, &ordinary_fork)
            .await
            .expect("fork ordinary history");
        lease
            .fork_child_messages(&agent_lower, &child_fork, None)
            .await
            .expect("fork child history");
        for forked_agent in [&ordinary_fork, &child_fork] {
            assert!(
                lease
                    .load_prompt_cache(forked_agent)
                    .await
                    .expect("forked cache starts empty")
                    .is_empty(),
                "forked agents do not inherit prompt-cache records"
            );
        }
        lease.release().await.expect("release lease");
    }


    /// `PROTO-API-06`: a missing fork source yields an empty target snapshot.
    #[tokio::test]
    async fn missing_fork_source_creates_an_empty_target_snapshot() {
        let store = InMemorySessionStore::new();
        let created = session_meta("s1");
        let session_id = created.session_id.clone();
        let source = AgentId::new("source");
        let target = AgentId::new("target");
        store
            .create_session(created)
            .await
            .expect("create session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");

        lease
            .fork_messages(&source, &target)
            .await
            .expect("a missing source yields an empty target snapshot");
        assert!(
            lease
                .load_messages(&target)
                .await
                .expect("target snapshot exists")
                .is_empty()
        );

        lease
            .append_message(&source, DialogMessage::user("task", 1))
            .await
            .expect("append source history");
        let expected = lease
            .load_messages(&source)
            .await
            .expect("load source history");
        lease
            .fork_messages(&source, &target)
            .await
            .expect("fork existing source");
        assert_eq!(
            lease
                .load_messages(&target)
                .await
                .expect("load target history"),
            expected
        );
        lease.release().await.expect("release lease");
    }

    /// `AGT-API-05`, `PROTO-API-05`, `PROTO-API-06`: child forks validate before replacing a
    /// target and preserve every retained message exactly.
    #[tokio::test]
    async fn child_fork_excludes_only_the_matching_active_batch() {
        let store = InMemorySessionStore::new();
        let created = session_meta("s1");
        let session_id = created.session_id.clone();
        let source = AgentId::new("source");
        let exact_target = AgentId::new("exact-target");
        let child_target = AgentId::new("child-target");
        let complete_target = AgentId::new("complete-target");
        store.create_session(created).await.expect("create session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");

        let tool_call = |id: &str| ToolCallRequest {
            id: id.to_string(),
            name: "test_tool".to_string(),
            arguments: serde_json::Map::new(),
        };
        let mut user = DialogMessage::user("earlier task", 1);
        user.extra
            .insert("opaque".to_string(), serde_json::json!({"preserve": true}));
        let mut earlier_assistant =
            DialogMessage::assistant("earlier batch", vec![tool_call("call-reused")], 2);
        earlier_assistant.extra.insert(
            "opaque".to_string(),
            serde_json::json!({"earlier": "metadata"}),
        );
        let mut earlier_result = DialogMessage::tool_result(
            &ToolCallResult { call_id: "call-reused".to_string(),
            name: "test_tool".to_string(),
            output: "earlier result".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  },
            3,
        );
        earlier_result
            .extra
            .insert("opaque".to_string(), serde_json::json!({"kept": 1}));
        let mut active_assistant = DialogMessage::assistant(
            "active batch",
            vec![tool_call("call-reused"), tool_call("call-two")],
            4,
        );
        active_assistant
            .extra
            .insert("opaque".to_string(), serde_json::json!({"active": true}));
        let source_history = vec![user, earlier_assistant, earlier_result, active_assistant];
        for message in &source_history {
            lease
                .append_message(&source, message.clone())
                .await
                .expect("append source history");
        }

        lease
            .fork_messages(&source, &exact_target)
            .await
            .expect("ordinary fork copies the exact snapshot");
        assert_eq!(
            lease
                .load_messages(&exact_target)
                .await
                .expect("load exact fork"),
            source_history
        );

        let active_call_ids: Arc<[String]> =
            vec!["call-reused".to_string(), "call-two".to_string()].into();
        let expected_child_history = source_history[..3].to_vec();
        lease
            .fork_child_messages(&source, &child_target, Some(Arc::clone(&active_call_ids)))
            .await
            .expect("fork the valid retained prefix");
        assert_eq!(
            lease
                .load_messages(&child_target)
                .await
                .expect("load child fork"),
            expected_child_history
        );
        assert_eq!(
            lease
                .load_messages(&source)
                .await
                .expect("source remains unchanged"),
            source_history
        );

        let self_fork_error = lease
            .fork_child_messages(&source, &source, Some(Arc::clone(&active_call_ids)))
            .await
            .expect_err("child fork must reject its source as target");
        assert_eq!(external_identity(&self_fork_error), EXTENSION_IDENTITY);
        assert_eq!(
            lease
                .load_messages(&source)
                .await
                .expect("source remains readable after rejected self-fork"),
            source_history
        );
        let mismatched_call_ids: Arc<[String]> =
            vec!["call-two".to_string(), "call-reused".to_string()].into();
        let error = lease
            .fork_child_messages(&source, &child_target, Some(mismatched_call_ids))
            .await
            .expect_err("out-of-order active IDs must fail");
        assert_eq!(external_identity(&error), EXTENSION_IDENTITY);
        assert_eq!(
            lease
                .load_messages(&child_target)
                .await
                .expect("failed fork leaves target unchanged"),
            expected_child_history
        );

        for (call_id, timestamp_ms) in [("call-reused", 5), ("call-two", 6)] {
            lease
                .append_message(
                    &source,
                    DialogMessage::tool_result(
                        &ToolCallResult { call_id: call_id.to_string(),
                        name: "test_tool".to_string(),
                        output: "active result".to_string(),
                        is_error: false, truncated: false, images: Vec::new(),  },
                        timestamp_ms,
                    ),
                )
                .await
                .expect("complete the source batch");
        }
        let complete_history = lease
            .load_messages(&source)
            .await
            .expect("load complete source history");
        lease
            .fork_child_messages(&source, &complete_target, None)
            .await
            .expect("fork and validate complete history without an active batch");
        assert_eq!(
            lease
                .load_messages(&complete_target)
                .await
                .expect("load complete child fork"),
            complete_history
        );
        lease.release().await.expect("release lease");
    }

    /// `AGT-API-07`, `PROTO-API-06`: one exclusive lease per session, and dropping a waiter is
    /// cancellation-safe and never releases the holder's lease.
    #[tokio::test]
    async fn per_session_lease_excludes_a_second_acquirer_and_drops_waiters() {
        let store = Arc::new(InMemorySessionStore::new());
        let meta = session_meta("s1");
        let session_id = meta.session_id.clone();
        store
            .create_session(meta)
            .await
            .expect("create session");

        let first = store
            .lease_session(&session_id)
            .await
            .expect("first lease");
        assert_eq!(first.session_id(), &session_id);

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let waiter_store = Arc::clone(&store);
        let waiter_session = session_id.clone();
        let mut waiter = Box::pin(async move {
            let _ = started_tx.send(());
            waiter_store.lease_session(&waiter_session).await
        });
        tokio::select! {
            biased;
            _ = started_rx => {}
            _ = &mut waiter => panic!("second acquirer must wait while the lease is held"),
        }
        // Dropping the acquisition future must leave the holder's lease intact.
        drop(waiter);
        first
            .append_message(&AgentId::new("agent-a"), DialogMessage::user("held", 1))
            .await
            .expect("holder still owns its lease");
        first.release().await.expect("release first lease");
        first
            .append_message(&AgentId::new("agent-a"), DialogMessage::user("late", 2))
            .await
            .expect_err("operations through a released lease must fail");

        let second = store
            .lease_session(&session_id)
            .await
            .expect("the dropped waiter did not retain the lease");
        let history = second
            .load_messages(&AgentId::new("agent-a"))
            .await
            .expect("load history through the new lease");
        assert_eq!(history, vec![DialogMessage::user("held", 1)]);
        second.release().await.expect("release second lease");
        second.release().await.expect("release must be idempotent");
    }

    /// Spec: STR-API-03, STR-API-05, STR-ACC-17
    #[tokio::test]
    async fn update_metadata_waits_for_lease_and_preserves_session_history() {
        let store = Arc::new(InMemorySessionStore::new());
        let mut original = session_meta("s1");
        original.tags = vec!["tag".to_string()];
        original
            .extra
            .insert("custom".to_string(), serde_json::json!("kept"));
        original
            .metadata
            .insert("keep".to_string(), "kept".to_string());
        original
            .metadata
            .insert("drop".to_string(), "old".to_string());
        let session_id = original.session_id.clone();
        let agent_id = AgentId::new("agent-a");
        store
            .create_session(original.clone())
            .await
            .expect("create session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");
        lease
            .append_message(&agent_id, DialogMessage::user("hello", 1))
            .await
            .expect("append history");

        let mut metadata: std::collections::BTreeMap<String, Option<String>> =
            std::collections::BTreeMap::new();
        metadata.insert(
            "model".to_string(),
            Some("provider/model:default".to_string()),
        );
        metadata.insert("drop".to_string(), None);
        metadata.insert("empty".to_string(), Some(String::new()));
        let update_store = Arc::clone(&store);
        let update_session_id = session_id.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let mut update = tokio::spawn(async move {
            let _ = started_tx.send(());
            update_store
                .update_session_metadata(&update_session_id, metadata)
                .await
        });
        started_rx.await.expect("metadata update task started");
        tokio::select! {
            biased;
            result = &mut update => panic!("metadata update bypassed the held lease: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }

        lease.release().await.expect("release session lease");
        let updated = update
            .await
            .expect("metadata update task")
            .expect("metadata update");
        let mut expected = original;
        expected.metadata.remove("drop");
        expected
            .metadata
            .insert("model".to_string(), "provider/model:default".to_string());
        expected.metadata.insert("empty".to_string(), String::new());
        assert_eq!(updated, expected);
        assert_eq!(
            updated.metadata.get("keep").map(String::as_str),
            Some("kept"),
            "omitted keys are retained"
        );
        assert_eq!(
            updated.metadata.get("empty").map(String::as_str),
            Some(""),
            "empty strings remain present"
        );
        assert!(!updated.metadata.contains_key("drop"));
        assert_eq!(
            store
                .load_session(&session_id)
                .await
                .expect("load updated session"),
            updated
        );

        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease updated session");
        assert_eq!(
            lease
                .load_messages(&agent_id)
                .await
                .expect("history remains readable"),
            vec![DialogMessage::user("hello", 1)]
        );
        lease.release().await.expect("release updated session lease");
    }

    #[tokio::test]
    async fn exact_metric_batch_and_child_listing_are_bounded_and_ordered() {
        let store = InMemorySessionStore::new();
        let session_id = SessionId::new("exact-batch");
        store
            .create_session(session_meta(&session_id.0))
            .await
            .expect("create session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");

        let mut first = turn_metrics_record(AgentId::new("agent-a"));
        first.record_id = "first".to_string();
        let mut second = turn_metrics_record(AgentId::new("agent-b"));
        second.record_id = "second".to_string();
        lease
            .record_turn_metrics(&first)
            .await
            .expect("append first record");
        lease
            .record_turn_metrics(&second)
            .await
            .expect("append second record");

        let requested = vec![
            "second".to_string(),
            "first".to_string(),
            "second".to_string(),
            "missing".to_string(),
        ];
        let selected = lease
            .load_turn_metrics_by_record_ids(&requested)
            .await
            .expect("read exact metrics")
            .expect("fallback supports exact metrics");
        assert_eq!(
            selected
                .iter()
                .map(|view| view.record.record_id.as_str())
                .collect::<Vec<_>>(),
            vec!["first", "second"]
        );
        assert!(lease
            .load_turn_metrics_by_record_ids(&[])
            .await
            .expect("read empty exact batch")
            .expect("empty batch is supported")
            .is_empty());

        let child_z = ChildConversation {
            child_agent_id: AgentId::new("child-z"),
            parent_agent_id: AgentId::new("agent-a"),
            role: None,
            title: None,
            context_mode: rcode_protocol::ContextMode::Isolated,
            created_at: Some(1),
            resumed_at: None,
        };
        let child_a = ChildConversation {
            child_agent_id: AgentId::new("child-a"),
            parent_agent_id: AgentId::new("agent-a"),
            role: None,
            title: None,
            context_mode: rcode_protocol::ContextMode::Isolated,
            created_at: Some(2),
            resumed_at: None,
        };
        assert!(lease
            .register_child_conversation(&child_z)
            .await
            .expect("register child z"));
        assert!(lease
            .register_child_conversation(&child_a)
            .await
            .expect("register child a"));
        let listed = lease
            .list_child_conversations()
            .await
            .expect("list children")
            .expect("fallback supports child listing");
        assert_eq!(listed, vec![child_a.clone(), child_z.clone()]);
        assert!(lease
            .record_child_resume(&child_a.child_agent_id, 7)
            .await
            .expect("record child resume"));
        assert!(lease
            .register_child_conversation(&child_a)
            .await
            .expect("identical registration remains idempotent"));
        let resumed_child = lease
            .load_child_conversation(&child_a.child_agent_id)
            .await
            .expect("load resumed child")
            .expect("child remains registered");
        assert_eq!(resumed_child.created_at, Some(2));
        assert_eq!(resumed_child.resumed_at, Some(7));

        let excessive_ids =
            vec!["ignored".to_string(); MAX_TURN_METRICS_RECORD_IDS + 1];
        assert!(matches!(
            lease
                .load_turn_metrics_by_record_ids(&excessive_ids)
                .await
                .expect_err("oversized batch must fail"),
            CoreError::LimitExceeded {
                resource,
                limit: MAX_TURN_METRICS_RECORD_IDS
            } if resource == "turn_metrics_record_ids"
        ));
        lease.release().await.expect("release lease");
    }

    #[tokio::test]
    async fn named_admission_commits_fork_and_enforces_unique_trimmed_titles() {
        let store = InMemorySessionStore::new();
        let session_id = SessionId::new("named-admission");
        store
            .create_session(session_meta(&session_id.0))
            .await
            .expect("create session");
        let parent = AgentId::new("agent-parent");
        let active_call = ToolCallRequest {
            id: "active-1".to_string(),
            name: "lookup".to_string(),
            arguments: serde_json::Map::new(),
        };
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");
        lease
            .append_message(&parent, DialogMessage::user("parent input", 1))
            .await
            .expect("append parent input");
        lease
            .append_message(
                &parent,
                DialogMessage::assistant("calling", vec![active_call], 2),
            )
            .await
            .expect("append active batch");

        let first = ChildConversation {
            child_agent_id: AgentId::new("child-first"),
            parent_agent_id: parent.clone(),
            role: None,
            title: Some("Alpha Beta".to_string()),
            context_mode: rcode_protocol::ContextMode::ForkedSnapshot,
            created_at: Some(1),
            resumed_at: None,
        };
        let active_call_ids: Arc<[String]> = vec!["active-1".to_string()].into();
        assert!(lease
            .register_named_child_conversation(
                &first,
                Some((&parent, Some(Arc::clone(&active_call_ids)))),
            )
            .await
            .expect("atomic named admission"));
        assert_eq!(
            lease
                .load_messages(&first.child_agent_id)
                .await
                .expect("load forked child"),
            vec![DialogMessage::user("parent input", 1)]
        );
        assert!(lease
            .record_child_resume(&first.child_agent_id, 5)
            .await
            .expect("record resume"));
        assert!(lease
            .register_named_child_conversation(&first, None)
            .await
            .expect("identical named registration remains idempotent"));
        let preserved = lease
            .load_child_conversation(&first.child_agent_id)
            .await
            .expect("load child")
            .expect("child registered");
        assert_eq!(preserved.resumed_at, Some(5));

        let duplicate = ChildConversation {
            child_agent_id: AgentId::new("child-duplicate"),
            title: Some("  Alpha Beta  ".to_string()),
            ..first.clone()
        };
        assert!(lease
            .register_named_child_conversation(
                &duplicate,
                Some((&parent, Some(Arc::clone(&active_call_ids)))),
            )
            .await
            .is_err());
        assert!(lease
            .load_child_conversation(&duplicate.child_agent_id)
            .await
            .expect("load rejected child")
            .is_none());
        assert!(lease
            .load_messages(&duplicate.child_agent_id)
            .await
            .expect("rejected child history")
            .is_empty());

        let case_variant = ChildConversation {
            child_agent_id: AgentId::new("child-lower"),
            title: Some("alpha beta".to_string()),
            ..first.clone()
        };
        assert!(lease
            .register_named_child_conversation(&case_variant, None)
            .await
            .expect("title comparison is case-sensitive"));

        let rejected_fork = ChildConversation {
            child_agent_id: AgentId::new("child-rejected-fork"),
            title: Some("Rejected Fork".to_string()),
            ..first.clone()
        };
        let wrong_ids: Arc<[String]> = vec!["wrong-id".to_string()].into();
        assert!(lease
            .register_named_child_conversation(
                &rejected_fork,
                Some((&parent, Some(wrong_ids))),
            )
            .await
            .is_err());
        assert!(lease
            .load_child_conversation(&rejected_fork.child_agent_id)
            .await
            .expect("load fork-rejected child")
            .is_none());
        assert!(lease
            .load_messages(&rejected_fork.child_agent_id)
            .await
            .expect("fork-rejected child history")
            .is_empty());

        let legacy_a = ChildConversation {
            child_agent_id: AgentId::new("legacy-a"),
            parent_agent_id: parent.clone(),
            role: None,
            title: Some("Legacy Shared".to_string()),
            context_mode: rcode_protocol::ContextMode::Isolated,
            created_at: Some(10),
            resumed_at: None,
        };
        let legacy_b = ChildConversation {
            child_agent_id: AgentId::new("legacy-b"),
            ..legacy_a.clone()
        };
        assert!(lease.register_child_conversation(&legacy_a).await.expect("legacy a"));
        assert!(lease.register_child_conversation(&legacy_b).await.expect("legacy b"));
        let listed = lease
            .list_child_conversations()
            .await
            .expect("list children")
            .expect("supported");
        assert_eq!(
            listed
                .iter()
                .filter(|child| child.title.as_deref() == Some("Legacy Shared"))
                .count(),
            2,
            "readable legacy duplicates stay listable"
        );
        let legacy_conflict = ChildConversation {
            child_agent_id: AgentId::new("legacy-new"),
            parent_agent_id: parent,
            role: None,
            title: Some(" Legacy Shared ".to_string()),
            context_mode: rcode_protocol::ContextMode::Isolated,
            created_at: Some(11),
            resumed_at: None,
        };
        assert!(lease
            .register_named_child_conversation(&legacy_conflict, None)
            .await
            .is_err());
        lease.release().await.expect("release lease");
    }

    #[tokio::test]
    async fn initialize_session_settings_preserves_existing_and_skips_noops() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let store = InMemorySessionStore::new();
        let session_id = SessionId::new("settings-init");
        let mut meta = session_meta(&session_id.0);
        meta.metadata.insert("owner".to_string(), "tester".to_string());
        meta.metadata.insert(
            session_metadata_keys::MODEL.to_string(),
            "kept/primary:xhigh".to_string(),
        );
        meta.metadata
            .insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), String::new());
        let mut settings = serde_json::Map::new();
        settings.insert(
            "agent_runtime.default_provider".to_string(),
            serde_json::json!("kept-provider"),
        );
        settings.insert("tool_runtime.edit_rules".to_string(), serde_json::json!([]));
        settings.insert("unknown.path".to_string(), serde_json::Value::Null);
        meta.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            serde_json::Value::Object(settings),
        );
        store
            .create_session(meta.clone())
            .await
            .expect("create settings session");

        let calls = Arc::new(AtomicUsize::new(0));
        let expected_candidate = meta.clone();
        let overwrite = settings_init(&calls, move |candidate| {
            assert_eq!(&*candidate, &expected_candidate);
            candidate.title = Some("mutated title".to_string());
            candidate.extra.insert("unrelated_extra".to_string(), serde_json::json!(true));
            candidate.metadata.insert("unrelated".to_string(), "ignored".to_string());
            let settings = candidate
                .extra
                .get_mut(session_metadata_keys::SESSION_SETTINGS)
                .and_then(serde_json::Value::as_object_mut)
                .expect("candidate carries latest settings");
            settings.insert(
                "agent_runtime.default_provider".to_string(),
                serde_json::json!("overwritten-provider"),
            );
            settings.insert(
                "agent_runtime.default_thinking_level".to_string(),
                serde_json::json!("low"),
            );
            settings.insert(
                "tool_runtime.edit_rules".to_string(),
                serde_json::json!(["overwritten"]),
            );
            settings.remove("unknown.path");
            candidate.metadata.insert(
                session_metadata_keys::MODEL.to_string(),
                "overwritten/model:low".to_string(),
            );
            candidate.metadata.insert(
                session_metadata_keys::MODEL_FALLBACKS.to_string(),
                "overwritten/fallback:default".to_string(),
            );
            Ok(())
        });
        let outcome = store
            .initialize_session_settings(&session_id, &overwrite)
            .await
            .expect("initialize existing settings session");
        assert!(outcome.changed);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let mut expected = meta.clone();
        expected
            .extra
            .get_mut(session_metadata_keys::SESSION_SETTINGS)
            .and_then(serde_json::Value::as_object_mut)
            .expect("expected settings object")
            .insert(
                "agent_runtime.default_thinking_level".to_string(),
                serde_json::json!("low"),
            );
        assert_eq!(outcome.meta, expected);
        assert_eq!(outcome.meta.title.as_deref(), Some("original"));
        assert_eq!(outcome.meta.extra.get("unrelated_extra"), None);
        assert_eq!(outcome.meta.metadata.get("unrelated"), None);
        assert_eq!(outcome.meta.metadata.get("owner").map(String::as_str), Some("tester"));
        assert_eq!(
            outcome
                .meta
                .metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("kept/primary:xhigh")
        );
        assert_eq!(
            outcome
                .meta
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("")
        );
        let merged = outcome
            .meta
            .extra
            .get(session_metadata_keys::SESSION_SETTINGS)
            .and_then(serde_json::Value::as_object)
            .expect("merged settings object");
        assert_eq!(
            merged.get("agent_runtime.default_provider"),
            Some(&serde_json::json!("kept-provider"))
        );
        assert_eq!(
            merged.get("agent_runtime.default_thinking_level"),
            Some(&serde_json::json!("low"))
        );
        assert_eq!(
            merged.get("tool_runtime.edit_rules"),
            Some(&serde_json::json!([]))
        );
        assert_eq!(merged.get("unknown.path"), Some(&serde_json::Value::Null));
        assert_eq!(
            store
                .load_session(&session_id)
                .await
                .expect("reload initialized settings"),
            expected
        );

        let noop_calls = Arc::new(AtomicUsize::new(0));
        let noop = settings_init(&noop_calls, |candidate| {
            candidate.extra.remove(session_metadata_keys::SESSION_SETTINGS);
            candidate.metadata.insert(
                session_metadata_keys::MODEL.to_string(),
                "noop/model:low".to_string(),
            );
            Ok(())
        });
        let noop_outcome = store
            .initialize_session_settings(&session_id, &noop)
            .await
            .expect("no-op initialization succeeds");
        assert!(!noop_outcome.changed);
        assert_eq!(noop_outcome.meta, expected);
        assert_eq!(noop_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            store
                .load_session(&session_id)
                .await
                .expect("reload after no-op"),
            expected
        );

        let fresh_id = SessionId::new("settings-fill");
        store
            .create_session(session_meta(&fresh_id.0))
            .await
            .expect("create fresh settings session");
        let fill_calls = Arc::new(AtomicUsize::new(0));
        let fill = settings_init(&fill_calls, |candidate| {
            candidate.extra.insert(
                session_metadata_keys::SESSION_SETTINGS.to_string(),
                serde_json::json!({"agent_runtime.default_model": "model-a"}),
            );
            candidate.metadata.insert(
                session_metadata_keys::MODEL.to_string(),
                "default/model-a:default".to_string(),
            );
            candidate.metadata.insert(
                session_metadata_keys::MODEL_FALLBACKS.to_string(),
                String::new(),
            );
            Ok(())
        });
        let filled = store
            .initialize_session_settings(&fresh_id, &fill)
            .await
            .expect("fill missing settings");
        assert!(filled.changed);
        assert_eq!(
            filled.meta.metadata.get(session_metadata_keys::MODEL).map(String::as_str),
            Some("default/model-a:default")
        );
        assert_eq!(
            filled
                .meta
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("")
        );
        assert_eq!(
            filled
                .meta
                .extra
                .get(session_metadata_keys::SESSION_SETTINGS)
                .and_then(serde_json::Value::as_object)
                .and_then(|settings| settings.get("agent_runtime.default_model")),
            Some(&serde_json::json!("model-a"))
        );
    }

    #[tokio::test]
    async fn initialize_session_settings_rejects_invalid_and_missing_without_mutation() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let store = InMemorySessionStore::new();

        let session_id = SessionId::new("settings-invalid-candidate");
        let meta = session_meta(&session_id.0);
        store.create_session(meta.clone()).await.expect("create session");
        let calls = Arc::new(AtomicUsize::new(0));
        let invalid = settings_init(&calls, |candidate| {
            candidate.metadata.insert(
                session_metadata_keys::MODEL.to_string(),
                "legacy/suffixless".to_string(),
            );
            Ok(())
        });
        let error = store
            .initialize_session_settings(&session_id, &invalid)
            .await
            .expect_err("invalid supplied model metadata rejected");
        assert!(matches!(error, CoreError::Config(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            store.load_session(&session_id).await.expect("load unchanged"),
            meta
        );

        let failing_calls = Arc::new(AtomicUsize::new(0));
        let failing = settings_init(&failing_calls, |candidate| {
            candidate.metadata.insert(
                session_metadata_keys::MODEL.to_string(),
                "x/y:default".to_string(),
            );
            Err(CoreError::Config("initializer rejected".to_string()))
        });
        let error = store
            .initialize_session_settings(&session_id, &failing)
            .await
            .expect_err("initializer error propagates");
        assert!(matches!(error, CoreError::Config(_)));
        assert_eq!(
            store.load_session(&session_id).await.expect("load after error"),
            meta
        );

        let malformed_id = SessionId::new("settings-malformed");
        let mut malformed_meta = session_meta(&malformed_id.0);
        malformed_meta.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            serde_json::json!("not an object"),
        );
        store
            .create_session(malformed_meta.clone())
            .await
            .expect("create malformed session");
        let malformed_calls = Arc::new(AtomicUsize::new(0));
        let malformed = settings_init(&malformed_calls, |_| Ok(()));
        let error = store
            .initialize_session_settings(&malformed_id, &malformed)
            .await
            .expect_err("malformed reserved settings rejected");
        assert_eq!(external_identity(&error), crate::SOURCE);
        assert_eq!(malformed_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            store
                .load_session(&malformed_id)
                .await
                .expect("load malformed unchanged"),
            malformed_meta
        );

        let legacy_id = SessionId::new("settings-legacy");
        let mut legacy_meta = session_meta(&legacy_id.0);
        legacy_meta.metadata.insert(
            session_metadata_keys::MODEL.to_string(),
            "legacy/suffixless".to_string(),
        );
        store
            .create_session(legacy_meta.clone())
            .await
            .expect("create legacy session");
        let legacy_calls = Arc::new(AtomicUsize::new(0));
        let legacy = settings_init(&legacy_calls, |_| Ok(()));
        let error = store
            .initialize_session_settings(&legacy_id, &legacy)
            .await
            .expect_err("invalid stored model metadata rejected");
        assert!(matches!(error, CoreError::Config(_)));
        assert_eq!(legacy_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            store.load_session(&legacy_id).await.expect("load legacy unchanged"),
            legacy_meta
        );

        let missing = SessionId::new("settings-missing");
        let missing_calls = Arc::new(AtomicUsize::new(0));
        let missing_init = settings_init(&missing_calls, |_| Ok(()));
        let error = store
            .initialize_session_settings(&missing, &missing_init)
            .await
            .expect_err("missing session rejected");
        assert_eq!(external_identity(&error), crate::SOURCE);
        assert_eq!(missing_calls.load(Ordering::SeqCst), 0);
        assert!(store
            .list_sessions()
            .await
            .expect("list sessions")
            .iter()
            .all(|meta| meta.session_id != missing));
    }

    #[tokio::test]
    async fn initialize_session_settings_serializes_concurrent_initializers() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let store = Arc::new(InMemorySessionStore::new());
        let session_id = SessionId::new("settings-concurrent");
        let mut initial = session_meta(&session_id.0);
        initial.metadata.insert("owner".to_string(), "tester".to_string());
        store
            .create_session(initial.clone())
            .await
            .expect("create concurrent settings session");
        let calls = Arc::new(AtomicUsize::new(0));
        let saw_first_other = Arc::new(AtomicBool::new(false));
        let saw_second_other = Arc::new(AtomicBool::new(false));
        let first = ConcurrentFallbackInitializer {
            calls: Arc::clone(&calls),
            provider: "provider-a",
            unique_key: "tool_runtime.edit_mode",
            other_key: "session_store.fsync_on_append",
            saw_other: Arc::clone(&saw_first_other),
        };
        let second = ConcurrentFallbackInitializer {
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
            store.initialize_session_settings(&session_id, &first).await
        };
        let second_barrier = Arc::clone(&barrier);
        let second_future = async {
            second_barrier.wait().await;
            store.initialize_session_settings(&session_id, &second).await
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
            "exactly one concurrent initializer observes the other's committed settings"
        );
        let final_meta = store
            .load_session(&session_id)
            .await
            .expect("reload concurrent settings");
        assert_eq!(final_meta.title, initial.title);
        assert_eq!(final_meta.metadata.get("owner").map(String::as_str), Some("tester"));
        let settings = final_meta
            .extra
            .get(session_metadata_keys::SESSION_SETTINGS)
            .and_then(serde_json::Value::as_object)
            .expect("concurrent settings object");
        let provider = settings
            .get("agent_runtime.default_provider")
            .and_then(serde_json::Value::as_str)
            .expect("concurrent provider setting");
        assert!(matches!(provider, "provider-a" | "provider-b"));
        assert_eq!(
            settings.get("tool_runtime.edit_mode").and_then(serde_json::Value::as_str),
            Some("provider-a")
        );
        assert_eq!(
            settings
                .get("session_store.fsync_on_append")
                .and_then(serde_json::Value::as_str),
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
}
