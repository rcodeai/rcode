//! Zero-I/O in-memory backend with per-context isolation (`STR-API-01`, `STR-API-03`,
//! `STR-API-05`).
//!
//! Session metadata and every agent context live behind their own synchronous mutexes, so
//! concurrent sessions and parallel subagents only contend on the same context. All operations
//! are synchronous and never touch the filesystem.
//!
//! `lease_session` is a process-local exclusive handle: the lease holds a per-session async
//! gate for its lifetime and releases it synchronously when dropped. `create_session`,
//! `load_session`, `update_session_metadata`, and `delete_session` acquire that same gate
//! internally and release it before returning (`STR-API-05`).

use crate::common::{
    child_name_conflicts, data_error, duplicate_session, initialize_session_settings_meta,
    model_metadata_is_valid, patch_session_metadata_and_model_meta, released, released_lease, sort_sessions,
    unknown_session, validate_recovery_record,
};
use crate::id;
use crate::locks::KeyedLocks;
use rcode_core::CoreResult;
use rcode_protocol::{
    child_history_prefix, AgentId, AgentRecovery, ChildConversation, DialogMessage,
    MessageAppendReceipt, PrivateResultBuffer, PrivateToolResult, SessionId, SessionLease,
    SessionMeta, SessionModelPatch, SessionSettingsInitializer, StoreDeleteOutcome,
    StoreModelPatchOutcome, TurnMetricsPage, TurnMetricsRecord, TurnMetricsSummary,
    TurnMetricsTotals, TurnMetricsView, TURN_METRICS_PAGE_MAX_LIMIT,
};
use rcode_protocol::prompt_cache::{
    PromptCacheStrategy, SessionPromptCache, SessionPromptCacheState,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedMutexGuard, RwLock};

/// In-memory `SessionStore` backend; histories are dropped when the store is dropped.
pub(crate) struct MemorySessionStore {
    sessions: Mutex<HashMap<SessionId, Arc<MemorySession>>>,
    session_gates: KeyedLocks<SessionId>,
}


struct MemorySession {
    meta: Mutex<SessionMeta>,
    contexts: Mutex<HashMap<AgentId, Arc<Mutex<Vec<DialogMessage>>>>>,
    turn_metrics: Mutex<Vec<TurnMetricsRecord>>,
    child_conversations: Mutex<HashMap<AgentId, ChildConversation>>,
    recovery: Mutex<HashMap<AgentId, AgentRecovery>>,
    prompt_cache: Mutex<SessionPromptCacheState>,
    blobs: Mutex<HashMap<AgentId, BTreeMap<String, rcode_protocol::AgentBlob>>>,
    data: Mutex<crate::common::SessionDataFileV1>,
    private_results: Mutex<PrivateResultBuffer>,
}

impl MemorySession {
    fn new(meta: SessionMeta) -> Self {
        Self {
            meta: Mutex::new(meta),
            contexts: Mutex::new(HashMap::new()),
            turn_metrics: Mutex::new(Vec::new()),
            child_conversations: Mutex::new(HashMap::new()),
            recovery: Mutex::new(HashMap::new()),
            blobs: Mutex::new(HashMap::new()),
            data: Mutex::new(crate::common::SessionDataFileV1::default()),
            private_results: Mutex::new(PrivateResultBuffer::default()),
            prompt_cache: Mutex::new(SessionPromptCacheState::default()),
        }
    }


    fn meta(&self) -> SessionMeta {
        crate::locks::lock_or_recover(&self.meta).clone()
    }


    /// Returns the context for `agent_id`, creating an empty one on first use.
    fn context(&self, agent_id: &AgentId) -> Arc<Mutex<Vec<DialogMessage>>> {
        let mut contexts = crate::locks::lock_or_recover(&self.contexts);
        if let Some(context) = contexts.get(agent_id) {
            return Arc::clone(context);
        }
        let context = Arc::new(Mutex::new(Vec::new()));
        contexts.insert(agent_id.clone(), Arc::clone(&context));
        context
    }

    fn existing_context(&self, agent_id: &AgentId) -> Option<Arc<Mutex<Vec<DialogMessage>>>> {
        crate::locks::lock_or_recover(&self.contexts).get(agent_id).cloned()
    }
}

impl MemorySessionStore {
    pub(crate) fn new() -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
            session_gates: KeyedLocks::new(),
        }
    }

    fn session(&self, session_id: &SessionId) -> CoreResult<Arc<MemorySession>> {
        crate::locks::lock_or_recover(&self.sessions)
            .get(session_id)
            .cloned()
            .ok_or_else(|| unknown_session(session_id))
    }

    /// Acquires the process-local exclusive session gate (`STR-API-05`).
    async fn acquire_lease(self: &Arc<Self>, session_id: &SessionId) -> MemorySessionLease {
        let gate = self.session_gates.lock(session_id);
        let gate = gate.lock_owned().await;
        MemorySessionLease::new(session_id.clone(), Arc::clone(self), gate)
    }

    /// Acquires an existing session's lease; a missing session is an identity error.
    pub(crate) async fn existing_lease(
        self: &Arc<Self>,
        session_id: &SessionId,
    ) -> CoreResult<MemorySessionLease> {
        let lease = self.acquire_lease(session_id).await;
        match self.session(session_id) {
            Ok(_) => Ok(lease),
            Err(error) => {
                let _ = lease.release().await;
                Err(error)
            }
        }
    }

    /// Creates a session under its internally acquired lease, rejecting an existing
    /// `SessionId` without touching metadata or history (`PROTO-API-06`, `STR-API-05`).
    pub(crate) async fn create_session(
        self: &Arc<Self>,
        meta: SessionMeta,
    ) -> CoreResult<()> {
        let session_id = meta.session_id.clone();
        let lease = self.acquire_lease(&session_id).await;
        let result = self.create_session_locked(meta);
        released(result, lease.release().await)
    }

    fn create_session_locked(&self, meta: SessionMeta) -> CoreResult<()> {
        let session_id = meta.session_id.clone();
        let mut sessions = crate::locks::lock_or_recover(&self.sessions);
        if sessions.contains_key(&session_id) {
            return Err(duplicate_session(&session_id));
        }
        sessions.insert(session_id, Arc::new(MemorySession::new(meta)));
        Ok(())
    }

    /// Acquires the process-local exclusive lease after confirming the session exists
    /// (`PROTO-API-06`, `STR-API-05`).
    pub(crate) async fn lease_session(
        self: &Arc<Self>,
        session_id: &SessionId,
    ) -> CoreResult<Arc<dyn SessionLease>> {
        let lease: Arc<dyn SessionLease> = Arc::new(self.existing_lease(session_id).await?);
        Ok(lease)
    }

    pub(crate) async fn try_lease_session(
        self: &Arc<Self>,
        session_id: &SessionId,
    ) -> CoreResult<Arc<dyn SessionLease>> {
        let gate = self.session_gates.lock(session_id);
        let guard = gate.try_lock_owned().map_err(|_| data_error("session is busy"))?;
        let lease = MemorySessionLease::new(session_id.clone(), Arc::clone(self), guard);
        match self.session(session_id) {
            Ok(_) => Ok(Arc::new(lease)),
            Err(error) => {
                lease.release().await?;
                Err(error)
            }
        }
    }

    /// Standalone leased metadata read (`PROTO-API-06`, `STR-API-05`).
    pub(crate) async fn load_session(
        self: &Arc<Self>,
        session_id: &SessionId,
    ) -> CoreResult<SessionMeta> {
        let lease = self.existing_lease(session_id).await?;
        let result = self.session(session_id).and_then(|session| {
            let meta = session.meta();
            if model_metadata_is_valid(&meta) {
                Ok(meta)
            } else {
                Err(data_error("stored session contains invalid model metadata"))
            }
        });
        released(result, lease.release().await)
    }

    /// Atomically merges a metadata patch into the latest stored metadata under the internally
    /// acquired session lease: omitted keys survive, `Some` sets, and `None` deletes
    /// (`STR-API-03`, `STR-API-05`, `STR-ACC-17`).
    // Spec: STR-API-03, STR-API-05, STR-ACC-17
    pub(crate) async fn update_session_metadata(
        self: &Arc<Self>,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<SessionMeta> {
        let lease = self.existing_lease(session_id).await?;
        let result = self.session(session_id).map(|session| {
            let mut meta = crate::locks::lock_or_recover(&session.meta);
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
            meta.clone()
        });
        released(result, lease.release().await)
    }

    /// Applies model-selection changes to current metadata under the session's exclusive lease.
    // Spec: PROTO-API-06, STR-API-05
    pub(crate) async fn patch_session_model(
        self: &Arc<Self>,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        self.patch_session_metadata_and_model(session_id, BTreeMap::new(), patch).await
    }

    // Spec: PROTO-API-06, STR-API-05
    pub(crate) async fn patch_session_metadata_and_model(
        self: &Arc<Self>,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        let lease = self.existing_lease(session_id).await?;
        let result = self.session(session_id).and_then(|session| {
            let mut stored = crate::locks::lock_or_recover(&session.meta);
            let mut meta = stored.clone();
            let changed = patch_session_metadata_and_model_meta(&mut meta, metadata, &patch)?;
            if changed {
                *stored = meta.clone();
            }
            Ok(StoreModelPatchOutcome { meta, changed })
        });
        released(result, lease.release().await)
    }

    /// Applies one missing-only session settings initialization to the latest metadata under
    /// the session's exclusive lease (`PROTO-API-06`, `CQC-INV-90`). Nothing is written on an
    /// error or no-op.
    // Spec: PROTO-API-06, STR-API-03
    pub(crate) async fn initialize_session_settings(
        self: &Arc<Self>,
        session_id: &SessionId,
        initializer: &dyn SessionSettingsInitializer,
    ) -> CoreResult<StoreModelPatchOutcome> {
        let lease = self.existing_lease(session_id).await?;
        let result = self.session(session_id).and_then(|session| {
            let mut stored = crate::locks::lock_or_recover(&session.meta);
            match initialize_session_settings_meta(&stored, initializer)? {
                Some(merged) => {
                    *stored = merged.clone();
                    Ok(StoreModelPatchOutcome { meta: merged, changed: true })
                }
                None => Ok(StoreModelPatchOutcome { meta: stored.clone(), changed: false }),
            }
        });
        released(result, lease.release().await)
    }

    /// Passive, lease-free metadata list sorted ascending (`PROTO-API-06`).
    pub(crate) fn list_sessions(&self) -> Vec<SessionMeta> {
        let mut metas = {
            let sessions = crate::locks::lock_or_recover(&self.sessions);
            sessions.values().map(|session| session.meta()).collect::<Vec<_>>()
        };
        sort_sessions(&mut metas);
        metas
    }

    /// Removes the session and every agent history under its internally acquired lease.
    // Spec: PROTO-API-06, STR-API-05
    pub(crate) async fn delete_session(
        self: &Arc<Self>,
        session_id: &SessionId,
    ) -> CoreResult<StoreDeleteOutcome> {
        let lease = self.acquire_lease(session_id).await;
        let removed = crate::locks::lock_or_recover(&self.sessions).remove(session_id);
        let result = if removed.is_some() {
            StoreDeleteOutcome::Deleted
        } else {
            StoreDeleteOutcome::NotFound
        };
        released(Ok(result), lease.release().await)
    }

}

/// Process-local lease resource: the per-session async gate (`STR-API-05`).
struct MemoryLeaseHold {
    _gate: OwnedMutexGuard<()>,
}

impl MemoryLeaseHold {
    fn release(self) -> CoreResult<()> {
        drop(self);
        Ok(())
    }
}

/// Session-bound in-memory lease (`PROTO-API-06`, `STR-API-05`).
pub(crate) struct MemorySessionLease {
    session_id: SessionId,
    store: Arc<MemorySessionStore>,
    state: RwLock<MemoryLeaseState>,
}

struct MemoryLeaseState {
    released: bool,
    hold: Option<MemoryLeaseHold>,
}

impl MemorySessionLease {
    fn new(
        session_id: SessionId,
        store: Arc<MemorySessionStore>,
        gate: OwnedMutexGuard<()>,
    ) -> Self {
        Self {
            session_id,
            store,
            state: RwLock::new(MemoryLeaseState {
                released: false,
                hold: Some(MemoryLeaseHold { _gate: gate }),
            }),
        }
    }

    /// Obtains an operation guard, rejecting every operation after `release` (`STR-API-05`).
    async fn open(&self) -> CoreResult<tokio::sync::RwLockReadGuard<'_, MemoryLeaseState>> {
        let state = self.state.read().await;
        if state.released {
            return Err(released_lease(&self.session_id));
        }
        Ok(state)
    }


    /// Appends one message under the same held lease and context lock.
    async fn append_message_impl(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<()> {
        let _state = self.open().await?;
        id::validate_agent_id(agent_id)?;
        let session = self.store.session(&self.session_id)?;
        let _blobs = crate::locks::lock_or_recover(&session.blobs);
        let context = session.context(agent_id);
        crate::locks::lock_or_recover(&context).push(message);
        Ok(())
    }
}

#[async_trait::async_trait]
impl SessionLease for MemorySessionLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    // Spec: PROTO-API-16
    async fn put_private_result(&self, result: &PrivateToolResult) -> CoreResult<bool> {
        let _state = self.open().await?;
        let session = self.store.session(&self.session_id)?;
        let mut results = crate::locks::lock_or_recover(&session.private_results);
        results.put(result)
    }

    // Spec: PROTO-API-16
    async fn get_private_result(&self, id: &str) -> CoreResult<Option<PrivateToolResult>> {
        let _state = self.open().await?;
        let session = self.store.session(&self.session_id)?;
        let results = crate::locks::lock_or_recover(&session.private_results);
        results.get(id)
    }

    async fn data_get(&self, owner: &rcode_protocol::SessionDataOwner, namespace: &rcode_protocol::DataNamespace, key: &str) -> CoreResult<Option<rcode_protocol::DataEntry>> {
        let _state = self.open().await?;
        let session = self.store.session(&self.session_id)?;
        let result = crate::locks::lock_or_recover(&session.data).get(owner, namespace, key);
        result
    }

    async fn data_contains(&self, owner: &rcode_protocol::SessionDataOwner, namespace: &rcode_protocol::DataNamespace, key: &str) -> CoreResult<bool> {
        Ok(self.data_get(owner, namespace, key).await?.is_some())
    }

    async fn data_keys(&self, owner: &rcode_protocol::SessionDataOwner, namespace: &rcode_protocol::DataNamespace) -> CoreResult<Vec<String>> {
        let _state = self.open().await?;
        let session = self.store.session(&self.session_id)?;
        let result = crate::locks::lock_or_recover(&session.data).keys(owner, namespace);
        result
    }

    async fn data_set(&self, owner: &rcode_protocol::SessionDataOwner, namespace: &rcode_protocol::DataNamespace, key: &str, expectation: rcode_protocol::DataExpectation, value: serde_json::Value) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        let _state = self.open().await?;
        let session = self.store.session(&self.session_id)?;
        let result = crate::locks::lock_or_recover(&session.data).set(owner, namespace, key, expectation, value);
        result
    }

    async fn data_remove(&self, owner: &rcode_protocol::SessionDataOwner, namespace: &rcode_protocol::DataNamespace, key: &str, expectation: rcode_protocol::DataExpectation) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        let _state = self.open().await?;
        let session = self.store.session(&self.session_id)?;
        let result = crate::locks::lock_or_recover(&session.data).remove(owner, namespace, key, expectation);
        result
    }

    async fn data_clear(&self, owner: &rcode_protocol::SessionDataOwner, namespace: &rcode_protocol::DataNamespace) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        let _state = self.open().await?;
        let session = self.store.session(&self.session_id)?;
        let result = crate::locks::lock_or_recover(&session.data).clear(owner, namespace);
        result
    }

    async fn load_agent_blob(&self, agent_id: &AgentId, namespace: &str) -> CoreResult<Option<rcode_protocol::AgentBlob>> {
        let _state = self.open().await?;
        id::validate_agent_id(agent_id)?;
        let session = self.store.session(&self.session_id)?;
        let blobs = crate::locks::lock_or_recover(&session.blobs);
        Ok(blobs.get(agent_id).and_then(|entries| entries.get(namespace)).cloned())
    }

    async fn save_agent_blob(&self, agent_id: &AgentId, namespace: &str, expected_revision: Option<u64>, blob: &rcode_protocol::AgentBlob) -> CoreResult<bool> {
        let _state = self.open().await?;
        id::validate_agent_id(agent_id)?;
        let session = self.store.session(&self.session_id)?;
        let mut blobs = crate::locks::lock_or_recover(&session.blobs);
        let current = blobs.get(agent_id).and_then(|entries| entries.get(namespace));
        crate::common::validate_blob_update(current, expected_revision, blob)?;
        blobs.entry(agent_id.clone()).or_default().insert(namespace.to_owned(), blob.clone());
        Ok(true)
    }

    async fn route_metadata(&self) -> CoreResult<SessionMeta> {
        let _state = self.open().await?;
        let session = self.store.session(&self.session_id)?;
        let meta = crate::locks::lock_or_recover(&session.meta).clone();
        Ok(meta)
    }

    async fn patch_route_preference(
        &self,
        expected: Option<rcode_protocol::RoutePreference>,
        replacement: rcode_protocol::RoutePreference,
    ) -> CoreResult<(SessionMeta, bool)> {
        let _state = self.open().await?;
        let session = self.store.session(&self.session_id)?;
        let mut meta = crate::locks::lock_or_recover(&session.meta);
        let changed = rcode_protocol::patch_route_preference(&mut meta, expected.as_ref(), &replacement)?;
        Ok((meta.clone(), changed))
    }

    async fn restore_route_preference(
        &self,
        expected: rcode_protocol::RoutePreference,
        replacement: Option<rcode_protocol::RoutePreference>,
    ) -> CoreResult<(SessionMeta, bool)> {
        let _state = self.open().await?;
        let session = self.store.session(&self.session_id)?;
        let mut meta = crate::locks::lock_or_recover(&session.meta);
        let matched = rcode_protocol::restore_route_preference(&mut meta, &expected, replacement.as_ref())?;
        Ok((meta.clone(), matched))
    }

    async fn append_message(&self, agent_id: &AgentId, message: DialogMessage) -> CoreResult<()> {
        self.append_message_impl(agent_id, message).await
    }

    async fn append_message_with_receipt(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<MessageAppendReceipt> {
        self.append_message_impl(agent_id, message).await?;
        Ok(MessageAppendReceipt { removed_positions: Vec::new() })
    }

    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        let _state = self.open().await?;
        id::validate_agent_id(agent_id)?;
        let session = self.store.session(&self.session_id)?;
        let _blobs = crate::locks::lock_or_recover(&session.blobs);
        let Some(context) = session.existing_context(agent_id) else {
            return Ok(Vec::new());
        };
        let messages = crate::locks::lock_or_recover(&context).clone();
        Ok(messages)
    }

    async fn fork_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()> {
        let _state = self.open().await?;
        id::validate_agent_id(source_agent)?;
        id::validate_agent_id(target_agent)?;
        let session = self.store.session(&self.session_id)?;
        let mut blobs = crate::locks::lock_or_recover(&session.blobs);
        if source_agent == target_agent {
            return Ok(());
        }
        let snapshot = match session.existing_context(source_agent) {
            Some(context) => crate::locks::lock_or_recover(&context).clone(),
            None => Vec::new(),
        };
        let target = session.context(target_agent);
        *crate::locks::lock_or_recover(&target) = snapshot;
        let inherited = blobs.get(source_agent).cloned();
        blobs.remove(target_agent);
        if let Some(inherited) = inherited {
            blobs.insert(target_agent.clone(), inherited);
        }
        Ok(())
    }


    async fn fork_child_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
        active_call_ids: Option<Arc<[String]>>,
    ) -> CoreResult<()> {
        let _state = self.open().await?;
        id::validate_agent_id(source_agent)?;
        id::validate_agent_id(target_agent)?;
        let session = self.store.session(&self.session_id)?;
        let mut blobs = crate::locks::lock_or_recover(&session.blobs);
        if source_agent == target_agent {
            return Err(crate::common::data_error(
                "child fork source and target must differ",
            ));
        }
        fork_child_contexts(
            &session,
            source_agent,
            target_agent,
            active_call_ids.as_deref(),
        )?;
        let inherited = blobs.get(source_agent).cloned();
        blobs.remove(target_agent);
        if let Some(inherited) = inherited {
            blobs.insert(target_agent.clone(), inherited);
        }
        Ok(())
    }


    async fn record_turn_metrics(&self, record: &TurnMetricsRecord) -> CoreResult<bool> {
        let _state = self.open().await?;
        id::validate_agent_id(&record.agent_id)?;
        if record.validate_intervals().is_err() {
            return Err(data_error("turn metrics intervals are invalid"));
        }
        let session = self.store.session(&self.session_id)?;
        let mut records = crate::locks::lock_or_recover(&session.turn_metrics);
        if records.iter().any(|existing| existing.record_id == record.record_id) {
            return Ok(true);
        }
        records.push(record.clone());
        Ok(true)
    }

    async fn summarize_turn_metrics(&self) -> CoreResult<Option<TurnMetricsSummary>> {
        let _state = self.open().await?;
        let session = self.store.session(&self.session_id)?;
        let records = crate::locks::lock_or_recover(&session.turn_metrics);
        let mut summary = TurnMetricsSummary {
            subagent_totals: Some(TurnMetricsTotals::default()),
            ..TurnMetricsSummary::default()
        };
        for record in records.iter() {
            summary.push(record);
        }
        Ok(Some(summary))
    }

    // Spec: STR-API-05
    async fn load_turn_metrics_page(
        &self,
        after_record_id: Option<&str>,
        limit: usize,
    ) -> CoreResult<Option<TurnMetricsPage>> {
        let _state = self.open().await?;
        if !(1..=TURN_METRICS_PAGE_MAX_LIMIT).contains(&limit) {
            return Err(crate::common::data_error(
                "turn metrics page limit is outside the supported range",
            ));
        }
        let session = self.store.session(&self.session_id)?;
        let meta = crate::locks::lock_or_recover(&session.meta);
        if &meta.session_id != &self.session_id {
            return Err(crate::common::data_error("session metadata identity mismatch"));
        }
        drop(meta);

        let records = crate::locks::lock_or_recover(&session.turn_metrics);
        let start = match after_record_id {
            Some(cursor) => records
                .iter()
                .position(|record| record.record_id.as_str() == cursor)
                .map(|index| index + 1)
                .ok_or_else(|| crate::common::data_error("turn metrics cursor was not found"))?,
            None => 0,
        };
        let end = start.saturating_add(limit).min(records.len());
        let page_records = records[start..end]
            .iter()
            .cloned()
            .map(TurnMetricsView::from)
            .collect();
        let next_cursor = if end < records.len() {
            Some(records[end - 1].record_id.clone())
        } else {
            None
        };
        Ok(Some(TurnMetricsPage { records: page_records, next_cursor }))
    }

    // Spec: STR-API-05
    async fn load_turn_metrics_by_record_ids(
        &self,
        record_ids: &[String],
    ) -> CoreResult<Option<Vec<TurnMetricsView>>> {
        let _state = self.open().await?;
        if record_ids.len() > 2_000 {
            return Err(crate::common::data_error(
                "turn metrics record ID batch exceeds the supported limit",
            ));
        }
        let session = self.store.session(&self.session_id)?;
        let meta = crate::locks::lock_or_recover(&session.meta);
        if &meta.session_id != &self.session_id {
            return Err(crate::common::data_error("session metadata identity mismatch"));
        }
        drop(meta);

        let requested = record_ids.iter().map(String::as_str).collect::<HashSet<_>>();
        if requested.is_empty() {
            return Ok(Some(Vec::new()));
        }

        let records = crate::locks::lock_or_recover(&session.turn_metrics);
        let mut views = Vec::with_capacity(requested.len().min(records.len()));
        for record in records.iter() {
            if requested.contains(record.record_id.as_str()) {
                views.push(TurnMetricsView::from(record.clone()));
            }
        }
        Ok(Some(views))
    }


    // Spec: PROTO-API-06, STR-API-05
    async fn register_child_conversation(
        &self,
        conversation: &ChildConversation,
    ) -> CoreResult<bool> {
        let _state = self.open().await?;
        id::validate_agent_id(&conversation.child_agent_id)?;
        id::validate_agent_id(&conversation.parent_agent_id)?;
        let session = self.store.session(&self.session_id)?;
        let mut conversations = crate::locks::lock_or_recover(&session.child_conversations);
        match conversations.get(&conversation.child_agent_id) {
            Some(existing) if crate::common::child_registration_matches(existing, conversation) => {
                Ok(true)
            }
            Some(_) => Err(crate::common::data_error(format!(
                "conflicting child conversation registration for '{}'",
                conversation.child_agent_id.0
            ))),
            None => {
                conversations.insert(conversation.child_agent_id.clone(), conversation.clone());
                Ok(true)
            }
        }
    }

    // Spec: PROTO-API-06, STR-API-05
    async fn register_named_child_conversation(
        &self,
        conversation: &ChildConversation,
        fork: Option<(&AgentId, Option<Arc<[String]>>)>,
    ) -> CoreResult<bool> {
        let _state = self.open().await?;
        id::validate_agent_id(&conversation.child_agent_id)?;
        id::validate_agent_id(&conversation.parent_agent_id)?;
        if let Some((source_agent, _)) = fork {
            id::validate_agent_id(source_agent)?;
        }
        let session = self.store.session(&self.session_id)?;
        let mut blobs = crate::locks::lock_or_recover(&session.blobs);
        let mut conversations = crate::locks::lock_or_recover(&session.child_conversations);
        if let Some(existing) = conversations.get(&conversation.child_agent_id) {
            if crate::common::child_registration_matches(existing, conversation) {
                return Ok(true);
            }
            return Err(crate::common::data_error(format!(
                "conflicting child conversation registration for '{}'",
                conversation.child_agent_id.0
            )));
        }
        if conversations
            .values()
            .any(|existing| child_name_conflicts(existing, conversation))
        {
            return Err(data_error(
                "child conversation name conflicts with an existing registration",
            ));
        }
        match fork {
            Some((source_agent, active_call_ids)) => {
                fork_child_admit_contexts(
                    &session,
                    source_agent,
                    &conversation.child_agent_id,
                    active_call_ids.as_deref(),
                    conversation,
                    &mut conversations,
                )?;
                let inherited = blobs.get(source_agent).cloned();
                blobs.remove(&conversation.child_agent_id);
                if let Some(inherited) = inherited {
                    blobs.insert(conversation.child_agent_id.clone(), inherited);
                }
                Ok(true)
            }
            None => {
                conversations.insert(
                    conversation.child_agent_id.clone(),
                    conversation.clone(),
                );
                Ok(true)
            }
        }
    }

    // Spec: PROTO-API-06, STR-API-05
    async fn record_child_resume(
        &self,
        child_agent_id: &AgentId,
        resumed_at: u64,
    ) -> CoreResult<bool> {
        let _state = self.open().await?;
        id::validate_agent_id(child_agent_id)?;
        let session = self.store.session(&self.session_id)?;
        let mut conversations = crate::locks::lock_or_recover(&session.child_conversations);
        let conversation = conversations.get_mut(child_agent_id).ok_or_else(|| {
            crate::common::data_error(format!(
                "child conversation '{}' is not registered",
                child_agent_id.0
            ))
        })?;
        conversation.resumed_at = Some(resumed_at);
        Ok(true)
    }

    // Spec: STR-API-05
    async fn load_child_conversation(
        &self,
        child_agent_id: &AgentId,
    ) -> CoreResult<Option<ChildConversation>> {
        let _state = self.open().await?;
        id::validate_agent_id(child_agent_id)?;
        let session = self.store.session(&self.session_id)?;
        let conversation = crate::locks::lock_or_recover(&session.child_conversations)
            .get(child_agent_id)
            .cloned();
        Ok(conversation)
    }

    // Spec: STR-API-05
    async fn list_child_conversations(&self) -> CoreResult<Option<Vec<ChildConversation>>> {
        let _state = self.open().await?;
        let session = self.store.session(&self.session_id)?;
        let mut conversations = crate::locks::lock_or_recover(&session.child_conversations)
            .values()
            .cloned()
            .collect::<Vec<_>>();
        conversations.sort_by(|left, right| {
            left.child_agent_id.0.cmp(&right.child_agent_id.0)
        });
        Ok(Some(conversations))
    }




    async fn load_prompt_cache(&self, agent_id: &AgentId) -> CoreResult<Vec<SessionPromptCache>> {
        let _state = self.open().await?;
        id::validate_agent_id(agent_id)?;
        let session = self.store.session(&self.session_id)?;
        let cache = crate::locks::lock_or_recover(&session.prompt_cache);
        Ok(cache.records(agent_id))
    }

    async fn store_prompt_cache(
        &self,
        agent_id: &AgentId,
        records: &[SessionPromptCache],
    ) -> CoreResult<bool> {
        let _state = self.open().await?;
        id::validate_agent_id(agent_id)?;
        validate_prompt_cache_records(records)?;
        let session = self.store.session(&self.session_id)?;
        crate::locks::lock_or_recover(&session.prompt_cache)
            .merge(agent_id, records)
            .map_err(|_| crate::common::data_error("prompt cache update was rejected"))?;
        Ok(true)
    }

    // Spec: PROTO-API-06, STR-API-03
    async fn load_agent_recovery(
        &self,
        agent_id: &AgentId,
    ) -> CoreResult<Option<AgentRecovery>> {
        let _state = self.open().await?;
        id::validate_agent_id(agent_id)?;
        let session = self.store.session(&self.session_id)?;
        let record = crate::locks::lock_or_recover(&session.recovery)
            .get(agent_id)
            .cloned();
        match record {
            Some(record) => {
                validate_recovery_record(&self.session_id, agent_id, &record)?;
                Ok(Some(record))
            }
            None => Ok(None),
        }
    }

    // Spec: PROTO-API-06, STR-API-03
    async fn store_agent_recovery(
        &self,
        agent_id: &AgentId,
        recovery: &AgentRecovery,
    ) -> CoreResult<bool> {
        let _state = self.open().await?;
        id::validate_agent_id(agent_id)?;
        validate_recovery_record(&self.session_id, agent_id, recovery)?;
        let session = self.store.session(&self.session_id)?;
        let mut records = crate::locks::lock_or_recover(&session.recovery);
        records.insert(agent_id.clone(), recovery.clone());
        Ok(true)
    }

    async fn release(&self) -> CoreResult<()> {
        let mut state = self.state.write().await;
        if state.released {
            return Ok(());
        }
        state.released = true;
        match state.hold.take() {
            Some(hold) => hold.release(),
            None => Ok(()),
        }
    }
}



fn validate_prompt_cache_records(records: &[SessionPromptCache]) -> CoreResult<()> {
    if records.is_empty() {
        return Ok(());
    }
    if records.len() == 1 {
        return prompt_cache_record_is_valid(&records[0])
            .then_some(())
            .ok_or_else(|| crate::common::data_error("invalid prompt cache records"));
    }
    let mut bindings = HashSet::with_capacity(records.len());
    for record in records {
        if !prompt_cache_record_is_valid(record)
            || !bindings.insert((record.binding.version, record.binding.digest.as_str()))
        {
            return Err(crate::common::data_error("invalid prompt cache records"));
        }
    }
    Ok(())
}

fn prompt_cache_record_is_valid(record: &SessionPromptCache) -> bool {
    record.version == 1
        && record.binding.version == 1
        && is_cache_digest(&record.binding.digest)
        && match &record.strategy {
            PromptCacheStrategy::OpenaiResponses { affinity } => is_cache_digest(affinity),
            PromptCacheStrategy::AnthropicMessagesAuto | PromptCacheStrategy::Implicit => true,
        }
}

fn is_cache_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn fork_child_admit_contexts(
    session: &MemorySession,
    source_agent: &AgentId,
    target_agent: &AgentId,
    active_call_ids: Option<&[String]>,
    registration: &ChildConversation,
    conversations: &mut HashMap<AgentId, ChildConversation>,
) -> CoreResult<()> {
    if source_agent == target_agent {
        return Err(crate::common::data_error(
            "child fork source and target must differ",
        ));
    }
    let mut contexts = crate::locks::lock_or_recover(&session.contexts);
    let source = contexts.get(source_agent).cloned();
    let target = contexts.get(target_agent).cloned();
    match (source, target) {
        (Some(source), Some(target)) => {
            drop(contexts);
            let (source_messages, mut target_messages) =
                if source_agent.0.as_str() < target_agent.0.as_str() {
                    let source_messages = crate::locks::lock_or_recover(&source);
                    let target_messages = crate::locks::lock_or_recover(&target);
                    (source_messages, target_messages)
                } else {
                    let target_messages = crate::locks::lock_or_recover(&target);
                    let source_messages = crate::locks::lock_or_recover(&source);
                    (source_messages, target_messages)
                };
            let retained = child_history_prefix(&source_messages, active_call_ids)
                .map_err(crate::common::data_error)?
                .to_vec();
            *target_messages = retained;
            conversations.insert(
                registration.child_agent_id.clone(),
                registration.clone(),
            );
            Ok(())
        }
        (Some(source), None) => {
            let source_messages = crate::locks::lock_or_recover(&source);
            let retained = child_history_prefix(&source_messages, active_call_ids)
                .map_err(crate::common::data_error)?
                .to_vec();
            drop(source_messages);
            let target_context = Arc::new(Mutex::new(retained));
            conversations.insert(
                registration.child_agent_id.clone(),
                registration.clone(),
            );
            contexts.insert(target_agent.clone(), target_context);
            Ok(())
        }
        (None, Some(target)) => {
            let mut target_messages = crate::locks::lock_or_recover(&target);
            let retained = child_history_prefix(&[], active_call_ids)
                .map_err(crate::common::data_error)?
                .to_vec();
            *target_messages = retained;
            conversations.insert(
                registration.child_agent_id.clone(),
                registration.clone(),
            );
            Ok(())
        }
        (None, None) => {
            let retained = child_history_prefix(&[], active_call_ids)
                .map_err(crate::common::data_error)?
                .to_vec();
            conversations.insert(
                registration.child_agent_id.clone(),
                registration.clone(),
            );
            contexts.insert(
                target_agent.clone(),
                Arc::new(Mutex::new(retained)),
            );
            Ok(())
        }
    }
}

fn fork_child_contexts(
    session: &MemorySession,
    source_agent: &AgentId,
    target_agent: &AgentId,
    active_call_ids: Option<&[String]>,
) -> CoreResult<()> {
    let mut contexts = crate::locks::lock_or_recover(&session.contexts);
    let source = contexts.get(source_agent).cloned();
    let target = contexts.get(target_agent).cloned();
    match (source, target) {
        (Some(source), Some(target)) => {
            drop(contexts);
            fork_child_context_pair_with_lock_seam(
                source_agent,
                &source,
                target_agent,
                &target,
                active_call_ids,
                || {},
                || {},
            )
        }
        (Some(source), None) => {
            let source_messages = crate::locks::lock_or_recover(&source);
            let prefix = child_history_prefix(&source_messages, active_call_ids)
                .map_err(crate::common::data_error)?;
            contexts.insert(
                target_agent.clone(),
                Arc::new(Mutex::new(prefix.to_vec())),
            );
            Ok(())
        }
        (None, Some(target)) => {
            let mut target_messages = crate::locks::lock_or_recover(&target);
            let prefix =
                child_history_prefix(&[], active_call_ids).map_err(crate::common::data_error)?;
            *target_messages = prefix.to_vec();
            Ok(())
        }
        (None, None) => {
            let prefix =
                child_history_prefix(&[], active_call_ids).map_err(crate::common::data_error)?;
            contexts.insert(
                target_agent.clone(),
                Arc::new(Mutex::new(prefix.to_vec())),
            );
            Ok(())
        }
    }
}

fn fork_child_context_pair_with_lock_seam<F, G>(
    source_agent: &AgentId,
    source: &Arc<Mutex<Vec<DialogMessage>>>,
    target_agent: &AgentId,
    target: &Arc<Mutex<Vec<DialogMessage>>>,
    active_call_ids: Option<&[String]>,
    after_first_lock: F,
    after_both_locks: G,
) -> CoreResult<()>
where
    F: FnOnce(),
    G: FnOnce(),
{
    let (source_messages, mut target_messages) =
        if source_agent.0.as_str() < target_agent.0.as_str() {
            let source_messages = crate::locks::lock_or_recover(source);
            after_first_lock();
            let target_messages = crate::locks::lock_or_recover(target);
            (source_messages, target_messages)
        } else {
            let target_messages = crate::locks::lock_or_recover(target);
            after_first_lock();
            let source_messages = crate::locks::lock_or_recover(source);
            (source_messages, target_messages)
        };
    after_both_locks();
    let prefix = child_history_prefix(&source_messages, active_call_ids)
        .map_err(crate::common::data_error)?;
    *target_messages = prefix.to_vec();
    Ok(())
}


#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::sync::TryLockError;

    /// The controlled seam forces a source append before snapshot acquisition and proves the
    /// source remains locked through child-history validation and target installation.
    #[test]
    fn child_fork_keeps_source_locked_until_target_installation() {
        let source_agent = AgentId::new("z-source");
        let target_agent = AgentId::new("a-target");
        let initial_message = DialogMessage::user("before fork", 1);
        let appended_message = DialogMessage::user("raced append", 2);
        let expected = vec![initial_message.clone(), appended_message.clone()];
        let source = Arc::new(Mutex::new(vec![initial_message]));
        let target = Arc::new(Mutex::new(Vec::new()));

        let (first_locked_tx, first_locked_rx) = mpsc::channel();
        let (continue_tx, continue_rx) = mpsc::channel();
        let (both_locked_tx, both_locked_rx) = mpsc::channel();
        let (finish_tx, finish_rx) = mpsc::channel();
        let worker_source = Arc::clone(&source);
        let worker_target = Arc::clone(&target);
        let worker = std::thread::spawn(move || {
            fork_child_context_pair_with_lock_seam(
                &source_agent,
                &worker_source,
                &target_agent,
                &worker_target,
                None,
                || {
                    first_locked_tx.send(()).expect("signal first context lock");
                    continue_rx.recv().expect("continue after racing append");
                },
                || {
                    both_locked_tx.send(()).expect("signal both context locks");
                    finish_rx.recv().expect("continue to target installation");
                },
            )
        });

        first_locked_rx.recv().expect("wait for first context lock");
        let append_succeeded = match source.try_lock() {
            Ok(mut messages) => {
                messages.push(appended_message);
                true
            }
            Err(_) => false,
        };
        continue_tx.send(()).expect("resume child fork");

        both_locked_rx.recv().expect("wait for both context locks");
        let source_remained_locked =
            matches!(source.try_lock(), Err(TryLockError::WouldBlock));
        finish_tx.send(()).expect("resume target installation");

        worker.join().expect("join child fork").expect("fork valid history");
        assert!(append_succeeded, "source must remain writable before its snapshot is locked");
        assert!(source_remained_locked, "source must stay locked through target installation");
        assert_eq!(*crate::locks::lock_or_recover(&target), expected);
    }

    #[tokio::test]
    async fn exact_fork_copies_context_blobs_and_removes_stale_target_blobs() {
        let store = Arc::new(MemorySessionStore::new());
        let session_id = SessionId::new("exact-blob-fork");
        store
            .create_session(SessionMeta {
                session_id: session_id.clone(),
                title: None,
                created_at_ms: 1,
                directory: None,
                tags: Vec::new(),
                metadata: BTreeMap::new(),
                extra: serde_json::Map::new(),
            })
            .await
            .expect("create session");
        let lease = store.lease_session(&session_id).await.expect("lease session");
        let source = AgentId::new("source");
        let target = AgentId::new("target");
        let empty_source = AgentId::new("empty-source");

        let context_blob = rcode_protocol::AgentBlob {
            version: 4,
            revision: 2,
            payload: br#"{"notes":{"text":"retained"},"projection":{"logical_start":3}}"#.to_vec(),
        };
        let secondary_blob = rcode_protocol::AgentBlob {
            version: 0,
            revision: 1,
            payload: vec![1, 2, 3, 255],
        };
        let stale_blob = rcode_protocol::AgentBlob {
            version: 9,
            revision: 1,
            payload: vec![42],
        };
        let initial_context_blob = rcode_protocol::AgentBlob {
            revision: 1,
            ..context_blob.clone()
        };
        lease
            .save_agent_blob(&source, "context_management", None, &initial_context_blob)
            .await
            .expect("save initial source context blob");
        lease
            .save_agent_blob(&source, "context_management", Some(1), &context_blob)
            .await
            .expect("save source context blob");
        lease
            .save_agent_blob(&source, "notes/custom", None, &secondary_blob)
            .await
            .expect("save source secondary blob");
        lease
            .save_agent_blob(&target, "context_management", None, &stale_blob)
            .await
            .expect("save stale target context blob");
        lease
            .save_agent_blob(&target, "stale/extra", None, &stale_blob)
            .await
            .expect("save stale target extra blob");
        lease
            .append_message(&source, DialogMessage::user("source history", 1))
            .await
            .expect("append source message");
        lease
            .append_message(&target, DialogMessage::user("stale target history", 2))
            .await
            .expect("append target message");

        lease
            .fork_messages(&source, &target)
            .await
            .expect("exact fork");

        assert_eq!(
            lease.load_messages(&target).await.expect("target history"),
            vec![DialogMessage::user("source history", 1)]
        );
        assert_eq!(
            lease.load_agent_blob(&target, "context_management").await.unwrap(),
            Some(context_blob)
        );
        assert_eq!(
            lease.load_agent_blob(&target, "notes/custom").await.unwrap(),
            Some(secondary_blob)
        );
        assert_eq!(lease.load_agent_blob(&target, "stale/extra").await.unwrap(), None);

        lease
            .fork_messages(&empty_source, &target)
            .await
            .expect("exact fork from blob-less missing source");
        assert!(lease.load_messages(&target).await.unwrap().is_empty());
        assert_eq!(lease.load_agent_blob(&target, "context_management").await.unwrap(), None);
        assert_eq!(lease.load_agent_blob(&target, "notes/custom").await.unwrap(), None);

        lease.release().await.expect("release lease");
    }
}
