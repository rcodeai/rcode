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
    AgentId, ChildConversation, DialogMessage, SessionId, SessionLease, SessionMeta,
    SessionPromptCache, SessionStore, TurnMetricsPage, TurnMetricsRecord, TurnMetricsSummary,
    TurnMetricsTotals, TurnMetricsView, TURN_METRICS_PAGE_MAX_LIMIT,
};
use crate::MAX_TURN_METRICS_RECORD_IDS;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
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

/// One process-local session: mutable committed metadata, message maps, child registry, and its
/// lease lock.
struct SessionSlot {
    meta: Mutex<SessionMeta>,
    messages: Mutex<HashMap<AgentId, Vec<DialogMessage>>>,
    turn_metrics: Mutex<Vec<TurnMetricsRecord>>,
    child_conversations: Mutex<HashMap<AgentId, ChildConversation>>,
    prompt_cache: Mutex<SessionPromptCacheState>,
    lock: Arc<Semaphore>,
}

/// One complete fallback session used to install restored state atomically (`AGT-API-08`).
pub(crate) struct FallbackSessionSnapshot {
    pub(crate) meta: SessionMeta,
    pub(crate) agents: Vec<(AgentId, Vec<DialogMessage>)>,
    pub(crate) turn_metrics: Vec<TurnMetricsRecord>,
    pub(crate) child_conversations: Vec<ChildConversation>,
}

/// Bounded, process-local session/message store used when no sibling storage extension exists.
pub(crate) struct InMemorySessionStore {
    sessions: Mutex<HashMap<SessionId, Arc<SessionSlot>>>,
}

impl Default for InMemorySessionStore {
    fn default() -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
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

    /// Reads one session's authoritative metadata while the caller retains its fallback lease.
    pub(crate) fn session_meta(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        Ok(lock_or_recover(&self.slot(session_id)?.meta).clone())
    }

    /// Agent IDs with stored history in one session, sorted ascending (`AGT-API-08` capture).
    pub(crate) fn agent_ids(&self, session_id: &SessionId) -> CoreResult<Vec<AgentId>> {
        let slot = self.slot(session_id)?;
        let mut ids: Vec<AgentId> = lock_or_recover(&slot.messages).keys().cloned().collect();
        ids.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(ids)
    }
    /// Ordered terminal execution journal, read while the caller retains this session's lease.
    pub(crate) fn turn_metric_records(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Vec<TurnMetricsRecord>> {
        Ok(lock_or_recover(&self.slot(session_id)?.turn_metrics).clone())
    }

    /// Immutable child registrations sorted by child ID, read while the caller retains the
    /// fallback session lease.
    pub(crate) fn child_conversations(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Vec<ChildConversation>> {
        let slot = self.slot(session_id)?;
        let mut children: Vec<ChildConversation> = lock_or_recover(&slot.child_conversations)
            .values()
            .cloned()
            .collect();
        children.sort_by(|left, right| left.child_agent_id.0.cmp(&right.child_agent_id.0));
        Ok(children)
    }

    /// Atomically replaces the complete fallback session/message state (`AGT-API-08`).
    ///
    /// Each installed slot receives fresh message/lock state; no lease is acquired or held.
    pub(crate) fn replace_all(&self, sessions: Vec<FallbackSessionSnapshot>) {
        let mut installed = HashMap::with_capacity(sessions.len());
        for snapshot in sessions {
            let mut messages = HashMap::with_capacity(snapshot.agents.len());
            for (agent_id, history) in snapshot.agents {
                messages.insert(agent_id, history);
            }
            let mut child_conversations =
                HashMap::with_capacity(snapshot.child_conversations.len());
            for child in snapshot.child_conversations {
                child_conversations.insert(child.child_agent_id.clone(), child);
            }
            installed.insert(
                snapshot.meta.session_id.clone(),
                Arc::new(SessionSlot {
                    meta: Mutex::new(snapshot.meta),
                    messages: Mutex::new(messages),
                    turn_metrics: Mutex::new(snapshot.turn_metrics),
                    child_conversations: Mutex::new(child_conversations),
                    prompt_cache: Mutex::new(SessionPromptCacheState::default()),
                    lock: Arc::new(Semaphore::new(1)),
                }),
            );
        }
        *lock_or_recover(&self.sessions) = installed;
    }

    async fn acquire_internal(
        &self,
        slot: &SessionSlot,
    ) -> CoreResult<OwnedSemaphorePermit> {
        Arc::clone(&slot.lock)
            .acquire_owned()
            .await
            .map_err(|_| external("session lease is unavailable".to_string()))
    }
}

#[async_trait]
impl SessionStore for InMemorySessionStore {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        let slot = Arc::new(SessionSlot {
            meta: Mutex::new(meta.clone()),
            messages: Mutex::new(HashMap::new()),
            turn_metrics: Mutex::new(Vec::new()),
            child_conversations: Mutex::new(HashMap::new()),
            prompt_cache: Mutex::new(SessionPromptCacheState::default()),
            lock: Arc::new(Semaphore::new(1)),
        });
        {
            let mut sessions = lock_or_recover(&self.sessions);
            if sessions.contains_key(&meta.session_id) {
                return Err(external(format!(
                    "session already exists: {}",
                    meta.session_id.0
                )));
            }
            sessions.insert(meta.session_id.clone(), Arc::clone(&slot));
        }
        // The store takes the per-session lease internally and releases it before returning.
        let permit = self.acquire_internal(&slot).await?;
        // Do not report success for a slot a racing delete removed while this create waited.
        let current = {
            let sessions = lock_or_recover(&self.sessions);
            sessions
                .get(&meta.session_id)
                .map_or(false, |current| Arc::ptr_eq(current, &slot))
        };
        drop(permit);
        if current {
            Ok(())
        } else {
            Err(external(format!("session not found: {}", meta.session_id.0)))
        }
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
        let slot = self.slot(session_id)?;
        // Standalone leased read: acquire, read committed metadata, release before returning.
        let permit = self.acquire_internal(&slot).await?;
        // A delete that won the lease race removes the slot while this read waits.
        let meta = {
            let sessions = lock_or_recover(&self.sessions);
            match sessions.get(session_id) {
                Some(current) if Arc::ptr_eq(current, &slot) => {
                    Some(lock_or_recover(&slot.meta).clone())
                }
                _ => None,
            }
        };
        drop(permit);
        meta.ok_or_else(|| external(format!("session not found: {}", session_id.0)))
    }

    /// Atomically replaces session metadata while holding the session's internal lease.
    ///
    /// Spec: STR-API-03, STR-API-05, STR-ACC-17, PROTO-API-06
    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        let slot = self.slot(session_id)?;
        let permit = self.acquire_internal(&slot).await?;
        let updated = {
            let sessions = lock_or_recover(&self.sessions);
            match sessions.get(session_id) {
                Some(current) if Arc::ptr_eq(current, &slot) => {
                    let mut meta = lock_or_recover(&slot.meta);
                    meta.metadata = metadata;
                    Some(meta.clone())
                }
                _ => None,
            }
        };
        drop(permit);
        updated.ok_or_else(|| external(format!("session not found: {}", session_id.0)))
    }


    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<()> {
        let slot = match lock_or_recover(&self.sessions).get(session_id).cloned() {
            Some(slot) => slot,
            None => return Ok(()),
        };
        // Wait for the current holder before removing the session.
        let _permit = self.acquire_internal(&slot).await?;
        {
            let mut sessions = lock_or_recover(&self.sessions);
            if sessions
                .get(session_id)
                .map_or(false, |current| Arc::ptr_eq(current, &slot))
            {
                sessions.remove(session_id);
            }
        }
        lock_or_recover(&slot.messages).clear();
        lock_or_recover(&slot.turn_metrics).clear();
        lock_or_recover(&slot.child_conversations).clear();
        *lock_or_recover(&slot.prompt_cache) = SessionPromptCacheState::default();
        Ok(())
    }

    async fn lease_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Arc<dyn SessionLease>> {
        let slot = self.slot(session_id)?;
        let permit = self.acquire_internal(&slot).await?;
        // Do not hand out a lease for a session deleted while acquisition waited.
        let current = {
            let sessions = lock_or_recover(&self.sessions);
            sessions
                .get(session_id)
                .map_or(false, |current| Arc::ptr_eq(current, &slot))
        };
        if !current {
            drop(permit);
            return Err(external(format!("session not found: {}", session_id.0)));
        }
        Ok(Arc::new(InMemorySessionLease {
            session_id: session_id.clone(),
            slot,
            permit: Mutex::new(Some(permit)),
        }))
    }
}

/// Process-local exclusive lease backing the fallback store.
struct InMemorySessionLease {
    session_id: SessionId,
    slot: Arc<SessionSlot>,
    permit: Mutex<Option<OwnedSemaphorePermit>>,
}

impl InMemorySessionLease {
    fn ensure_active(
        &self,
    ) -> CoreResult<MutexGuard<'_, Option<OwnedSemaphorePermit>>> {
        let permit = lock_or_recover(&self.permit);
        if permit.is_none() {
            return Err(external(format!(
                "session lease already released: {}",
                self.session_id.0
            )));
        }
        Ok(permit)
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
        let _ = lock_or_recover(&self.permit).take();
    }
}

#[async_trait]
impl SessionLease for InMemorySessionLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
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
            let snapshot = messages.get(source_agent).cloned().unwrap_or_default();
            messages.insert(target_agent.clone(), snapshot);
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
            if source_agent == target_agent {
                return Err(external(
                    "child fork source and target must differ".to_string(),
                ));
            }
            let mut messages = lock_or_recover(&self.slot.messages);
            let source_history = messages
                .get(source_agent)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let child_history = child_history_prefix(source_history, active_call_ids.as_deref())
                .map_err(external)?
                .to_vec();
            messages.insert(target_agent.clone(), child_history);
            Ok(())
        })
    }
    async fn record_turn_metrics(&self, record: &TurnMetricsRecord) -> CoreResult<bool> {
        self.with_active(|| {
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
                Some(existing) if existing == child => Ok(true),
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

    async fn release(&self) -> CoreResult<()> {
        let permit = lock_or_recover(&self.permit).take();
        drop(permit);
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
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: std::collections::BTreeMap::new(),
            extra: serde_json::Map::new(),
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
                stream_output: None,
                request_output: None,
            },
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

    /// `PROTO-API-06`: deleting a missing session is a successful no-op.
    #[tokio::test]
    async fn delete_missing_session_succeeds_and_clears_existing_state() {
        let store = InMemorySessionStore::new();
        let missing = SessionId::new("missing");
        store
            .delete_session(&missing)
            .await
            .expect("deleting a missing session must succeed");
        store
            .delete_session(&missing)
            .await
            .expect("repeated delete must succeed");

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

        store
            .delete_session(&session_id)
            .await
            .expect("delete existing session");
        assert!(store.list_sessions().await.expect("list").is_empty());
        let error = store
            .lease_session(&session_id)
            .await
            .err()
            .expect("deleted session lease must be gone");
        assert_eq!(external_identity(&error), EXTENSION_IDENTITY);
        store
            .delete_session(&session_id)
            .await
            .expect("deleting the already-removed session must succeed");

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
        let lock = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&lock)
            .try_acquire_owned()
            .expect("acquire test lease");
        let slot = Arc::new(SessionSlot {
            meta: Mutex::new(session_meta("s1")),
            messages: Mutex::new(HashMap::new()),
            turn_metrics: Mutex::new(Vec::new()),
            child_conversations: Mutex::new(HashMap::new()),
            prompt_cache: Mutex::new(SessionPromptCacheState::default()),
            lock,
        });
        let lease = Arc::new(InMemorySessionLease {
            session_id,
            slot,
            permit: Mutex::new(Some(permit)),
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
            lease.permit.try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ));
        finish_tx.send(()).expect("finish journal operation");
        assert!(operation.join().expect("journal operation thread").is_ok());
        assert!(lease.permit.try_lock().is_ok());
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

    #[tokio::test]
    async fn fallback_prompt_cache_is_cold_after_snapshot_restore() {
        let store = InMemorySessionStore::new();
        let meta = session_meta("s1");
        let session_id = meta.session_id.clone();
        let agent_id = AgentId::new("agent-a");
        store.create_session(meta).await.expect("create session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");
        let record = SessionPromptCache {
            version: 1,
            binding: rcode_protocol::PromptCacheBinding {
                version: 1,
                digest: format!("{:064x}", 1),
            },
            strategy: rcode_protocol::PromptCacheStrategy::Implicit,
            usage: None,
        };
        assert!(lease
            .store_prompt_cache(&agent_id, std::slice::from_ref(&record))
            .await
            .expect("store cache before snapshot"));
        lease
            .append_message(&agent_id, DialogMessage::user("kept", 1))
            .await
            .expect("append history");
        let snapshot = FallbackSessionSnapshot {
            meta: store.session_meta(&session_id).expect("snapshot metadata"),
            agents: vec![(
                agent_id.clone(),
                lease.load_messages(&agent_id).await.expect("snapshot history"),
            )],
            turn_metrics: store
                .turn_metric_records(&session_id)
                .expect("snapshot metrics"),
            child_conversations: store
                .child_conversations(&session_id)
                .expect("snapshot children"),
        };
        lease.release().await.expect("release before restore");

        store.replace_all(vec![snapshot]);
        let restored = store
            .lease_session(&session_id)
            .await
            .expect("lease restored session");
        assert!(
            restored
                .load_prompt_cache(&agent_id)
                .await
                .expect("restored prompt cache")
                .is_empty(),
            "fallback snapshot restore starts with a cold cache"
        );
        assert_eq!(
            restored
                .load_messages(&agent_id)
                .await
                .expect("restored history"),
            vec![DialogMessage::user("kept", 1)]
        );
        restored.release().await.expect("release restored lease");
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
            &ToolCallResult {
                call_id: "call-reused".to_string(),
                name: "test_tool".to_string(),
                output: "earlier result".to_string(),
                is_error: false,
                truncated: false,
            },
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
                        &ToolCallResult {
                            call_id: call_id.to_string(),
                            name: "test_tool".to_string(),
                            output: "active result".to_string(),
                            is_error: false,
                            truncated: false,
                        },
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

        let mut metadata = std::collections::BTreeMap::new();
        metadata.insert("model".to_string(), "provider/model".to_string());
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
        assert_eq!(
            updated.metadata.get("model").map(String::as_str),
            Some("provider/model")
        );
        let mut expected = original;
        expected.metadata = updated.metadata.clone();
        assert_eq!(updated, expected);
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
            context_mode: rcode_protocol::ContextMode::Isolated,
        };
        let child_a = ChildConversation {
            child_agent_id: AgentId::new("child-a"),
            parent_agent_id: AgentId::new("agent-a"),
            role: None,
            context_mode: rcode_protocol::ContextMode::Isolated,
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
        assert_eq!(listed, vec![child_a, child_z]);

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
}
