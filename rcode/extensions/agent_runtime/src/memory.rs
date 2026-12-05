//! Internal in-memory `SessionStore` fallback (`AGT-DEC-02`).
//!
//! Used only when no `SessionStore` service is registered in the composition; the fallback keeps
//! message history for the lifetime of the agent runtime so minimal presets still work. It
//! provides the same exclusive per-session lease surface as a shared store, with process-local
//! exclusion (`AGT-API-07`, `PROTO-API-06`).

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{
    AgentId, DialogMessage, SessionId, SessionLease, SessionMeta, SessionStore,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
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

/// One process-local session: mutable committed metadata, message maps, and its lease lock.
struct SessionSlot {
    meta: Mutex<SessionMeta>,
    messages: Mutex<HashMap<AgentId, Vec<DialogMessage>>>,
    lock: Arc<Semaphore>,
}

/// One complete fallback session used to install restored state atomically (`AGT-API-08`).
pub(crate) struct FallbackSessionSnapshot {
    pub(crate) meta: SessionMeta,
    pub(crate) agents: Vec<(AgentId, Vec<DialogMessage>)>,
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

    /// Atomically replaces the complete fallback session/message state (`AGT-API-08` restore).
    ///
    /// Each installed slot receives fresh message/lock state; no lease is acquired or held.
    pub(crate) fn replace_all(&self, sessions: Vec<FallbackSessionSnapshot>) {
        let mut installed = HashMap::with_capacity(sessions.len());
        for snapshot in sessions {
            let mut messages = HashMap::with_capacity(snapshot.agents.len());
            for (agent_id, history) in snapshot.agents {
                messages.insert(agent_id, history);
            }
            installed.insert(
                snapshot.meta.session_id.clone(),
                Arc::new(SessionSlot {
                    meta: Mutex::new(snapshot.meta),
                    messages: Mutex::new(messages),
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
        let permit = self.acquire_internal(&slot).await?;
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
        drop(permit);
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
    fn ensure_active(&self) -> CoreResult<()> {
        if lock_or_recover(&self.permit).is_none() {
            return Err(external(format!(
                "session lease already released: {}",
                self.session_id.0
            )));
        }
        Ok(())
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
        self.ensure_active()?;
        lock_or_recover(&self.slot.messages)
            .entry(agent_id.clone())
            .or_default()
            .push(message);
        Ok(())
    }

    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        self.ensure_active()?;
        Ok(lock_or_recover(&self.slot.messages)
            .get(agent_id)
            .cloned()
            .unwrap_or_default())
    }

    async fn fork_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()> {
        self.ensure_active()?;
        let mut messages = lock_or_recover(&self.slot.messages);
        let snapshot = messages.get(source_agent).cloned().unwrap_or_default();
        messages.insert(target_agent.clone(), snapshot);
        Ok(())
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
        lease.release().await.expect("release lease");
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
}
