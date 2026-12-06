//! Session storage/control and subagent spawning service contracts.
//!
//! Spec: PROTO-API-06, PROTO-DEC-03

use crate::{
    AgentId, ContextMode, DialogMessage, SessionId, SessionMeta, ThinkingLevel, TokenUsage,
};
use crate::{TurnCompletionStatus, TurnId, WorkspacePolicy};
use rcode_core::{CoreError, CoreResult, Scope};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Message persistence backend registered as a root `Service`.
///
/// Session errors use the existing `CoreError::External` variant populated with the store
/// implementation's extension identity (`PROTO-API-06`). All message access happens through the
/// session-bound [`SessionLease`], never directly through this store.
///
/// Spec: PROTO-API-06
#[async_trait::async_trait]
pub trait SessionStore: Send + Sync {
    /// Creates a session. The implementation takes the per-session lease internally, waiting
    /// cancellation-safely; a duplicate `SessionId` MUST fail without overwriting existing
    /// metadata or history (`PROTO-API-06`).
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()>;
    /// Passive list of committed session metadata in the backend's namespace, sorted ascending by
    /// `SessionId`. It reflects storage, not liveness, acquires no session lease, and for a shared
    /// backend includes sessions created by any cooperating process. It is a non-atomic snapshot:
    /// an entry whose session is deleted by a cooperating process before its metadata is read is
    /// skipped rather than failing the listing, an absent namespace root yields an empty list, and
    /// any other failure is returned as the listing error (`PROTO-API-06`).
    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>>;
    /// Standalone read of one session's committed metadata: acquires that session's lease
    /// internally, waiting cancellation-safely like any other acquirer, and releases it before
    /// returning. Callers that already hold the session's [`SessionLease`] MUST use lease-bound
    /// operations instead; this method never re-enters an existing lease. A missing session
    /// returns the store's `CoreError::External` identity error.
    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta>;
    /// Updates a stored session's `metadata` map under its internally acquired exclusive lease.
    /// The default returns `CoreError::External` for stores that do not support updates.
    ///
    /// Spec: PROTO-API-06
    async fn update_session_metadata(
        &self,
        _session_id: &SessionId,
        _metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        Err(CoreError::External {
            extension: "rcode-protocol".to_string(),
            message: "update_session_metadata is not supported by this session store".to_string(),
        })
    }
    /// Deletes a stored session and its history. The implementation takes the per-session lease
    /// internally, waiting cancellation-safely; a nonexistent session succeeds as a no-op.
    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<()>;
    /// Acquires the exclusive per-session lease over the backend's namespace and returns a handle
    /// bound to it. For a shared backend this waits while another holder (including another
    /// process) owns the lease; dropping the acquisition future is cancellation-safe, and dropping
    /// the last handle releases the lease without awaiting I/O (residual writer state is
    /// discarded, never flushed in `Drop`).
    async fn lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>>;
}

/// Exclusive, session-scoped lease over the backend's namespace (shared across cooperating
/// processes for a shared backend). All message access for the session happens through this
/// handle; the lease is held for exactly one turn (or one standalone operation) and never across
/// an idle gap.
///
/// Spec: PROTO-API-06
#[async_trait::async_trait]
pub trait SessionLease: Send + Sync {
    /// The single session bound to this lease.
    fn session_id(&self) -> &SessionId;
    async fn append_message(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<()>;
    /// A missing agent within the leased session yields an empty history.
    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>>;
    /// Copies a point-in-time message snapshot from `source_agent` to `target_agent`
    /// (`ContextMode::ForkedSnapshot`); a missing `source_agent` yields an empty target snapshot.
    async fn fork_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()>;
    /// Explicitly ends the lease: flushes and releases the exclusive lease, discards any cached
    /// writer state for the session, and returns cleanup errors. Idempotent; a second call returns
    /// `Ok(())`. Dropping the last handle releases the lease synchronously without an asynchronous
    /// flush and cannot surface errors; it discards residual writer state, so `Drop` MUST NOT be
    /// used as a durability or error-reporting substitute for `release`.
    async fn release(&self) -> CoreResult<()>;
}

/// Live session lifecycle control registered as a root `Service`.
///
/// Spec: PROTO-API-06
#[async_trait::async_trait]
pub trait SessionController: Send + Sync {
    /// Creates a new live session. When the implementation mints the `SessionId`, it uses the
    /// UUIDv4 `session-<uuid>` form (`PROTO-API-01`).
    async fn create_session(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta>;
    /// Companion to `create_session`: creates the same live session with identical parameters and
    /// semantics, and returns the ID of the `session.created` publication that this call performed
    /// for the returned session, when the implementation can attest it. `Some(id)` MUST be exactly
    /// the `Ok` value returned by the `EventBus::publish` invocation that published that event on
    /// the controller's `EventBus`; it MUST NOT be a predicted, derived, reordered, or fabricated
    /// value, and this method publishes at most one `session.created` for the new session. An
    /// `Err` result carries no receipt: a failed create or failed publication is reported as the
    /// error `create_session` would report, never as `Ok` with a guessed or partial value. `None`
    /// means no attested publication ID: the default implementation delegates to
    /// `create_session` and always returns `None`, and `None` does not assert that no event was
    /// published. A caller MUST NOT substitute an observed envelope ID, a counter guess, or any
    /// other value for `None`, and MUST attribute the creator event by this receipt rather than by
    /// matching `SessionId` alone. Event IDs are bus-local, so a receipt is comparable only with
    /// `EventEnvelope::id` values observed from the same `EventBus` instance and MUST NOT be
    /// compared across distinct buses, processes, or restarts.
    async fn create_session_with_receipt(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<(SessionMeta, Option<u64>)> {
        let meta = self.create_session(title, tags, metadata).await?;
        Ok((meta, None))
    }
    /// Sessions live in this process only, sorted ascending by `SessionId`; sessions visible only
    /// through a shared `SessionStore` are absent until `attach_session`.
    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>>;
    /// Admits an already-stored session into this process's live set. Its committed-metadata read
    /// is the lease-bound standalone `SessionStore::load_session` (waiting cancellation-safely like
    /// any other acquirer); registration is atomic so concurrent attaches still yield one handle.
    /// It does not call `create_session`, overwrite stored metadata/history, or publish
    /// `session.created`, and it does not hold a session lease across handle construction.
    /// Idempotent for an already-live session; a missing stored session propagates the store's
    /// identity error.
    async fn attach_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta>;
    async fn close_session(&self, session_id: &SessionId, reason: String) -> CoreResult<()>;
    /// Replaces metadata on a live session and publishes `topics::SESSION_METADATA_UPDATED`.
    /// Implementations validate reserved model keys before persisting; the default is unsupported.
    ///
    /// Spec: PROTO-API-06
    async fn update_session_metadata(
        &self,
        _session_id: &SessionId,
        _metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        Err(CoreError::External {
            extension: "rcode-protocol".to_string(),
            message: "update_session_metadata is not supported by this session controller".to_string(),
        })
    }
    /// Cancels only the active turn (or specific `turn_id`) within `session_id`, leaving the session alive.
    async fn cancel_turn(
        &self,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> CoreResult<bool>;
    /// Loads historical dialog messages for the specified session's main agent.
    /// Default returns an empty vector (`PROTO-API-06`).
    async fn load_session_messages(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<Vec<DialogMessage>> {
        Ok(Vec::new())
    }
}

/// Requested configuration of one subagent run.
///
/// `extra` is an open extension slot so user extensions can pass custom spawn metadata without
/// editing `rcode-protocol`.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentSpec {
    pub name: Option<String>,
    pub task: String,
    pub context_mode: ContextMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    pub system_prompt_override: Option<String>,
    pub provider_override: Option<String>,
    pub model_override: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<ThinkingLevel>,
    /// Optional narrowed allowlist; MUST be a subset of parent's effective tools.
    pub allowed_tools: Option<Vec<String>>,
    pub max_iterations: Option<u32>,
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

/// Information about one available subagent role.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentRoleInfo {
    pub name: String,
    pub description: String,
}

/// Terminal outcome of one subagent run.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentResult {
    pub child_agent_id: AgentId,
    pub status: TurnCompletionStatus,
    pub output: String,
    pub total_usage: TokenUsage,
}

/// Hierarchical subagent spawner registered as a root `Service`.
///
/// Spec: PROTO-API-06
#[async_trait::async_trait]
pub trait SubagentSpawner: Send + Sync {
    /// Forks and runs a single subagent under `parent_scope`, awaiting its result.
    ///
    /// `captured_policy` is the caller's captured parent `WorkspacePolicy` snapshot, when one was
    /// supplied. `Some` is the input to the normal monotonic child narrowing
    /// (`WorkspacePolicy::narrow`, `PROTO-INV-02`), which can only narrow. `None` means no explicit
    /// snapshot was supplied; it preserves the existing fallback: when `parent_scope` carries an
    /// inherited `keys::WORKSPACE_POLICY`, the child policy is derived from that inherited value by
    /// the same monotonic narrowing, and when `parent_scope` carries none, the child simply has no
    /// workspace policy. `None` never causes a policy to be invented, and it never widens.
    /// `parent_scope` remains the source for cancellation, agent context, turn state, services, the
    /// session lease, and the live effective policy used by the fallback.
    ///
    /// Spec: PROTO-API-06
    async fn run_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult>;
    /// Forks and runs multiple subagents concurrently under `parent_scope` (subject to concurrency
    /// quotas), returning results in input order. `captured_policy` carries the same `Some`/`None`
    /// semantics as [`SubagentSpawner::run_subagent`]: `Some` feeds monotonic child narrowing for
    /// every spawned child, while `None` keeps the existing `parent_scope` inheritance fallback
    /// (derive from the inherited policy when present, no child policy when absent) without
    /// inventing a policy.
    ///
    /// Spec: PROTO-API-06
    async fn run_subagents_parallel(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        specs: Vec<SubagentSpec>,
    ) -> CoreResult<Vec<SubagentResult>>;
    /// Returns the currently available subagent roles and their descriptions.
    ///
    /// Spec: PROTO-API-06
    fn available_roles(&self) -> Vec<SubagentRoleInfo> {
        Vec::new()
    }
}
