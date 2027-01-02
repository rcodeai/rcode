//! Canonical typed scoped-state keys (`CTR-API-03`).
//!
//! Spec: PROTO-API-02

use crate::{
    AgentContextState, AgentMailbox, ApprovalWaitTracker, ArtifactStore, BgTaskId, ChildDisplaySink,
    DeferredToolSet, ModelSpec, NativeToolSelections, PrivateResultAccess, ProjectedNativeToolSet,
    SessionDataCapability, SessionMeta, ToolApprovalBatchMonitor, ToolCacheEpoch,
    ToolHandoffReceipt, ToolImageOutput, ToolOverlay, TurnState, WorkspacePolicy,
};
use rcode_core::StateKey;
use std::sync::Arc;

/// Session identity, title, creation time, tags, and metadata (session scope).
pub const SESSION_META: StateKey<SessionMeta> = StateKey::new("session.meta");

/// Agent identity, ancestry, depth, context mode, and narrowed tool allowlist (agent-context scope).
pub const AGENT_CONTEXT: StateKey<AgentContextState> = StateKey::new("agent.context");

/// Active-turn/participant scope binding carrying a revocable data-only session capability
/// (`PROTO-API-15`); the full `SessionLease` remains private to runtime.
///
/// Sole trusted writer: `rcode-agent-runtime`.
pub const SESSION_DATA: StateKey<Arc<dyn SessionDataCapability>> =
    StateKey::new("session.data");

/// Turn identity, iteration counter, active provider/model, and start timestamp (turn scope).
pub const TURN_STATE: StateKey<TurnState> = StateKey::new("turn.state");

/// First ordered model candidate after role, session and explicit selection or recovery but
/// before request hooks, dispatch, retries and fallback (turn scope).
///
/// Spec: PROTO-API-02, PROTO-API-04
pub const TOOL_PRIMARY_MODEL: StateKey<ModelSpec> = StateKey::new("tool.primary_model");

/// Composable per-scope tool delta carrying additions and hides (inherited; concurrent
/// `Scope::update_local` mutations).
///
/// Spec: PROTO-API-02, PROTO-API-04, PROTO-INV-07
pub const TOOL_OVERLAY: StateKey<ToolOverlay> = StateKey::new("tool.overlay");

/// Immutable cache-epoch pre-hook wire tool baseline retained per agent and resolved target
/// (inherited; sole writer `rcode-agent-runtime`).
///
/// Spec: PROTO-API-02, PROTO-API-04, PROTO-INV-07
pub const TOOL_CACHE_EPOCH: StateKey<ToolCacheEpoch> = StateKey::new("tool.cache_epoch");

/// Canonical root deferred declaration set installed missing-only by MCP (`PROTO-API-04`).
pub const TOOL_DEFERRED: StateKey<DeferredToolSet> = StateKey::new("tool.deferred");

/// Live-session native tool selection handle installed by agent runtime (`PROTO-API-04`).
pub const NATIVE_TOOL_SELECTIONS: StateKey<NativeToolSelections> =
    StateKey::new("tool.native_selections");

/// Accepted candidate's exact projected native tool set `P` (`PROTO-API-04`).
pub const TOOL_PROJECTED_NATIVE: StateKey<ProjectedNativeToolSet> =
    StateKey::new("tool.projected_native");

/// Lease-owned once-only tool handoff settlement receipt (`PROTO-API-04`).
pub const TOOL_HANDOFF_RECEIPT: StateKey<ToolHandoffReceipt> =
    StateKey::new("tool.handoff_receipt");

/// Invocation-local public channel for tools to attach normalized images (`PROTO-API-04`).
pub const TOOL_IMAGE_OUTPUT: StateKey<ToolImageOutput> =
    StateKey::new("tool.image_output");

/// Per-invocation approval-wait clock, retained across background transfer (`PROTO-API-04`).
pub const TOOL_APPROVAL_WAIT: StateKey<ApprovalWaitTracker> =
    StateKey::new("tool.approval_wait");

/// Per-batch active-foreground approval monitor (`PROTO-API-04`).
pub const TOOL_APPROVAL_MONITOR: StateKey<ToolApprovalBatchMonitor> =
    StateKey::new("tool.approval_monitor");
/// Synchronous display-only capture for a child execution (child turn scope).
pub const CHILD_DISPLAY_SINK: StateKey<Arc<dyn ChildDisplaySink>> =
    StateKey::new("child.display_sink");

/// Effective workspace sandbox policy inherited by child scopes, which may only narrow it.
pub const WORKSPACE_POLICY: StateKey<WorkspacePolicy> = StateKey::new("workspace.policy");

/// Explicit collaborative artifact store for `ContextMode::SharedWorkspace` subagents.
pub const SHARED_ARTIFACTS: StateKey<Arc<ArtifactStore>> = StateKey::new("shared.artifacts");

/// Bounded per-agent inbox fed by `agent.mailbox.message` events.
pub const AGENT_MAILBOX: StateKey<Arc<AgentMailbox>> = StateKey::new("agent.mailbox");

/// Current background task control identity bound into a supervised invocation scope so
/// management tools can reject self-waits and snapshot callers' other tasks (`PROTO-API-06`).
pub const BGTASK_CURRENT_TASK: StateKey<BgTaskId> = StateKey::new("bgtask.current_task");

/// Scoped private tool result capture/recall capability issued by agent runtime on a bound agent
/// or supervised execution (`PROTO-API-16`); never exposes a session lease.
pub const PRIVATE_RESULTS: StateKey<Arc<dyn PrivateResultAccess>> =
    StateKey::new("tool.private_results");
