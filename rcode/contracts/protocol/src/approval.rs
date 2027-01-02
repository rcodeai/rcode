//! Ephemeral in-memory approval rendezvous for shell and file operations (`PROTO-API-04`).
//!
//! A frontend explicitly opts in as an approval owner for one live session (daemon) or for every
//! session including child agents (CLI) before execution starts. Requests are routed to at most
//! one eligible live owner, carry a fresh single-use identity and vanish when cancelled, responded
//! to, or lost with the owner. Missing approval capability, loss of the owner and other automatic
//! refusals never count as approval; only an explicit responder decision grants or denies an
//! operation, and every automatic refusal preserves its concrete cause.
//!
//! Spec: PROTO-API-04, CTR-API-02

use crate::{
    AgentId, ApprovalPendingGuard, ApprovalWaitTracker, FileOperation, SessionId, ShellOperationKind,
    TurnId,
};
use rcode_core::{CoreError, CoreResult, Scope};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::{Context, Poll, Waker};

/// Operation covered by one approval request, tagged by `type` (`shell` or `file`).
///
/// Shell operations carry the expanded target, args and cwd plus the original unexpanded shell
/// source and executing dialect as display context only; they never broaden what the operation
/// grants. File operations carry the action and resolved paths, with optional move destinations
/// omitted when absent.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ApprovalOperation {
    Shell {
        kind: ShellOperationKind,
        target: String,
        args: Vec<String>,
        cwd: PathBuf,
        /// Complete original shell source submitted for execution, before expansion.
        command: String,
        /// Executing shell dialect, such as `bash` for the managed interpreter.
        shell_type: String,
    },
    File {
        action: FileOperation,
        workspace_root: PathBuf,
        path: PathBuf,
        resolved_path: PathBuf,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        destination: Option<PathBuf>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resolved_destination: Option<PathBuf>,
    },
    VirtualFile {
        action: FileOperation,
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        destination: Option<String>,
    },
    /// Safe metadata only for one MCP tool call (`PROTO-API-04`).
    McpTool {
        server_id: String,
        tool_name: String,
        reference: String,
        binding_version: u64,
    },
}

impl ApprovalOperation {
    /// Whether this operation can be represented losslessly by the JSON approval wire.
    ///
    /// Native file paths may contain non-UTF-8 Unix bytes that the JSON wire cannot deliver; such
    /// requests fail closed as [`ApprovalUnavailable::DeliveryFailed`] before entering the queue.
    ///
    /// Spec: PROTO-API-04
    fn is_deliverable(&self) -> bool {
        match self {
            Self::Shell { .. } => true,
            Self::VirtualFile { .. } => true,
            Self::McpTool { server_id, tool_name, reference, .. } => {
                !server_id.is_empty() && !tool_name.is_empty() && !reference.is_empty()
            }
            Self::File {
                workspace_root,
                path,
                resolved_path,
                destination,
                resolved_destination,
                ..
            } => [
                Some(workspace_root),
                Some(path),
                Some(resolved_path),
                destination.as_ref(),
                resolved_destination.as_ref(),
            ]
            .into_iter()
            .flatten()
            .all(|candidate| candidate.to_str().is_some()),
        }
    }
}

/// Shared text rendering format for display-only tool segments and approval preview content.
///
/// Spec: PROTO-API-04, PROTO-API-13
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TextFormat {
    Plain,
    Markdown,
}

/// Optional reviewer-only formatted content attached to a `Read` approval preview.
///
/// Display-only; never carries a version token, authority or committed-result claim.
///
/// Spec: PROTO-API-04
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalPreviewContent {
    pub format: TextFormat,
    pub text: String,
}

impl std::fmt::Debug for ApprovalPreviewContent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApprovalPreviewContent")
            .field("format", &self.format)
            .finish_non_exhaustive()
    }
}

/// Process-local preview result returned by `VirtualFileProvider::read_approval_preview`.
///
/// Never serialized into the broker request or wire preview: `version` stays private to
/// tool runtime solely for post-approval stale comparison and is never a read grant.
///
/// Spec: PROTO-API-04
#[derive(Clone, PartialEq, Eq)]
pub struct VirtualReadApprovalPreview {
    pub content: ApprovalPreviewContent,
    pub version: Option<crate::VirtualFileVersion>,
}

impl std::fmt::Debug for VirtualReadApprovalPreview {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VirtualReadApprovalPreview").finish_non_exhaustive()
    }
}

/// Display-only file preview attached to one live approval request (`PROTO-API-04`).
///
/// The preview shows proposed or observed file content to authorized reviewers without replacing
/// the operation's paths, changing its authority, or denoting a committed result. Preview data is
/// excluded from logs and events and redacted from `Debug` output.
///
/// Spec: PROTO-API-04
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FileApprovalPreview {
    /// Read preview with optional positive inclusive selection bounds; all absent means the
    /// default selection governed by `default_read_chars` (`0` disables only the default cap).
    Read {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start_line: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        end_line: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start_char: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        end_char: Option<u64>,
        #[serde(default = "default_preview_read_chars")]
        default_read_chars: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content: Option<ApprovalPreviewContent>,
    },
    /// Full internal read for an edit preimage.
    EditPreimage,
    /// Complete submitted UTF-8 content for a write.
    Write {
        content: String,
    },
    /// Selected edit mode and complete effective change instructions.
    Edit {
        mode: String,
        changes: String,
    },
}

fn default_preview_read_chars() -> usize {
    8000
}

impl std::fmt::Debug for FileApprovalPreview {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read { .. } => f.debug_struct("Read").finish_non_exhaustive(),
            Self::EditPreimage => f.write_str("EditPreimage"),
            Self::Write { .. } => f.debug_struct("Write").finish_non_exhaustive(),
            Self::Edit { .. } => f.debug_struct("Edit").finish_non_exhaustive(),
        }
    }
}

/// One pending interactive approval request shown to its owning frontend.
///
/// The broker mints a fresh single-use `request_id` when a request is enqueued. The remaining
/// fields identify the caller, the operation the responder grants or denies, and the short intent
/// phrase of the call. `description` never substitutes for the source or expanded operation.
/// `preview` carries optional display-only file content and is omitted when absent.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalRequest {
    /// Fresh single-use request identity minted by the broker.
    pub request_id: String,
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub call_id: String,
    /// Short intent phrase of the operation, used for display context only.
    pub description: String,
    /// The exact operation the responder grants or denies.
    pub operation: ApprovalOperation,
    /// Optional display-only file preview; absent on ordinary requests and legacy senders.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<FileApprovalPreview>,
}

/// Concrete cause of an automatic approval refusal (`PROTO-API-04`).
///
/// These causes describe lifecycle cleanup, missing capability or channel loss; none of them is
/// an explicit responder decision. The first terminal transition fixes the cause for a request.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalUnavailable {
    /// No eligible live responder owned the session when the request was admitted.
    NoResponder,
    /// The owning responder handle was dropped (connection or owner disconnected).
    Disconnected,
    /// The responder explicitly unsubscribed from approval ownership.
    Unsubscribed,
    /// The awaiting session was closed.
    SessionClosed,
    /// The broker shut down.
    Shutdown,
    /// Delivery of the request to the responder failed.
    DeliveryFailed,
}

/// Outcome of one interactive approval request (`PROTO-API-04`).
///
/// `Allow` permits exactly the requested operation. `Deny` denotes an explicit responder
/// rejection only and may carry nonblank `what_to_do_instead` advice for the parent tool to relay
/// as user feedback. Automatic refusal returns `Unavailable` with the actual cause and is never
/// attributed to user intent.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApprovalDecision {
    Allow,
    Deny(Option<String>),
    Unavailable(ApprovalUnavailable),
}

/// Thread-safe in-memory rendezvous for interactive shell and file approvals.
///
/// Registered as a root `Services` value (`CTR-API-02`). It performs no I/O, stores no history,
/// never serializes approval traffic into model or transcript content, and resolves every
/// automatic refusal with its concrete [`ApprovalUnavailable`] cause.
///
/// Spec: PROTO-API-04, CTR-API-02
#[derive(Default)]
pub struct ApprovalBroker {
    inner: Arc<BrokerInner>,
}

impl ApprovalBroker {
    /// Creates an empty broker with no registered owners.
    ///
    /// Spec: PROTO-API-04
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers the exclusive owner for one session (daemon opt-in).
    ///
    /// The returned handle owns every request routed to `session_id` (including child agents that
    /// share that session). A second live subscription for the same session is rejected without
    /// disturbing the existing owner.
    ///
    /// Spec: PROTO-API-04
    pub fn subscribe_session(&self, session_id: SessionId) -> CoreResult<ApprovalOwner> {
        let mut state = self.inner.lock();
        if state.closed {
            return Err(approval_error("approval broker is closed"));
        }
        if state.session_owners.contains_key(&session_id) {
            return Err(approval_error(
                "approval session already has an owner",
            ));
        }
        let owner_id = state.allocate_owner()?;
        state.owners.insert(
            owner_id,
            OwnerEntry {
                active: true,
                revision: 0,
                waiters: Vec::new(),
            },
        );
        state.session_owners.insert(session_id, owner_id);
        Ok(ApprovalOwner {
            inner: Arc::clone(&self.inner),
            owner_id,
        })
    }

    /// Registers the exclusive general owner for every session (CLI opt-in).
    ///
    /// The general owner receives requests for all sessions and agents, including child agents,
    /// except sessions that currently have a dedicated session owner, which takes precedence. A
    /// second live general subscription is rejected without disturbing the existing owner.
    ///
    /// Spec: PROTO-API-04
    pub fn subscribe_general(&self) -> CoreResult<ApprovalOwner> {
        let mut state = self.inner.lock();
        if state.closed {
            return Err(approval_error("approval broker is closed"));
        }
        if state.general_owner.is_some() {
            return Err(approval_error(
                "approval general owner already registered",
            ));
        }
        let owner_id = state.allocate_owner()?;
        state.owners.insert(
            owner_id,
            OwnerEntry {
                active: true,
                revision: 0,
                waiters: Vec::new(),
            },
        );
        state.general_owner = Some(owner_id);
        Ok(ApprovalOwner {
            inner: Arc::clone(&self.inner),
            owner_id,
        })
    }

    /// Enqueues one pending approval request and returns a future for its single decision.
    ///
    /// The pending request appears immediately in the eligible owner's snapshot with its
    /// `description` and exact tagged `operation`; the returned future resolves to
    /// [`ApprovalDecision::Allow`] only for an explicit allow response and to
    /// [`ApprovalDecision::Deny`] with any supplied nonblank advice only for an explicit denial.
    /// Every automatic refusal returns [`ApprovalDecision::Unavailable`] with its concrete cause:
    /// `NoResponder` when no eligible owner exists at admission, or the first terminal
    /// ownership/broker transition (`Disconnected`, `Unsubscribed`, `SessionClosed`, `Shutdown`
    /// or `DeliveryFailed`). Dropping the future before a decision retires the pending request so
    /// a later response is rejected as stale. The future never borrows the broker. File operations
    /// with non-UTF-8 native paths resolve immediately to `Unavailable(DeliveryFailed)` without
    /// mutating owner state or queuing anything.
    ///
    /// Spec: PROTO-API-04
    pub fn request(
        &self,
        session_id: SessionId,
        agent_id: AgentId,
        turn_id: TurnId,
        call_id: String,
        description: &str,
        operation: ApprovalOperation,
    ) -> impl Future<Output = ApprovalDecision> + Send + 'static {
        self.into_request_wait(self.enqueue(
            session_id,
            agent_id,
            turn_id,
            call_id,
            description,
            operation,
            None,
            None,
            None,
        ))
    }

    /// Enqueues one pending approval request tracked against the invocation's approval clock.
    ///
    /// Takes the invocation `scope` before the same arguments as [`ApprovalBroker::request`].
    /// The request is associated with `ApprovalWaitTracker` inherited from `scope` (never by its
    /// public approval ID) only once successfully enqueued; immediate unavailability leaves the
    /// tracker untouched. Tracking ends immediately on decision, cancellation, unavailability or
    /// drop of the returned future.
    ///
    /// Spec: PROTO-API-04
    pub fn request_scoped(
        &self,
        scope: &Scope,
        session_id: SessionId,
        agent_id: AgentId,
        turn_id: TurnId,
        call_id: String,
        description: &str,
        operation: ApprovalOperation,
    ) -> impl Future<Output = ApprovalDecision> + Send + 'static {
        if scope.cancellation().is_cancelled() {
            return RequestWait::Retired;
        }
        let cancellation = Some(scope_cancellation_future(scope));
        match self.enqueue(
            session_id,
            agent_id,
            turn_id,
            call_id,
            description,
            operation,
            None,
            ApprovalWaitTracker::from_scope(scope),
            cancellation,
        ) {
            Ok(pending) => RequestWait::Pending(pending),
            Err(cause) => {
                RequestWait::Immediate(ApprovalDecision::Unavailable(cause))
            }
        }
    }

    /// Enqueues one pending approval request carrying a display-only file preview.
    ///
    /// Accepts the same arguments as [`ApprovalBroker::request`] plus the proposed file preview.
    /// The preview is delivered to the eligible owner inside the live request only; it never
    /// changes the operation's paths or authority and is excluded from `Debug` output.
    ///
    /// Spec: PROTO-API-04
    pub fn request_with_preview(
        &self,
        session_id: SessionId,
        agent_id: AgentId,
        turn_id: TurnId,
        call_id: String,
        description: &str,
        operation: ApprovalOperation,
        preview: FileApprovalPreview,
    ) -> impl Future<Output = ApprovalDecision> + Send + 'static {
        self.into_request_wait(self.enqueue(
            session_id,
            agent_id,
            turn_id,
            call_id,
            description,
            operation,
            Some(preview),
            None,
            None,
        ))
    }

    /// Enqueues one pending approval request with a file preview, tracked on the invocation clock.
    ///
    /// Takes the invocation `scope` before the same arguments as
    /// [`ApprovalBroker::request_with_preview`]. Tracking and preview delivery are otherwise
    /// identical to the scoped and unscoped forms respectively.
    ///
    /// Spec: PROTO-API-04
    pub fn request_with_preview_scoped(
        &self,
        scope: &Scope,
        session_id: SessionId,
        agent_id: AgentId,
        turn_id: TurnId,
        call_id: String,
        description: &str,
        operation: ApprovalOperation,
        preview: FileApprovalPreview,
    ) -> impl Future<Output = ApprovalDecision> + Send + 'static {
        if scope.cancellation().is_cancelled() {
            return RequestWait::Retired;
        }
        let cancellation = Some(scope_cancellation_future(scope));
        match self.enqueue(
            session_id,
            agent_id,
            turn_id,
            call_id,
            description,
            operation,
            Some(preview),
            ApprovalWaitTracker::from_scope(scope),
            cancellation,
        ) {
            Ok(pending) => RequestWait::Pending(pending),
            Err(cause) => {
                RequestWait::Immediate(ApprovalDecision::Unavailable(cause))
            }
        }
    }

    fn into_request_wait(
        &self,
        result: Result<PendingRequestFuture, ApprovalUnavailable>,
    ) -> RequestWait {
        match result {
            Ok(pending) => RequestWait::Pending(pending),
            Err(cause) => RequestWait::Immediate(ApprovalDecision::Unavailable(cause)),
        }
    }

    /// Closes approval ownership for one session without affecting other sessions.
    ///
    /// Closes any dedicated session owner immediately (resolving its pending requests as
    /// [`ApprovalUnavailable::SessionClosed`] and waking its change waiters with `None`) and
    /// resolves pending requests for `session_id` routed to the general owner with the same cause
    /// while leaving that general owner active for other sessions. Idempotent.
    ///
    /// Spec: PROTO-API-04
    pub fn close_session(&self, session_id: &SessionId) {
        let (removed, waiter_wakers) = {
            let mut state = self.inner.lock();
            if state.closed {
                return;
            }
            let mut waiter_wakers = Vec::new();
            let closed_owner = state.session_owners.remove(session_id);
            if let Some(owner_id) = closed_owner {
                if let Some(owner) = state.owners.get_mut(&owner_id) {
                    if owner.active {
                        owner.active = false;
                        owner.revision = owner.revision.saturating_add(1);
                        waiter_wakers.extend(std::mem::take(&mut owner.waiters));
                    }
                }
            }
            let request_ids: Vec<String> = state
                .pending
                .iter()
                .filter(|(_, entry)| {
                    closed_owner == Some(entry.owner_id)
                        || &entry.request.session_id == session_id
                })
                .map(|(request_id, _)| request_id.clone())
                .collect();
            let mut removed = Vec::with_capacity(request_ids.len());
            let mut affected_owners = Vec::new();
            for request_id in request_ids {
                if let Some(entry) = state.pending.remove(&request_id) {
                    affected_owners.push(entry.owner_id);
                    removed.push(entry);
                }
            }
            affected_owners.sort_unstable();
            affected_owners.dedup();
            for owner_id in affected_owners {
                let active = state
                    .owners
                    .get(&owner_id)
                    .is_some_and(|owner| owner.active);
                if active {
                    waiter_wakers.extend(state.bump_owner(owner_id));
                }
            }
            (removed, waiter_wakers)
        };
        for entry in removed {
            let PendingEntry { decision, guard, .. } = entry;
            drop(guard);
            decision.resolve(ApprovalDecision::Unavailable(
                ApprovalUnavailable::SessionClosed,
            ));
        }
        wake_all(waiter_wakers);
    }

    fn enqueue(
        &self,
        session_id: SessionId,
        agent_id: AgentId,
        turn_id: TurnId,
        call_id: String,
        description: &str,
        operation: ApprovalOperation,
        preview: Option<FileApprovalPreview>,
        tracker: Option<ApprovalWaitTracker>,
        cancellation: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    ) -> Result<PendingRequestFuture, ApprovalUnavailable> {
        if !operation.is_deliverable() {
            return Err(ApprovalUnavailable::DeliveryFailed);
        }
        let inner = Arc::clone(&self.inner);
        let mut state = inner.lock();
        if state.closed {
            return Err(ApprovalUnavailable::Shutdown);
        }
        let owner_id = state
            .route_owner(&session_id)
            .ok_or(ApprovalUnavailable::NoResponder)?;
        let sequence = state.next_request;
        state.next_request = sequence
            .checked_add(1)
            .ok_or(ApprovalUnavailable::DeliveryFailed)?;
        let request_id = format!("approval-{sequence:016x}");
        let request = ApprovalRequest {
            request_id: request_id.clone(),
            session_id,
            agent_id,
            turn_id,
            call_id,
            description: description.to_owned(),
            operation,
            preview,
        };
        let decision = Arc::new(RequestDecision::default());
        let (guard, notes) = match tracker {
            Some(tracker) => {
                let (guard, notes) = tracker.begin_pending_deferred();
                (Some(guard), Some(notes))
            }
            None => (None, None),
        };
        state.pending.insert(
            request_id.clone(),
            PendingEntry {
                request,
                owner_id,
                sequence,
                decision: Arc::clone(&decision),
                preview_json: Arc::new(OnceLock::new()),
                guard,
            },
        );
        let waiters = state.bump_owner(owner_id);
        drop(state);
        wake_all(waiters);
        if let Some(notes) = notes {
            notes.notify();
        }
        Ok(PendingRequestFuture {
            inner,
            request_id,
            decision,
            finished: false,
            retired: false,
            cancellation,
        })
    }
}

impl Drop for ApprovalBroker {
    fn drop(&mut self) {
        self.inner.shutdown();
    }
}

/// Opaque ownership handle returned by [`ApprovalBroker`] opt-in.
///
/// Dropping the handle disconnects ownership and resolves its pending requests as
/// [`ApprovalUnavailable::Disconnected`] (`PROTO-API-04`); an explicit
/// [`ApprovalOwner::unsubscribe`] resolves them as
/// [`ApprovalUnavailable::Unsubscribed`]. The handle is not cloneable so ownership has
/// exactly one lifetime owner.
///
/// Spec: PROTO-API-04
pub struct ApprovalOwner {
    inner: Arc<BrokerInner>,
    owner_id: u64,
}

impl ApprovalOwner {
    /// Returns this owner's outstanding requests in arrival order.
    ///
    /// Requests owned by other frontends are never visible here. The snapshot excludes requests
    /// already answered, denied, cancelled, failed delivery, or retired by shutdown.
    ///
    /// Spec: PROTO-API-04
    pub fn snapshot(&self) -> Vec<ApprovalRequest> {
        let state = self.inner.lock();
        if state.closed {
            return Vec::new();
        }
        let active = state
            .owners
            .get(&self.owner_id)
            .is_some_and(|owner| owner.active);
        if !active {
            return Vec::new();
        }
        let mut pending: Vec<&PendingEntry> = state
            .pending
            .values()
            .filter(|entry| entry.owner_id == self.owner_id)
            .collect();
        pending.sort_by_key(|entry| entry.sequence);
        pending
            .into_iter()
            .map(|entry| entry.request.clone())
            .collect()
    }

    /// Reports whether this owner currently has the pending request `request_id`.
    ///
    /// Foreign, retired, inactive-owner and closed-broker requests report `false`.
    ///
    /// Spec: PROTO-API-04
    pub fn contains_request(&self, request_id: &str) -> bool {
        let state = self.inner.lock();
        if state.closed {
            return false;
        }
        let active = state
            .owners
            .get(&self.owner_id)
            .is_some_and(|owner| owner.active);
        if !active {
            return false;
        }
        state
            .pending
            .get(request_id)
            .is_some_and(|entry| entry.owner_id == self.owner_id)
    }

    /// Returns the exact serialized preview JSON for one pending owner-scoped request.
    ///
    /// The preview JSON is serialized lazily at most once per pending request and cached as
    /// immutable shared bytes; serialization never runs while holding the broker lock. Requests
    /// owned by another frontend, retired requests, requests without a preview, and inactive or
    /// closed owners yield `None`.
    ///
    /// Spec: PROTO-API-04
    pub fn preview_json(&self, request_id: &str) -> Option<Arc<str>> {
        let state = self.inner.lock();
        if state.closed {
            return None;
        }
        let active = state
            .owners
            .get(&self.owner_id)
            .is_some_and(|owner| owner.active);
        if !active {
            return None;
        }
        let entry = state.pending.get(request_id)?;
        if entry.owner_id != self.owner_id {
            return None;
        }
        if let Some(cached) = entry.preview_json.get() {
            return cached.as_ref().cloned();
        }
        let preview = entry.request.preview.clone()?;
        let cache = Arc::clone(&entry.preview_json);
        drop(state);
        let cached =
            cache.get_or_init(|| serde_json::to_string(&preview).ok().map(Arc::<str>::from));
        cached.as_ref().cloned()
    }

    /// Returns the monotonic revision of this owner's outstanding-request set.
    ///
    /// The revision increments whenever a request is enqueued for this owner, answered, failed
    /// delivery, or cancelled, and is paired with [`ApprovalOwner::wait_for_change`].
    ///
    /// Spec: PROTO-API-04
    pub fn revision(&self) -> u64 {
        let state = self.inner.lock();
        state
            .owners
            .get(&self.owner_id)
            .map_or(0, |owner| owner.revision)
    }

    /// Grants or denies exactly one pending request owned by this handle.
    ///
    /// This is the only explicit responder decision: `allow == true` resolves to
    /// [`ApprovalDecision::Allow`], and `allow == false` resolves to
    /// [`ApprovalDecision::Deny`] carrying any supplied nonblank advice verbatim. Responses
    /// are single-use and bound to responder ownership: unknown, stale, duplicate, and foreign
    /// requests return a fixed value-free `CoreError::External` without changing pending state.
    /// `what_to_do_instead` is nonblank advice valid only with a denial (`allow == false`); an
    /// allow with advice or blank advice returns a fixed value-free error without consuming the
    /// pending request.
    ///
    /// Spec: PROTO-API-04
    pub fn respond(
        &self,
        request_id: &str,
        allow: bool,
        what_to_do_instead: Option<String>,
    ) -> CoreResult<()> {
        if allow && what_to_do_instead.is_some() {
            return Err(approval_error(
                "approval advice is only valid with a denial",
            ));
        }
        if what_to_do_instead
            .as_deref()
            .is_some_and(|advice| advice.trim().is_empty())
        {
            return Err(approval_error(
                "approval advice must not be blank",
            ));
        }
        let decision = if allow {
            ApprovalDecision::Allow
        } else {
            ApprovalDecision::Deny(what_to_do_instead)
        };
        let (request_decision, waiters) = self.take_pending(request_id)?;
        request_decision.resolve(decision);
        wake_all(waiters);
        Ok(())
    }

    /// Reports automatic delivery loss for exactly one pending request owned by this handle.
    ///
    /// This is not a responder decision: the request resolves to
    /// [`ApprovalDecision::Unavailable`] with [`ApprovalUnavailable::DeliveryFailed`].
    /// The response is single-use and bound to responder ownership: unknown, stale, duplicate,
    /// foreign, or inactive-owner calls return a fixed value-free `CoreError::External` without
    /// changing any pending state. Other outstanding requests are unaffected.
    ///
    /// Spec: PROTO-API-04
    pub fn delivery_failed(&self, request_id: &str) -> CoreResult<()> {
        let (request_decision, waiters) = self.take_pending(request_id)?;
        request_decision.resolve(ApprovalDecision::Unavailable(
            ApprovalUnavailable::DeliveryFailed,
        ));
        wake_all(waiters);
        Ok(())
    }

    /// Explicitly unsubscribes this ownership handle immediately and idempotently.
    ///
    /// Releases session/general membership even while references to this handle remain held,
    /// resolves every pending request owned by it as
    /// [`ApprovalUnavailable::Unsubscribed`], and wakes change waiters with `None`. Later
    /// `snapshot` calls are empty, `respond`/`delivery_failed` calls fail as inactive,
    /// `wait_for_change` resolves to `None`, and another owner may register for the same session
    /// or general scope. Repeated `unsubscribe` calls are no-ops. Dropping the handle afterwards
    /// does not change an earlier cause; dropping an active handle is a disconnect and resolves
    /// pending requests as [`ApprovalUnavailable::Disconnected`].
    ///
    /// Spec: PROTO-API-04
    pub fn unsubscribe(&self) {
        self.inner
            .close_owner(self.owner_id, ApprovalUnavailable::Unsubscribed);
    }

    /// Waits asynchronously until this owner's pending set changes after `since_revision`.
    ///
    /// Resolves to `None` when the owner is unsubscribed or no longer active (session closure or
    /// broker shutdown); otherwise resolves to the newer revision so the caller can take a fresh
    /// [`ApprovalOwner::snapshot`]. Pair a snapshot with the revision captured before
    /// observing it to avoid missed changes.
    ///
    /// Spec: PROTO-API-04
    pub async fn wait_for_change(&self, since_revision: u64) -> Option<u64> {
        std::future::poll_fn(|cx| self.poll_change(since_revision, cx)).await
    }

    fn take_pending(&self, request_id: &str) -> CoreResult<(Arc<RequestDecision>, Vec<Waker>)> {
        let mut state = self.inner.lock();
        if state.closed {
            return Err(approval_error(
                "approval owner is no longer active",
            ));
        }
        let active = state
            .owners
            .get(&self.owner_id)
            .is_some_and(|owner| owner.active);
        if !active {
            return Err(approval_error(
                "approval owner is no longer active",
            ));
        }
        let owned = state
            .pending
            .get(request_id)
            .is_some_and(|entry| entry.owner_id == self.owner_id);
        if !owned {
            return Err(approval_error(
                "unknown or stale approval request",
            ));
        }
        let entry = state
            .pending
            .remove(request_id)
            .expect("pending request was checked above");
        let waiters = state.bump_owner(self.owner_id);
        let PendingEntry { decision, guard, .. } = entry;
        drop(state);
        drop(guard);
        Ok((decision, waiters))
    }

    fn poll_change(&self, since_revision: u64, cx: &mut Context<'_>) -> Poll<Option<u64>> {
        let mut state = self.inner.lock();
        if state.closed {
            return Poll::Ready(None);
        }
        let Some(owner) = state.owners.get_mut(&self.owner_id) else {
            return Poll::Ready(None);
        };
        if !owner.active {
            return Poll::Ready(None);
        }
        if owner.revision > since_revision {
            return Poll::Ready(Some(owner.revision));
        }
        let registered = owner
            .waiters
            .iter()
            .any(|waiter| waiter.will_wake(cx.waker()));
        if !registered {
            owner.waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

impl Drop for ApprovalOwner {
    fn drop(&mut self) {
        self.inner
            .close_owner(self.owner_id, ApprovalUnavailable::Disconnected);
        self.inner.remove_owner(self.owner_id);
    }
}

fn approval_error(message: &str) -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: message.to_string(),
    }
}

fn wake_all(wakers: Vec<Waker>) {
    for waker in wakers {
        waker.wake();
    }
}

#[derive(Default)]
struct BrokerInner {
    state: Mutex<BrokerState>,
}

impl BrokerInner {
    fn lock(&self) -> MutexGuard<'_, BrokerState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn cancel_pending(&self, request_id: &str) {
        let (entry, waiters) = {
            let mut state = self.lock();
            let Some(entry) = state.pending.remove(request_id) else {
                return;
            };
            let waiters = state.bump_owner(entry.owner_id);
            (entry, waiters)
        };
        drop(entry.guard);
        wake_all(waiters);
    }

    fn close_owner(&self, owner_id: u64, cause: ApprovalUnavailable) {
        let (removed, waiter_wakers) = {
            let mut state = self.lock();
            let waiter_wakers = {
                let Some(owner) = state.owners.get_mut(&owner_id) else {
                    return;
                };
                if !owner.active {
                    return;
                }
                owner.active = false;
                owner.revision = owner.revision.saturating_add(1);
                std::mem::take(&mut owner.waiters)
            };
            state
                .session_owners
                .retain(|_, mapped| *mapped != owner_id);
            if state.general_owner == Some(owner_id) {
                state.general_owner = None;
            }
            let request_ids: Vec<String> = state
                .pending
                .iter()
                .filter(|(_, entry)| entry.owner_id == owner_id)
                .map(|(request_id, _)| request_id.clone())
                .collect();
            let mut removed = Vec::with_capacity(request_ids.len());
            for request_id in request_ids {
                if let Some(entry) = state.pending.remove(&request_id) {
                    removed.push(entry);
                }
            }
            (removed, waiter_wakers)
        };
        for entry in removed {
            let PendingEntry { decision, guard, .. } = entry;
            drop(guard);
            decision.resolve(ApprovalDecision::Unavailable(cause));
        }
        wake_all(waiter_wakers);
    }

    fn remove_owner(&self, owner_id: u64) {
        let mut state = self.lock();
        state.owners.remove(&owner_id);
    }

    fn shutdown(&self) {
        let (removed, waiter_wakers) = {
            let mut state = self.lock();
            if state.closed {
                return;
            }
            state.closed = true;
            state.session_owners.clear();
            state.general_owner = None;
            let removed: Vec<PendingEntry> = state.pending.drain().map(|(_, entry)| entry).collect();
            let mut waiter_wakers = Vec::new();
            for owner in state.owners.values_mut() {
                owner.active = false;
                waiter_wakers.extend(std::mem::take(&mut owner.waiters));
            }
            (removed, waiter_wakers)
        };
        for entry in removed {
            let PendingEntry { decision, guard, .. } = entry;
            drop(guard);
            decision.resolve(ApprovalDecision::Unavailable(
                ApprovalUnavailable::Shutdown,
            ));
        }
        wake_all(waiter_wakers);
    }
}

#[derive(Default)]
struct BrokerState {
    closed: bool,
    next_owner: u64,
    next_request: u64,
    owners: HashMap<u64, OwnerEntry>,
    session_owners: HashMap<SessionId, u64>,
    general_owner: Option<u64>,
    pending: HashMap<String, PendingEntry>,
}

impl BrokerState {
    fn allocate_owner(&mut self) -> CoreResult<u64> {
        let owner_id = self.next_owner;
        self.next_owner = owner_id
            .checked_add(1)
            .ok_or_else(|| approval_error("approval owner limit reached"))?;
        Ok(owner_id)
    }

    fn route_owner(&self, session_id: &SessionId) -> Option<u64> {
        if let Some(owner_id) = self.session_owners.get(session_id).copied() {
            if self
                .owners
                .get(&owner_id)
                .is_some_and(|owner| owner.active)
            {
                return Some(owner_id);
            }
        }
        self.general_owner.filter(|owner_id| {
            self.owners
                .get(owner_id)
                .is_some_and(|owner| owner.active)
        })
    }

    fn bump_owner(&mut self, owner_id: u64) -> Vec<Waker> {
        match self.owners.get_mut(&owner_id) {
            Some(owner) => {
                owner.revision = owner.revision.saturating_add(1);
                std::mem::take(&mut owner.waiters)
            }
            None => Vec::new(),
        }
    }
}

struct OwnerEntry {
    active: bool,
    revision: u64,
    waiters: Vec<Waker>,
}

struct PendingEntry {
    request: ApprovalRequest,
    owner_id: u64,
    sequence: u64,
    decision: Arc<RequestDecision>,
    preview_json: Arc<OnceLock<Option<Arc<str>>>>,
    guard: Option<ApprovalPendingGuard>,
}

#[derive(Default)]
struct RequestDecision {
    state: Mutex<DecisionState>,
}

#[derive(Default)]
struct DecisionState {
    decision: Option<ApprovalDecision>,
    waiter: Option<Waker>,
}

impl RequestDecision {
    fn lock(&self) -> MutexGuard<'_, DecisionState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn resolve(&self, decision: ApprovalDecision) {
        let waiter = {
            let mut state = self.lock();
            if state.decision.is_some() {
                return;
            }
            state.decision = Some(decision);
            state.waiter.take()
        };
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }

    fn poll_decision(&self, cx: &mut Context<'_>) -> Poll<ApprovalDecision> {
        let mut state = self.lock();
        if let Some(decision) = &state.decision {
            return Poll::Ready(decision.clone());
        }
        let registered = state
            .waiter
            .as_ref()
            .is_some_and(|waiter| waiter.will_wake(cx.waker()));
        if !registered {
            state.waiter = Some(cx.waker().clone());
        }
        Poll::Pending
    }
}

fn scope_cancellation_future(
    scope: &Scope,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    let token = scope.cancellation().clone();
    Box::pin(async move { token.cancelled().await })
}

enum RequestWait {
    Immediate(ApprovalDecision),
    Pending(PendingRequestFuture),
    /// Scope was already cancelled or its pending request was retired on cancellation. Never
    /// fabricates an `ApprovalDecision`: the caller's scope cancellation branch resolves the
    /// call and drops this future.
    Retired,
}

impl Future for RequestWait {
    type Output = ApprovalDecision;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<ApprovalDecision> {
        match self.get_mut() {
            Self::Immediate(decision) => Poll::Ready(decision.clone()),
            Self::Pending(pending) => Pin::new(pending).poll(cx),
            Self::Retired => Poll::Pending,
        }
    }
}

struct PendingRequestFuture {
    inner: Arc<BrokerInner>,
    request_id: String,
    decision: Arc<RequestDecision>,
    finished: bool,
    retired: bool,
    cancellation: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
}

impl Future for PendingRequestFuture {
    type Output = ApprovalDecision;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<ApprovalDecision> {
        let this = self.get_mut();
        if this.retired {
            return Poll::Pending;
        }
        if let Some(cancellation) = this.cancellation.as_mut() {
            if cancellation.as_mut().poll(cx).is_ready() {
                this.inner.cancel_pending(&this.request_id);
                this.finished = true;
                this.retired = true;
                return Poll::Pending;
            }
        }
        match this.decision.poll_decision(cx) {
            Poll::Ready(decision) => {
                this.finished = true;
                Poll::Ready(decision)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for PendingRequestFuture {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.inner.cancel_pending(&self.request_id);
    }
}

#[cfg(test)]
mod mcp_operation_tests {
    use super::*;

    #[test]
    fn mcp_tool_wire_tag_fields_and_deliverability() {
        let operation = ApprovalOperation::McpTool {
            server_id: "srv".into(),
            tool_name: "search".into(),
            reference: "mcp://tools/abcd".into(),
            binding_version: 7,
        };
        assert!(operation.is_deliverable());
        let value = serde_json::to_value(&operation).expect("serialize mcp_tool");
        assert_eq!(value["type"], "mcp_tool");
        assert_eq!(value["server_id"], "srv");
        assert_eq!(value["binding_version"], 7);
        assert_eq!(value.as_object().map(|map| map.len()), Some(5));
        let decoded: ApprovalOperation = serde_json::from_value(value).expect("roundtrip");
        assert_eq!(decoded, operation);

        for (server, tool, reference) in [("", "t", "r"), ("s", "", "r"), ("s", "t", "")] {
            let invalid = ApprovalOperation::McpTool {
                server_id: server.into(),
                tool_name: tool.into(),
                reference: reference.into(),
                binding_version: 1,
            };
            assert!(!invalid.is_deliverable());
        }
    }
}
