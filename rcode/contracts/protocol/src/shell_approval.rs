//! Ephemeral in-memory shell approval rendezvous (`PROTO-API-04`).
//!
//! A frontend explicitly opts in as an approval owner for one live session (daemon) or for every
//! session including child agents (CLI) before shell execution starts. Requests are routed to at
//! most one eligible live owner, carry a fresh single-use identity and vanish when cancelled,
//! responded to, or lost with the owner. Missing approval capability, loss of the owner and other
//! automatic refusals never count as approval; only an explicit responder decision grants or
//! denies an operation, and every automatic refusal preserves its concrete cause.
//!
//! Spec: PROTO-API-04, CTR-API-02

use crate::{AgentId, SessionId, ShellOperation, ShellOperationKind, TurnId};
use rcode_core::{CoreError, CoreResult};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

/// One pending interactive shell approval request shown to its owning frontend.
///
/// The broker mints a fresh single-use `request_id` when a request is enqueued. The remaining
/// fields identify the caller and the exact expanded operation the responder grants or denies.
/// `command` and `shell_type` carry the original unexpanded shell source and executing dialect
/// as display context only; they do not broaden what the operation grants. `description` is the
/// shell call's short intent phrase; it never substitutes for the source or expanded operation.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShellApprovalRequest {
    /// Fresh single-use request identity minted by the broker.
    pub request_id: String,
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub call_id: String,
    pub kind: ShellOperationKind,
    pub target: String,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    /// Complete original shell source submitted for execution, before expansion.
    pub command: String,
    /// Executing shell dialect, such as `bash` for the managed interpreter.
    pub shell_type: String,
    /// Short intent phrase of the shell call, used for display context only.
    pub description: String,
}

impl ShellApprovalRequest {
    /// Reconstructs the shell operation covered by this approval request.
    ///
    /// Spec: PROTO-API-04
    pub fn operation(&self) -> ShellOperation {
        ShellOperation {
            kind: self.kind,
            target: self.target.clone(),
            args: self.args.clone(),
            cwd: self.cwd.clone(),
        }
    }
}

/// Concrete cause of an automatic shell approval refusal (`PROTO-API-04`).
///
/// These causes describe lifecycle cleanup, missing capability or channel loss; none of them is
/// an explicit responder decision. The first terminal transition fixes the cause for a request.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShellApprovalUnavailable {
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

/// Outcome of one interactive shell approval request (`PROTO-API-04`).
///
/// `Allow` permits exactly the requested operation. `Deny` denotes an explicit responder
/// rejection only and may carry nonblank `what_to_do_instead` advice for the parent tool to relay
/// as user feedback. Automatic refusal returns `Unavailable` with the actual cause and is never
/// attributed to user intent.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShellApprovalDecision {
    Allow,
    Deny(Option<String>),
    Unavailable(ShellApprovalUnavailable),
}

/// Thread-safe in-memory rendezvous for interactive shell approvals.
///
/// Registered as a root `Services` value (`CTR-API-02`). It performs no I/O, stores no history,
/// never serializes approval traffic into model or transcript content, and resolves every
/// automatic refusal with its concrete [`ShellApprovalUnavailable`] cause.
///
/// Spec: PROTO-API-04, CTR-API-02
#[derive(Default)]
pub struct ShellApprovalBroker {
    inner: Arc<BrokerInner>,
}

impl ShellApprovalBroker {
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
    pub fn subscribe_session(&self, session_id: SessionId) -> CoreResult<ShellApprovalOwner> {
        let mut state = self.inner.lock();
        if state.closed {
            return Err(approval_error("shell approval broker is closed"));
        }
        if state.session_owners.contains_key(&session_id) {
            return Err(approval_error(
                "shell approval session already has an owner",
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
        Ok(ShellApprovalOwner {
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
    pub fn subscribe_general(&self) -> CoreResult<ShellApprovalOwner> {
        let mut state = self.inner.lock();
        if state.closed {
            return Err(approval_error("shell approval broker is closed"));
        }
        if state.general_owner.is_some() {
            return Err(approval_error(
                "shell approval general owner already registered",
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
        Ok(ShellApprovalOwner {
            inner: Arc::clone(&self.inner),
            owner_id,
        })
    }

    /// Enqueues one pending approval request and returns a future for its single decision.
    ///
    /// The pending request appears immediately in the eligible owner's snapshot; the returned
    /// future resolves to [`ShellApprovalDecision::Allow`] only for an explicit allow response and
    /// to [`ShellApprovalDecision::Deny`] with any supplied nonblank advice only for an explicit
    /// denial. Every automatic refusal returns [`ShellApprovalDecision::Unavailable`] with its
    /// concrete cause: `NoResponder` when no eligible owner exists at admission, or the first
    /// terminal ownership/broker transition (`Disconnected`, `Unsubscribed`, `SessionClosed`,
    /// `Shutdown` or `DeliveryFailed`). Dropping the future before a decision retires the pending
    /// request so a later response is rejected as stale. The future never borrows the broker.
    ///
    /// Spec: PROTO-API-04
    pub fn request(
        &self,
        session_id: SessionId,
        agent_id: AgentId,
        turn_id: TurnId,
        call_id: String,
        operation: &ShellOperation,
        command: &str,
        shell_type: &str,
        description: &str,
    ) -> impl Future<Output = ShellApprovalDecision> + Send + 'static {
        match self.enqueue(
            session_id,
            agent_id,
            turn_id,
            call_id,
            operation,
            command,
            shell_type,
            description,
        ) {
            Ok(pending) => RequestWait::Pending(pending),
            Err(cause) => RequestWait::Immediate(ShellApprovalDecision::Unavailable(cause)),
        }
    }

    /// Closes approval ownership for one session without affecting other sessions.
    ///
    /// Closes any dedicated session owner immediately (resolving its pending requests as
    /// [`ShellApprovalUnavailable::SessionClosed`] and waking its change waiters with `None`) and
    /// resolves pending requests for `session_id` routed to the general owner with the same cause
    /// while leaving that general owner active for other sessions. Idempotent.
    ///
    /// Spec: PROTO-API-04
    pub fn close_session(&self, session_id: &SessionId) {
        let (unavailable, waiter_wakers) = {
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
            let mut unavailable = Vec::with_capacity(request_ids.len());
            let mut affected_owners = Vec::new();
            for request_id in request_ids {
                if let Some(entry) = state.pending.remove(&request_id) {
                    affected_owners.push(entry.owner_id);
                    unavailable.push(entry.decision);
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
            (unavailable, waiter_wakers)
        };
        for decision in unavailable {
            decision.resolve(ShellApprovalDecision::Unavailable(
                ShellApprovalUnavailable::SessionClosed,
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
        operation: &ShellOperation,
        command: &str,
        shell_type: &str,
        description: &str,
    ) -> Result<PendingRequestFuture, ShellApprovalUnavailable> {
        let inner = Arc::clone(&self.inner);
        let mut state = inner.lock();
        if state.closed {
            return Err(ShellApprovalUnavailable::Shutdown);
        }
        let owner_id = state
            .route_owner(&session_id)
            .ok_or(ShellApprovalUnavailable::NoResponder)?;
        let sequence = state.next_request;
        state.next_request = sequence
            .checked_add(1)
            .ok_or(ShellApprovalUnavailable::DeliveryFailed)?;
        let request_id = format!("shell-approval-{sequence:016x}");
        let request = ShellApprovalRequest {
            request_id: request_id.clone(),
            session_id,
            agent_id,
            turn_id,
            call_id,
            kind: operation.kind,
            target: operation.target.clone(),
            args: operation.args.clone(),
            cwd: operation.cwd.clone(),
            command: command.to_owned(),
            shell_type: shell_type.to_owned(),
            description: description.to_owned(),
        };
        let decision = Arc::new(RequestDecision::default());
        state.pending.insert(
            request_id.clone(),
            PendingEntry {
                request,
                owner_id,
                sequence,
                decision: Arc::clone(&decision),
            },
        );
        let waiters = state.bump_owner(owner_id);
        drop(state);
        wake_all(waiters);
        Ok(PendingRequestFuture {
            inner,
            request_id,
            decision,
            finished: false,
        })
    }
}

impl Drop for ShellApprovalBroker {
    fn drop(&mut self) {
        self.inner.shutdown();
    }
}

/// Opaque ownership handle returned by [`ShellApprovalBroker`] opt-in.
///
/// Dropping the handle disconnects ownership and resolves its pending requests as
/// [`ShellApprovalUnavailable::Disconnected`] (`PROTO-API-04`); an explicit
/// [`ShellApprovalOwner::unsubscribe`] resolves them as
/// [`ShellApprovalUnavailable::Unsubscribed`]. The handle is not cloneable so ownership has
/// exactly one lifetime owner.
///
/// Spec: PROTO-API-04
pub struct ShellApprovalOwner {
    inner: Arc<BrokerInner>,
    owner_id: u64,
}

impl ShellApprovalOwner {
    /// Returns this owner's outstanding requests in arrival order.
    ///
    /// Requests owned by other frontends are never visible here. The snapshot excludes requests
    /// already answered, denied, cancelled, failed delivery, or retired by shutdown.
    ///
    /// Spec: PROTO-API-04
    pub fn snapshot(&self) -> Vec<ShellApprovalRequest> {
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

    /// Returns the monotonic revision of this owner's outstanding-request set.
    ///
    /// The revision increments whenever a request is enqueued for this owner, answered, failed
    /// delivery, or cancelled, and is paired with [`ShellApprovalOwner::wait_for_change`].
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
    /// [`ShellApprovalDecision::Allow`], and `allow == false` resolves to
    /// [`ShellApprovalDecision::Deny`] carrying any supplied nonblank advice verbatim. Responses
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
                "shell approval advice is only valid with a denial",
            ));
        }
        if what_to_do_instead
            .as_deref()
            .is_some_and(|advice| advice.trim().is_empty())
        {
            return Err(approval_error(
                "shell approval advice must not be blank",
            ));
        }
        let decision = if allow {
            ShellApprovalDecision::Allow
        } else {
            ShellApprovalDecision::Deny(what_to_do_instead)
        };
        let (request_decision, waiters) = self.take_pending(request_id)?;
        request_decision.resolve(decision);
        wake_all(waiters);
        Ok(())
    }

    /// Reports automatic delivery loss for exactly one pending request owned by this handle.
    ///
    /// This is not a responder decision: the request resolves to
    /// [`ShellApprovalDecision::Unavailable`] with [`ShellApprovalUnavailable::DeliveryFailed`].
    /// The response is single-use and bound to responder ownership: unknown, stale, duplicate,
    /// foreign, or inactive-owner calls return a fixed value-free `CoreError::External` without
    /// changing any pending state. Other outstanding requests are unaffected.
    ///
    /// Spec: PROTO-API-04
    pub fn delivery_failed(&self, request_id: &str) -> CoreResult<()> {
        let (request_decision, waiters) = self.take_pending(request_id)?;
        request_decision.resolve(ShellApprovalDecision::Unavailable(
            ShellApprovalUnavailable::DeliveryFailed,
        ));
        wake_all(waiters);
        Ok(())
    }

    /// Explicitly unsubscribes this ownership handle immediately and idempotently.
    ///
    /// Releases session/general membership even while references to this handle remain held,
    /// resolves every pending request owned by it as
    /// [`ShellApprovalUnavailable::Unsubscribed`], and wakes change waiters with `None`. Later
    /// `snapshot` calls are empty, `respond`/`delivery_failed` calls fail as inactive,
    /// `wait_for_change` resolves to `None`, and another owner may register for the same session
    /// or general scope. Repeated `unsubscribe` calls are no-ops. Dropping the handle afterwards
    /// does not change an earlier cause; dropping an active handle is a disconnect and resolves
    /// pending requests as [`ShellApprovalUnavailable::Disconnected`].
    ///
    /// Spec: PROTO-API-04
    pub fn unsubscribe(&self) {
        self.inner
            .close_owner(self.owner_id, ShellApprovalUnavailable::Unsubscribed);
    }

    /// Waits asynchronously until this owner's pending set changes after `since_revision`.
    ///
    /// Resolves to `None` when the owner is unsubscribed or no longer active (session closure or
    /// broker shutdown); otherwise resolves to the newer revision so the caller can take a fresh
    /// [`ShellApprovalOwner::snapshot`]. Pair a snapshot with the revision captured before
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
                "shell approval owner is no longer active",
            ));
        }
        let active = state
            .owners
            .get(&self.owner_id)
            .is_some_and(|owner| owner.active);
        if !active {
            return Err(approval_error(
                "shell approval owner is no longer active",
            ));
        }
        let owned = state
            .pending
            .get(request_id)
            .is_some_and(|entry| entry.owner_id == self.owner_id);
        if !owned {
            return Err(approval_error(
                "unknown or stale shell approval request",
            ));
        }
        let entry = state
            .pending
            .remove(request_id)
            .expect("pending request was checked above");
        let waiters = state.bump_owner(self.owner_id);
        Ok((entry.decision, waiters))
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

impl Drop for ShellApprovalOwner {
    fn drop(&mut self) {
        self.inner
            .close_owner(self.owner_id, ShellApprovalUnavailable::Disconnected);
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
        let waiters = {
            let mut state = self.lock();
            let Some(entry) = state.pending.remove(request_id) else {
                return;
            };
            state.bump_owner(entry.owner_id)
        };
        wake_all(waiters);
    }

    fn close_owner(&self, owner_id: u64, cause: ShellApprovalUnavailable) {
        let (unavailable, waiter_wakers) = {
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
            let mut unavailable = Vec::with_capacity(request_ids.len());
            for request_id in request_ids {
                if let Some(entry) = state.pending.remove(&request_id) {
                    unavailable.push(entry.decision);
                }
            }
            (unavailable, waiter_wakers)
        };
        for decision in unavailable {
            decision.resolve(ShellApprovalDecision::Unavailable(cause));
        }
        wake_all(waiter_wakers);
    }

    fn remove_owner(&self, owner_id: u64) {
        let mut state = self.lock();
        state.owners.remove(&owner_id);
    }

    fn shutdown(&self) {
        let (unavailable, waiter_wakers) = {
            let mut state = self.lock();
            if state.closed {
                return;
            }
            state.closed = true;
            state.session_owners.clear();
            state.general_owner = None;
            let unavailable: Vec<Arc<RequestDecision>> = state
                .pending
                .drain()
                .map(|(_, entry)| entry.decision)
                .collect();
            let mut waiter_wakers = Vec::new();
            for owner in state.owners.values_mut() {
                owner.active = false;
                waiter_wakers.extend(std::mem::take(&mut owner.waiters));
            }
            (unavailable, waiter_wakers)
        };
        for decision in unavailable {
            decision.resolve(ShellApprovalDecision::Unavailable(
                ShellApprovalUnavailable::Shutdown,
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
            .ok_or_else(|| approval_error("shell approval owner limit reached"))?;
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
    request: ShellApprovalRequest,
    owner_id: u64,
    sequence: u64,
    decision: Arc<RequestDecision>,
}

#[derive(Default)]
struct RequestDecision {
    state: Mutex<DecisionState>,
}

#[derive(Default)]
struct DecisionState {
    decision: Option<ShellApprovalDecision>,
    waiter: Option<Waker>,
}

impl RequestDecision {
    fn lock(&self) -> MutexGuard<'_, DecisionState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn resolve(&self, decision: ShellApprovalDecision) {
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

    fn poll_decision(&self, cx: &mut Context<'_>) -> Poll<ShellApprovalDecision> {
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

enum RequestWait {
    Immediate(ShellApprovalDecision),
    Pending(PendingRequestFuture),
}

impl Future for RequestWait {
    type Output = ShellApprovalDecision;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<ShellApprovalDecision> {
        match self.get_mut() {
            Self::Immediate(decision) => Poll::Ready(decision.clone()),
            Self::Pending(pending) => Pin::new(pending).poll(cx),
        }
    }
}

struct PendingRequestFuture {
    inner: Arc<BrokerInner>,
    request_id: String,
    decision: Arc<RequestDecision>,
    finished: bool,
}

impl Future for PendingRequestFuture {
    type Output = ShellApprovalDecision;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<ShellApprovalDecision> {
        let this = self.get_mut();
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
