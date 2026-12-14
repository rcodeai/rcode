//! Trusted operation identity, correlation, completion, and reload contracts.
//!
//! Spec: PROTO-API-12

use crate::SessionId;
use rcode_core::{CoreError, CoreResult};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

/// Opaque, non-credential correlation identity for one admitted outer operation.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct OperationId(String);

impl OperationId {
    /// Returns the opaque serialized identity without interpreting it.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Process-local issuer shared by trusted frontends through the root `Services` registry.
///
/// Register exactly one instance per process. Issued IDs are monotonic and never reused by this
/// issuer; exhaustion is reported before an action is admitted.
pub struct OperationIdIssuer {
    next: AtomicU64,
}

impl OperationIdIssuer {
    /// Creates a fresh issuer. Compositions must share one instance through root `Services`.
    pub fn new() -> Self {
        Self {
            next: AtomicU64::new(1),
        }
    }

    /// Atomically issues a non-reused process-local ID, failing on exhaustion.
    pub fn issue(&self) -> CoreResult<OperationId> {
        let sequence = self
            .next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| next.checked_add(1))
            .map_err(|_| CoreError::LimitExceeded {
                resource: "operation ID issuer".to_string(),
                limit: usize::MAX,
            })?;
        Ok(OperationId(format!("op-{sequence:016x}")))
    }
}

/// Non-serializable typed terminal result for a reserved, private CLI reload route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReloadTerminalStatus {
    Applied,
    Partial,
    Unchanged,
    Failed(SafeReloadFailure),
}

/// Closed safe failure codes for an explicit reload terminal signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SafeReloadFailure {
    Source,
    Validation,
    Rejected,
    ObserverPanicked,
    Cancelled,
    Unavailable,
    Other,
}

/// Value-free terminal event delivered only to the initiating operation's private route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReloadTerminalEvent {
    pub operation_id: OperationId,
    pub status: ReloadTerminalStatus,
    pub version: Option<u64>,
}

/// Non-blocking sink for the single slot reserved by explicit CLI reload ingress.
pub trait ReloadTerminalObserver: Send + Sync {
    /// Delivers to the reserved slot unless the frontend is gone or the route has been sealed.
    fn deliver_reserved(&self, event: ReloadTerminalEvent);
}

struct ReloadTerminalRoute {
    observer: Arc<dyn ReloadTerminalObserver>,
    attempted: AtomicBool,
}

/// Trusted, non-serializable handoff for one operation and its optional private reload route.
///
/// The root context owns one completion permit. Nested contexts preserve correlation and the
/// reload route but never inherit completion authority.
pub struct OperationContext {
    operation_id: OperationId,
    completion: Option<ActivityCompletionPermit>,
    reload_terminal: Option<Arc<ReloadTerminalRoute>>,
}

impl OperationContext {
    /// Creates the root context and its single completion permit.
    pub fn new(operation_id: OperationId) -> Self {
        Self {
            completion: Some(ActivityCompletionPermit {
                operation_id: operation_id.clone(),
            }),
            operation_id,
            reload_terminal: None,
        }
    }

    /// Creates a root completion context with one reserved private reload delivery slot.
    pub fn with_reload_terminal_observer(
        operation_id: OperationId,
        reserved_slot: Arc<dyn ReloadTerminalObserver>,
    ) -> Self {
        Self {
            completion: Some(ActivityCompletionPermit {
                operation_id: operation_id.clone(),
            }),
            operation_id,
            reload_terminal: Some(Arc::new(ReloadTerminalRoute {
                observer: reserved_slot,
                attempted: AtomicBool::new(false),
            })),
        }
    }

    /// Returns this operation's opaque correlation identity.
    pub fn operation_id(&self) -> &OperationId {
        &self.operation_id
    }

    /// Returns true only for the context that owns the outer completion permit.
    pub fn is_completion_owner(&self) -> bool {
        self.completion.is_some()
    }

    /// Creates a same-operation nested context without completion authority.
    pub fn nested(&self) -> Self {
        Self {
            operation_id: self.operation_id.clone(),
            completion: None,
            reload_terminal: self.reload_terminal.as_ref().map(Arc::clone),
        }
    }

    /// Claims and non-blockingly delivers the private reload terminal signal at most once.
    ///
    /// Returns `false` when this operation has no private route or another caller already claimed
    /// its one-shot slot. Frontend teardown is handled by the reserved observer itself.
    pub fn notify_reload_terminal(
        &self,
        status: ReloadTerminalStatus,
        version: Option<u64>,
    ) -> bool {
        let Some(route) = &self.reload_terminal else {
            return false;
        };
        if route
            .attempted
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        route.observer.deliver_reserved(ReloadTerminalEvent {
            operation_id: self.operation_id.clone(),
            status,
            version,
        });
        true
    }

    /// Consumes the context and yields the completion permit only to its root owner.
    pub fn take_completion(self) -> Option<ActivityCompletionPermit> {
        self.completion
    }
}

/// Non-clone authority to construct the single outer activity-completion event.
#[must_use]
pub struct ActivityCompletionPermit {
    operation_id: OperationId,
}

impl ActivityCompletionPermit {
    /// Builds the value-free completion fact for its operation.
    pub fn into_event(
        self,
        kind: String,
        status: ActivityStatus,
        session_id: Option<SessionId>,
    ) -> ActivityCompletedEvent {
        ActivityCompletedEvent {
            operation_id: self.operation_id,
            kind,
            status,
            session_id,
        }
    }
}

/// Typed terminal state of an admitted action, independent of its direct result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityStatus {
    Succeeded,
    NoOp,
    Partial,
    Failed,
    Cancelled,
}

/// Internal terminal activity fact with an optional non-wire session routing key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityCompletedEvent {
    pub operation_id: OperationId,
    /// Stable owner-defined code; never command text or user-controlled content.
    pub kind: String,
    pub status: ActivityStatus,
    /// Internal routing identity; serde never exposes it in a serialized payload.
    #[serde(skip)]
    pub session_id: Option<SessionId>,
}

/// Direct terminal result correlated to its initiating operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationResult<T> {
    pub operation_id: OperationId,
    pub outcome: T,
}

/// Operation-aware reload service, separate from Core's `ConfigReloader` capability.
#[async_trait::async_trait]
pub trait OperationReloader: Send + Sync {
    async fn reload_operation(
        &self,
        operation: OperationContext,
    ) -> CoreResult<OperationResult<rcode_core::ConfigReloadOutcome>>;
}
