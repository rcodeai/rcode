//! Trusted operation identity, correlation, completion, and reload contracts.
//!
//! Spec: PROTO-API-12

use crate::{topics, SessionId};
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OperationSourceIdentity {
    Internal,
    Watcher,
    Signal,
    Tui(u64),
    Plain(u64),
    Rpc(u64),
}

/// Identifies the trusted frontend or non-user trigger that initiated an operation.
///
/// Instance identities are process-local and are allocated only by the frontend constructors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationSource(OperationSourceIdentity);

static NEXT_OPERATION_SOURCE_ID: AtomicU64 = AtomicU64::new(1);

fn next_operation_source_id() -> u64 {
    NEXT_OPERATION_SOURCE_ID
        .try_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |next| next.checked_add(1),
        )
        .expect("operation source identity space exhausted")
}

#[allow(non_upper_case_globals)]
impl OperationSource {
    pub const Internal: Self = Self(OperationSourceIdentity::Internal);
    pub const Watcher: Self = Self(OperationSourceIdentity::Watcher);
    pub const Signal: Self = Self(OperationSourceIdentity::Signal);

    /// Allocates a fresh identity for one CLI frontend instance.
    pub fn cli(tui: bool) -> Self {
        let identity = next_operation_source_id();
        Self(if tui {
            OperationSourceIdentity::Tui(identity)
        } else {
            OperationSourceIdentity::Plain(identity)
        })
    }

    /// Allocates a fresh identity for one RPC connection.
    pub fn rpc() -> Self {
        Self(OperationSourceIdentity::Rpc(next_operation_source_id()))
    }

    /// Returns the stable frontend or trigger kind.
    pub fn kind(&self) -> &'static str {
        match self.0 {
            OperationSourceIdentity::Tui(_) => "tui",
            OperationSourceIdentity::Plain(_) => "plain",
            OperationSourceIdentity::Rpc(_) => "rpc",
            OperationSourceIdentity::Watcher => "watcher",
            OperationSourceIdentity::Signal => "signal",
            OperationSourceIdentity::Internal => "internal",
        }
    }
}

impl Default for OperationSource {
    fn default() -> Self {
        Self::Internal
    }
}

impl std::fmt::Display for OperationSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            OperationSourceIdentity::Tui(identity) => write!(formatter, "tui:{identity:016x}"),
            OperationSourceIdentity::Plain(identity) => {
                write!(formatter, "plain:{identity:016x}")
            }
            OperationSourceIdentity::Rpc(identity) => write!(formatter, "rpc:{identity:016x}"),
            OperationSourceIdentity::Watcher => formatter.write_str("watcher"),
            OperationSourceIdentity::Signal => formatter.write_str("signal"),
            OperationSourceIdentity::Internal => formatter.write_str("internal"),
        }
    }
}

/// The one canonical closed set of operation-message kind identifiers (`PROTO-API-12`).
pub mod operation_message_kinds {
    pub const SESSION_CREATE: &'static str = "session.create";
    pub const SESSION_CLOSE: &'static str = "session.close";
    pub const SESSION_DELETE: &'static str = "session.delete";
    pub const SESSION_MODEL_UPDATE: &'static str = "session.model.update";
    pub const CONFIG_RELOAD: &'static str = "config.reload";
    pub const CONFIG_SET: &'static str = "config.set";
    pub const CONFIG_UNSET: &'static str = "config.unset";
    pub const CONFIG_SAVE: &'static str = "config.save";
    pub const CONFIG_EXTENSION_CONFLICT: &'static str = "config.extension.conflict";
    pub const CONFIG_EXTENSION_RESTART_REJECTED: &'static str =
        "config.extension.restart_rejected";
    pub const SUBAGENT_FAILED: &'static str = "subagent.failed";
    pub const SUBAGENT_CANCELLED: &'static str = "subagent.cancelled";
    pub const SUBAGENT_MAX_ITERATIONS: &'static str = "subagent.max_iterations";
    pub const MODEL_CATALOG_REFRESH: &'static str = "model.catalog.refresh";
    pub const BALANCE_REBALANCE: &'static str = "balance.rebalance";
    pub const CONTEXT_COMPACT: &'static str = "context.compact";
    pub const PROVIDER_AUTH_ACTION: &'static str = "provider.auth.action";
    pub const PROVIDER_AUTH_CHALLENGE: &'static str = "provider.auth.challenge";
    pub const PROVIDER_AUTH_RESULT: &'static str = "provider.auth.result";
    pub const VAULT_KEY_FILE_FALLBACK: &'static str = "vault.key_file_fallback";
    pub const VAULT_KEY_MIGRATED: &'static str = "vault.key_migrated";

    /// Every canonical operation-message kind constant in declaration order.
    pub const ALL: &[&str] = &[
        SESSION_CREATE,
        SESSION_CLOSE,
        SESSION_DELETE,
        SESSION_MODEL_UPDATE,
        CONFIG_RELOAD,
        CONFIG_SET,
        CONFIG_UNSET,
        CONFIG_SAVE,
        CONFIG_EXTENSION_CONFLICT,
        CONFIG_EXTENSION_RESTART_REJECTED,
        SUBAGENT_FAILED,
        SUBAGENT_CANCELLED,
        SUBAGENT_MAX_ITERATIONS,
        MODEL_CATALOG_REFRESH,
        BALANCE_REBALANCE,
        CONTEXT_COMPACT,
        PROVIDER_AUTH_ACTION,
        PROVIDER_AUTH_CHALLENGE,
        PROVIDER_AUTH_RESULT,
        VAULT_KEY_FILE_FALLBACK,
        VAULT_KEY_MIGRATED,
    ];
}

/// A concise user-facing outcome for an operation or background trigger.
#[derive(Debug, Clone)]
pub struct OperationMessage {
    pub operation_id: Option<OperationId>,
    /// Required, stable producer-supplied identifier from the closed `PROTO-API-12` list.
    pub kind: &'static str,
    pub source: OperationSource,
    pub status: ActivityStatus,
    pub content: String,
}

impl OperationMessage {
    /// Creates a message for a background trigger without an operation correlation ID.
    pub fn background(
        source: OperationSource,
        status: ActivityStatus,
        kind: &'static str,
        content: String,
    ) -> Self {
        Self {
            operation_id: None,
            kind,
            source,
            status,
            content,
        }
    }

    /// Publishes this message once to the process-wide event bus.
    pub async fn publish(self, root: &rcode_core::Scope) -> CoreResult<()> {
        let source = self.source.to_string();
        let correlation_id = self
            .operation_id
            .as_ref()
            .map(|operation_id| operation_id.as_str().to_owned());
        root.event_bus()
            .publish(
                &topics::OPERATION_MESSAGE,
                root,
                source,
                correlation_id,
                self,
            )
            .await
            .map(|_| ())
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
    source: OperationSource,
    completion: Option<ActivityCompletionPermit>,
    reload_terminal: Option<Arc<ReloadTerminalRoute>>,
}

impl OperationContext {
    /// Creates the root context and its single completion permit.
    pub fn new(operation_id: OperationId) -> Self {
        Self {
            completion: Some(ActivityCompletionPermit {
                operation_id: operation_id.clone(),
                source: OperationSource::Internal,
            }),
            operation_id,
            source: OperationSource::Internal,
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
                source: OperationSource::Internal,
            }),
            operation_id,
            source: OperationSource::Internal,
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
    /// Sets the trusted initiating frontend or trigger for this context.
    pub fn with_source(mut self, source: OperationSource) -> Self {
        self.source = source;
        if let Some(completion) = &mut self.completion {
            completion.source = source;
        }
        self
    }

    /// Returns the trusted initiating frontend or trigger.
    pub fn source(&self) -> OperationSource {
        self.source
    }

    /// Returns true only for the context that owns the outer completion permit.
    pub fn is_completion_owner(&self) -> bool {
        self.completion.is_some()
    }

    /// Creates a same-operation nested context without completion authority.
    pub fn nested(&self) -> Self {
        Self {
            operation_id: self.operation_id.clone(),
            source: self.source,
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
    source: OperationSource,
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
    /// Builds the completion fact and primary user-facing message for this operation.
    pub fn into_message_and_event(
        self,
        kind: String,
        status: ActivityStatus,
        session_id: Option<SessionId>,
        message_kind: &'static str,
        content: String,
    ) -> (OperationMessage, ActivityCompletedEvent) {
        let operation_id = self.operation_id;
        let message = OperationMessage {
            operation_id: Some(operation_id.clone()),
            kind: message_kind,
            source: self.source,
            status,
            content,
        };
        let event = ActivityCompletedEvent {
            operation_id,
            kind,
            status,
            session_id,
        };
        (message, event)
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

#[cfg(test)]
mod tests {
    use super::operation_message_kinds;

    #[test]
    fn all_message_kinds_cover_the_canonical_constants_once() {
        let canonical = [
            operation_message_kinds::SESSION_CREATE,
            operation_message_kinds::SESSION_CLOSE,
            operation_message_kinds::SESSION_DELETE,
            operation_message_kinds::SESSION_MODEL_UPDATE,
            operation_message_kinds::CONFIG_RELOAD,
            operation_message_kinds::CONFIG_SET,
            operation_message_kinds::CONFIG_UNSET,
            operation_message_kinds::CONFIG_SAVE,
            operation_message_kinds::CONFIG_EXTENSION_CONFLICT,
            operation_message_kinds::CONFIG_EXTENSION_RESTART_REJECTED,
            operation_message_kinds::SUBAGENT_FAILED,
            operation_message_kinds::SUBAGENT_CANCELLED,
            operation_message_kinds::SUBAGENT_MAX_ITERATIONS,
            operation_message_kinds::MODEL_CATALOG_REFRESH,
            operation_message_kinds::BALANCE_REBALANCE,
            operation_message_kinds::CONTEXT_COMPACT,
            operation_message_kinds::PROVIDER_AUTH_ACTION,
            operation_message_kinds::PROVIDER_AUTH_CHALLENGE,
            operation_message_kinds::PROVIDER_AUTH_RESULT,
            operation_message_kinds::VAULT_KEY_FILE_FALLBACK,
            operation_message_kinds::VAULT_KEY_MIGRATED,
        ];
        assert_eq!(operation_message_kinds::ALL, canonical.as_slice());
        let unique: std::collections::HashSet<_> =
            operation_message_kinds::ALL.iter().copied().collect();
        assert_eq!(unique.len(), operation_message_kinds::ALL.len());
    }
}
