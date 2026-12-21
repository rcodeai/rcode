//! Typed keys, hook control flow, and event envelopes (`CTR-API-01`, `CTR-EVT-01`, `CTR-HOOK-01`).
use crate::scope::{Scope, ScopeId};
use std::any::Any;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
/// Boxed sendable future returned by typed hook callbacks (`CORE-DEC-02`).
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;
/// Immutable process-local publication owner snapshot (`CTR-EVT-01`).
pub type EventOwner = Arc<dyn Any + Send + Sync>;
/// Control flow requested by a hook handler (`CTR-HOOK-01`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookOutcome { Continue, ShortCircuit }
/// Failure isolation policy carried by a `HookKey` (`CTR-HOOK-01`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookErrorPolicy { FailFast, IsolateAndLog }
/// Delivery semantics carried by an `EventTopic` (`CTR-EVT-01`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryMode { Reliable, Broadcast }
/// `const`-constructible typed scoped-state key (`CTR-API-01`).
pub struct StateKey<T: Send + Sync + 'static> {
    name: &'static str,
    _marker: PhantomData<fn() -> T>,
}
impl<T: Send + Sync + 'static> StateKey<T> {
    pub const fn new(name: &'static str) -> Self { Self { name, _marker: PhantomData } }
    pub const fn name(&self) -> &'static str { self.name }
}
/// `const`-constructible typed hook key carrying its failure policy (`CTR-HOOK-01`).
pub struct HookKey<P: Send + 'static> {
    name: &'static str,
    error_policy: HookErrorPolicy,
    _marker: PhantomData<fn(&mut P)>,
}
impl<P: Send + 'static> HookKey<P> {
    pub const fn new(name: &'static str, error_policy: HookErrorPolicy) -> Self { Self { name, error_policy, _marker: PhantomData } }
    pub const fn name(&self) -> &'static str { self.name }
    pub const fn error_policy(&self) -> HookErrorPolicy { self.error_policy }
}
/// `const`-constructible typed event topic carrying its delivery mode (`CTR-EVT-01`).
///
/// Marked topics carry the source location of their canonical declaration site as their
/// capture-policy identity; declare each marked topic once and reuse that constant.
pub struct EventTopic<T: Send + Sync + 'static> {
    name: &'static str,
    delivery: DeliveryMode,
    owner_capture: Option<fn(&Scope) -> Option<EventOwner>>,
    owner_capture_at: Option<&'static std::panic::Location<'static>>,
    _marker: PhantomData<fn() -> T>,
}
impl<T: Send + Sync + 'static> EventTopic<T> {
    pub const fn new(name: &'static str, delivery: DeliveryMode) -> Self {
        Self {
            name, delivery, owner_capture: None, owner_capture_at: None,
            _marker: PhantomData,
        }
    }
    /// Opts this topic into publish-time owner capture (`CTR-EVT-01`).
    ///
    /// Declaration-once invariant: create a marked topic once as a `const` at its canonical
    /// declaration site and reuse it; helper factories are the single registration point for
    /// the topics they create. The declaration location is the policy identity.
    #[track_caller]
    pub const fn with_owner_capture(self, capture: fn(&Scope) -> Option<EventOwner>) -> Self {
        Self {
            name: self.name, delivery: self.delivery,
            owner_capture: Some(capture),
            owner_capture_at: Some(std::panic::Location::caller()),
            _marker: PhantomData,
        }
    }
    pub const fn name(&self) -> &'static str { self.name }
    pub const fn delivery(&self) -> DeliveryMode { self.delivery }
    pub(crate) const fn owner_capture(&self) -> Option<fn(&Scope) -> Option<EventOwner>> {
        self.owner_capture
    }
    pub(crate) const fn owner_capture_at(&self) -> Option<&'static std::panic::Location<'static>> {
        self.owner_capture_at
    }
}
/// Immutable publication envelope delivered to every subscriber (`CTR-EVT-01`).
pub struct EventEnvelope<T: Send + Sync + 'static> {
    pub id: u64,
    pub correlation_id: Option<String>,
    pub scope_id: ScopeId,
    pub scope_lineage: Arc<[ScopeId]>,
    pub owner: Option<EventOwner>,
    pub topic: &'static str,
    pub source: String,
    pub timestamp_ms: u64,
    pub payload: Arc<T>,
}
impl<T: std::fmt::Debug + Send + Sync + 'static> std::fmt::Debug for EventEnvelope<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventEnvelope")
            .field("id", &self.id)
            .field("correlation_id", &self.correlation_id)
            .field("scope_id", &self.scope_id)
            .field("scope_lineage", &self.scope_lineage)
            .field("owner", &self.owner.as_ref().map(|_| "<opaque>"))
            .field("topic", &self.topic)
            .field("source", &self.source)
            .field("timestamp_ms", &self.timestamp_ms)
            .field("payload", &self.payload)
            .finish()
    }
}
// Payloads and owners are shared, not cloned: `T` itself never needs `Clone` to fan out.
impl<T: Send + Sync + 'static> Clone for EventEnvelope<T> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            correlation_id: self.correlation_id.clone(),
            scope_id: self.scope_id,
            scope_lineage: Arc::clone(&self.scope_lineage),
            owner: self.owner.clone(),
            topic: self.topic,
            source: self.source.clone(),
            timestamp_ms: self.timestamp_ms,
            payload: Arc::clone(&self.payload),
        }
    }
}
