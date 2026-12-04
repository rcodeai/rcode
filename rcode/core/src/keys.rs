//! Typed keys, hook control flow, and event envelopes (`CTR-API-01`, `CTR-EVT-01`, `CTR-HOOK-01`).

use crate::scope::ScopeId;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

/// Boxed sendable future returned by typed hook callbacks (`CORE-DEC-02`).
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;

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
pub struct EventTopic<T: Send + Sync + 'static> {
    name: &'static str,
    delivery: DeliveryMode,
    _marker: PhantomData<fn() -> T>,
}

impl<T: Send + Sync + 'static> EventTopic<T> {
    pub const fn new(name: &'static str, delivery: DeliveryMode) -> Self { Self { name, delivery, _marker: PhantomData } }
    pub const fn name(&self) -> &'static str { self.name }
    pub const fn delivery(&self) -> DeliveryMode { self.delivery }
}

/// Immutable publication envelope delivered to every subscriber (`CTR-EVT-01`).
#[derive(Debug)]
pub struct EventEnvelope<T: Send + Sync + 'static> {
    pub id: u64,
    pub correlation_id: Option<String>,
    pub scope_id: ScopeId,
    pub scope_lineage: Arc<[ScopeId]>,
    pub topic: &'static str,
    pub source: String,
    pub timestamp_ms: u64,
    pub payload: Arc<T>,
}

// Payloads are shared, not cloned: `T` itself never needs `Clone` to fan out an envelope.
impl<T: Send + Sync + 'static> Clone for EventEnvelope<T> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            correlation_id: self.correlation_id.clone(),
            scope_id: self.scope_id,
            scope_lineage: Arc::clone(&self.scope_lineage),
            topic: self.topic,
            source: self.source.clone(),
            timestamp_ms: self.timestamp_ms,
            payload: Arc::clone(&self.payload),
        }
    }
}
