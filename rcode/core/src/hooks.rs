//! Strongly typed hook registry with deterministic ordering and failure isolation.
//!
//! Spec: CORE-API-05, CTR-HOOK-01, CORE-ACC-02
use crate::error::{CoreError, CoreResult};
use crate::keys::{BoxFuture, HookErrorPolicy, HookKey, HookOutcome};
use crate::scope::Scope;
use crate::util::{lock_or_recover, panic_message, CatchUnwind};
use std::any::{type_name, Any, TypeId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
/// Payload-erased hook; the concrete `P` is recovered by downcasting at call time.
trait ErasedHook: Send + Sync {
    fn call<'a>(
        &'a self,
        scope: &'a Scope,
        payload: &'a mut dyn Any,
    ) -> BoxFuture<'a, CoreResult<HookOutcome>>;
}
struct TypedHook<P: Send + 'static, F> {
    hook_name: &'static str,
    callback: F,
    _marker: std::marker::PhantomData<fn(&mut P)>,
}
impl<P, F> ErasedHook for TypedHook<P, F>
where
    P: Send + 'static,
    F: for<'a> Fn(&'a Scope, &'a mut P) -> BoxFuture<'a, CoreResult<HookOutcome>>
        + Send + Sync + 'static,
{
    fn call<'a>(
        &'a self,
        scope: &'a Scope,
        payload: &'a mut dyn Any,
    ) -> BoxFuture<'a, CoreResult<HookOutcome>> {
        match payload.downcast_mut::<P>() {
            Some(payload) => (self.callback)(scope, payload),
            None => {
                let (hook, expected) = (self.hook_name.to_string(), type_name::<P>());
                Box::pin(async move { Err(CoreError::HookTypeMismatch { hook, expected }) })
            }
        }
    }
}
struct Entry {
    priority: i32,
    order: u64,
    hook: Arc<dyn ErasedHook>,
}
struct Slot {
    type_id: TypeId,
    type_name: &'static str,
    entries: Vec<Entry>,
}
impl Slot {
    fn ensure_payload_type<P: Send + 'static>(&self, hook: &str) -> CoreResult<()> {
        if self.type_id == TypeId::of::<P>() {
            return Ok(());
        }
        Err(CoreError::HookTypeMismatch { hook: hook.to_string(), expected: self.type_name })
    }
}
#[derive(Default)]
struct RegistryInner {
    slots: HashMap<&'static str, Slot>,
    next_order: u64,
}
/// Registry of typed async hook chains keyed by `HookKey<P>` (`CORE-API-05`).
#[derive(Clone)]
pub struct HookRegistry {
    inner: Arc<Mutex<RegistryInner>>,
}
impl HookRegistry {
    pub fn new() -> Self {
        Self { inner: Arc::new(Mutex::new(RegistryInner::default())) }
    }
    /// Registers a callback run in ascending `priority`, tie-broken by registration order.
    ///
    /// A hook name is permanently bound to one payload type; a different `P` under the same
    /// name fails with `CoreError::HookTypeMismatch`.
    pub fn register<P, F>(&self, key: &HookKey<P>, priority: i32, callback: F) -> CoreResult<()>
    where
        P: Send + 'static,
        F: for<'a> Fn(&'a Scope, &'a mut P) -> BoxFuture<'a, CoreResult<HookOutcome>>
            + Send + Sync + 'static,
    {
        let mut inner = lock_or_recover(&self.inner);
        let order = inner.next_order;
        inner.next_order += 1;
        let typed = TypedHook::<P, F> { hook_name: key.name(), callback, _marker: std::marker::PhantomData };
        let hook: Arc<dyn ErasedHook> = Arc::new(typed);
        match inner.slots.get_mut(key.name()) {
            Some(slot) => {
                slot.ensure_payload_type::<P>(key.name())?;
                slot.entries.push(Entry { priority, order, hook });
            }
            None => {
                let entries = vec![Entry { priority, order, hook }];
                inner.slots.insert(
                    key.name(),
                    Slot { type_id: TypeId::of::<P>(), type_name: type_name::<P>(), entries },
                );
            }
        }
        Ok(())
    }
    /// Atomically checks for a registered handler under `key.name()` (`CORE-API-05`).
    /// This name-based query is conservative across payload types and does not invoke
    /// handlers or reserve the result against later registration.
    pub fn has_handlers<P: Send + 'static>(&self, key: &HookKey<P>) -> bool {
        let inner = lock_or_recover(&self.inner);
        inner.slots.contains_key(key.name())
    }
    /// Runs every hook registered under `key` against the in-flight payload (`CORE-ACC-02`).
    pub async fn trigger<P: Send + 'static>(
        &self,
        key: &HookKey<P>,
        scope: &Scope,
        payload: &mut P,
    ) -> CoreResult<HookOutcome> {
        let hooks = {
            let inner = lock_or_recover(&self.inner);
            let slot = match inner.slots.get(key.name()) {
                None => return Ok(HookOutcome::Continue),
                Some(slot) => slot,
            };
            slot.ensure_payload_type::<P>(key.name())?;
            let mut hooks = slot
                .entries
                .iter()
                .map(|entry| (entry.priority, entry.order, Arc::clone(&entry.hook)))
                .collect::<Vec<_>>();
            hooks.sort_by_key(|(priority, order, _)| (*priority, *order));
            hooks
        };
        for (_, _, hook) in hooks {
            let erased_payload: &mut dyn Any = &mut *payload;
            match key.error_policy() {
                HookErrorPolicy::FailFast => match hook.call(scope, erased_payload).await {
                    Ok(HookOutcome::Continue) => {}
                    Ok(HookOutcome::ShortCircuit) => return Ok(HookOutcome::ShortCircuit),
                    Err(source) => {
                        return Err(CoreError::HookExecutionFailed {
                            hook: key.name().to_string(),
                            source: Box::new(source),
                        })
                    }
                },
                HookErrorPolicy::IsolateAndLog => {
                    // Zero-dependency panic isolation around future polling (CORE-API-05).
                    match CatchUnwind::new(hook.call(scope, erased_payload)).await {
                        Ok(Ok(HookOutcome::Continue)) => {}
                        Ok(Ok(HookOutcome::ShortCircuit)) => return Ok(HookOutcome::ShortCircuit),
                        Ok(Err(error)) => {
                            tracing::error!(hook = key.name(), %error, "isolated hook error")
                        }
                        Err(panic) => tracing::error!(
                            hook = key.name(),
                            panic_message = %panic_message(&*panic),
                            "isolated hook panic"
                        ),
                    }
                }
            }
        }
        Ok(HookOutcome::Continue)
    }
}
