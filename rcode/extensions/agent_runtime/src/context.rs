//! Trusted execution bridge for context services (`PROTO-API-14`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use rcode_core::{CoreError, CoreResult, Scope, StateKey};
use rcode_protocol::{keys, AgentId, ContextExecution, ContextManager, ContextRuntime, ContextStatus, LlmRequest, LlmResponse, ModelSpec, NativeCompaction, ProviderRegistry, SessionId, SessionLease, SessionModelConfig, TurnId};
use crate::runtime::{ChildInspectionLease, RuntimeCore, SessionHandle, live_session};
use crate::injection::InjectionQueue;

/// One live agent execution; its weak queue keeps registry entries from extending turn scope life.
pub(crate) struct ActiveScope {
    agent: AgentId,
    queue: Weak<InjectionQueue>,
}

pub(crate) struct ActiveScopes(Mutex<HashMap<SessionId, Vec<ActiveScope>>>);

pub(crate) const ACTIVE_EXECUTIONS: StateKey<Arc<ActiveScopes>> =
    StateKey::new("agent_runtime.context_executions");

impl ActiveScopes {
    pub(crate) fn new() -> Self { Self(Mutex::new(HashMap::new())) }

    pub(crate) fn register(&self, session: &SessionId, agent: &AgentId, queue: Weak<InjectionQueue>) {
        let mut entries = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let sessions = entries.entry(session.clone()).or_default();
        sessions.retain(|entry| entry.queue.upgrade().is_some_and(|queue| queue.is_open()));
        sessions.push(ActiveScope { agent: agent.clone(), queue });
    }

    pub(crate) fn find(&self, session: &SessionId, agent: &AgentId, turn: Option<&TurnId>) -> Option<(AgentId, TurnId, Scope, Arc<dyn SessionLease>)> {
        let mut entries = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let sessions = entries.get_mut(session)?;
        sessions.retain(|entry| entry.queue.upgrade().is_some_and(|queue| queue.is_open()));
        sessions.iter().rev().find_map(|entry| {
            if &entry.agent != agent { return None; }
            let queue = entry.queue.upgrade()?;
            let scope = queue.scope();
            if scope.cancellation().is_cancelled() { return None; }
            let state = scope.get_inherited(&keys::TURN_STATE).ok().flatten()?;
            let lease = scope.get_inherited(&crate::runtime_state::RUNTIME_SESSION_LEASE).ok().flatten()?;
            if lease.session_id() != session || turn.is_some_and(|value| value != &state.turn_id) { return None; }
            Some((entry.agent.clone(), state.turn_id, scope.clone(), lease))
        })
    }
}

const ACTIVE_STATUS: StateKey<(TurnId, ContextStatus)> = StateKey::new("agent_runtime.context_status");

#[derive(Clone)]
struct FrontendBinding {
    runtime: Weak<RuntimeCore>,
    scope_id: rcode_core::ScopeId,
}

const FRONTEND_BINDING: StateKey<FrontendBinding> = StateKey::new("agent_runtime.context_frontend_binding");

pub(crate) fn publish_status(scope: &Scope, agent: &AgentId, status: ContextStatus) {
    let Some(runtime) = scope.service::<RuntimeContext>().and_then(|bridge| bridge.0.upgrade()) else { return };
    let Ok(Some(meta)) = scope.get_inherited(&keys::SESSION_META) else { return };
    let Ok(Some(turn)) = scope.get_inherited(&keys::TURN_STATE) else { return };
    let Some(handle) = live_session(&runtime, &meta.session_id) else { return };
    if &handle.agent_id == agent {
        handle.agent_scope.set_local(&ACTIVE_STATUS, (turn.turn_id, status));
        runtime.wake_producers();
    }
}

struct CancellationLink(tokio::task::JoinHandle<()>);

impl Drop for CancellationLink {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn link_cancellation(caller: &Scope, agent: &Scope) -> (Scope, CancellationLink) {
    let execution = agent.fork_pinned();
    if caller.cancellation().is_cancelled() {
        execution.cancel();
    }
    let target = execution.clone();
    let caller_cancel = caller.cancellation().clone();
    let task = tokio::spawn(async move {
        tokio::select! {
            _ = caller_cancel.cancelled() => target.cancel(),
            _ = target.cancellation().cancelled() => {}
        }
    });
    (execution, CancellationLink(task))
}

pub(crate) type ReplayValidator =
    dyn Fn(&LlmRequest, &rcode_protocol::ContextProjection) -> CoreResult<()> + Send + Sync;
pub(crate) type NativeRequestPreparer =
    dyn Fn(&Scope, &LlmRequest, &ModelSpec) -> CoreResult<(Scope, LlmRequest)> + Send + Sync;


struct NativeAttempt {
    target: ModelSpec,
    provider: Arc<dyn rcode_protocol::LlmProvider>,
    admission: Arc<rcode_protocol::ProviderAdmission>,
}


pub(crate) struct TurnContextExecution {
    scope: Scope,
    lease: Arc<dyn SessionLease>,
    agent: AgentId,
    inspection: Option<ChildInspectionLease>,
    native_attempt: Option<NativeAttempt>,
    replay_validator: Option<Arc<ReplayValidator>>,
    native_preparer: Option<Arc<NativeRequestPreparer>>,
    _cancellation_link: Option<CancellationLink>,
}

impl TurnContextExecution {
    pub(crate) fn new(scope: Scope, lease: Arc<dyn SessionLease>, agent: AgentId) -> Self {
        Self { scope, lease, agent, inspection: None, native_attempt: None, replay_validator: None, native_preparer: None, _cancellation_link: None }
    }

    pub(crate) fn with_native_attempt(
        &self,
        target: ModelSpec,
        provider: Arc<dyn rcode_protocol::LlmProvider>,
        admission: Arc<rcode_protocol::ProviderAdmission>,
    ) -> Self {
        let mut execution = Self::new(self.scope.clone(), Arc::clone(&self.lease), self.agent.clone());
        execution.native_attempt = Some(NativeAttempt { target, provider, admission });
        execution
    }

    pub(crate) fn with_replay_callbacks(
        &mut self,
        validator: Arc<ReplayValidator>,
        preparer: Arc<NativeRequestPreparer>,
    ) {
        self.replay_validator = Some(validator);
        self.native_preparer = Some(preparer);
    }

    fn validate_target(target: &ModelSpec, request: &LlmRequest) -> CoreResult<()> {
        if request.provider != target.provider || request.model != target.model {
            return Err(CoreError::Config("context side call must target the selected physical model".into()));
        }
        Ok(())
    }

    fn provider(&self, target: &ModelSpec, request: &LlmRequest) -> CoreResult<Arc<dyn rcode_protocol::LlmProvider>> {
        Self::validate_target(target, request)?;
        let registry = self.scope.require_service::<ProviderRegistry>()?;
        let admission = registry.capture_owners(&target.provider, &target.provider)
            .ok_or_else(|| CoreError::Config("context side-call provider is unavailable".into()))?;
        registry.admit(&admission)
            .ok_or_else(|| CoreError::Config("context side-call provider is unavailable".into()))
    }
}

#[async_trait::async_trait]
impl ContextExecution for TurnContextExecution {
    fn scope(&self) -> &Scope { &self.scope }
    fn lease(&self) -> &dyn SessionLease { self.lease.as_ref() }
    fn agent_id(&self) -> &AgentId { &self.agent }

    fn resolve_models(&self, selection: Option<&str>) -> CoreResult<Vec<ModelSpec>> {
        let meta = self.scope.get_inherited(&keys::SESSION_META)?
            .ok_or_else(|| CoreError::Config("context session scope is missing".into()))?;
        if let Some(selection) = selection {
            if selection.starts_with('@') {
                return crate::config_bindings::session_model_presets(&meta)?.resolve(selection);
            }
            return Ok(vec![ModelSpec::parse(selection)?]);
        }
        let models = SessionModelConfig::from_metadata(&meta.metadata)?;
        let primary = models.primary.ok_or_else(|| CoreError::Config("context session has no selected model".into()))?;
        Ok(std::iter::once(primary).chain(models.fallbacks).collect())
    }

    async fn summarize(&self, target: &ModelSpec, request: &LlmRequest) -> CoreResult<LlmResponse> {
        if !request.tools.is_empty() {
            return Err(CoreError::Config("context summary requests cannot include tools".into()));
        }
        let provider = self.provider(target, request)?;
        tokio::select! {
            biased;
            _ = self.scope.cancellation().cancelled() => Err(CoreError::Cancelled),
            result = provider.complete(&self.scope, request) => result,
        }
    }

    async fn compact_native(&self, target: &ModelSpec, request: &LlmRequest) -> CoreResult<Option<NativeCompaction>> {
        Self::validate_target(target, request)?;
        let Some(attempt) = self.native_attempt.as_ref() else {
            return Ok(None);
        };
        if &attempt.target != target || attempt.admission.physical_id() != target.provider.as_str() {
            return Err(CoreError::Config("native compaction target does not match the captured attempt".into()));
        }
        let provider = &attempt.provider;
        let Some(capability) = provider.native_continuation() else {
            return Ok(None);
        };
        let preparer = self.native_preparer.as_ref()
            .ok_or_else(|| CoreError::Config("trusted native replay preparation is unavailable".into()))?;
        let (invocation_scope, prepared_request) = preparer(&self.scope, request, target)?;
        if !invocation_scope.lineage().contains(&self.scope.id()) {
            return Err(CoreError::Config("native replay scope does not descend from the execution scope".into()));
        }
        Self::validate_target(target, &prepared_request)?;
        if let Some(raw) = prepared_request.extra.get(rcode_protocol::NATIVE_COMPACTION_KEY) {
            let native: NativeCompaction = serde_json::from_value(raw.clone())
                .map_err(|_| CoreError::Config("native side call carries an invalid prior layer".into()))?;
            let binding = invocation_scope.service::<rcode_protocol::NativeCompactionBinding>()
                .ok_or_else(|| CoreError::Config("native side call prior layer is not attested".into()))?;
            if binding.0 != native {
                return Err(CoreError::Config("native side call prior layer attestation does not match".into()));
            }
        }
        let registry = self.scope.require_service::<ProviderRegistry>()?;
        let admitted = registry.admit_pinned(&attempt.admission)
            .ok_or_else(|| CoreError::Config("native compaction provider is no longer available".into()))?;
        if !Arc::ptr_eq(&admitted, provider) {
            return Err(CoreError::Config("native compaction provider does not match the captured attempt".into()));
        }
        let compaction = tokio::select! {
            biased;
            _ = self.scope.cancellation().cancelled() => Err(CoreError::Cancelled),
            result = provider.compact_native(&invocation_scope, &prepared_request) => result,
        }?;
        if let Some(compaction) = compaction {
            if compaction.version != 1
                || compaction.provider != target.provider
                || compaction.model != target.model
                || compaction.dialect != capability.dialect
                || compaction.scope != capability.scope
            {
                return Err(CoreError::Config("provider returned a mismatched native compaction binding".into()));
            }
            return Ok(Some(compaction));
        }
        Ok(None)
    }

    async fn validate_projection(&self, request: &LlmRequest, projection: &rcode_protocol::ContextProjection) -> CoreResult<()> {
        if self.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        if let Some(validator) = self.replay_validator.as_ref() {
            return validator(request, projection);
        }
        if projection.native.is_some() {
            return Err(CoreError::Config("native replay requires an admitted physical attempt".into()));
        }
        rcode_protocol::validate_tool_history(&projection.messages)
            .map_err(|_| CoreError::Config("context projection has incomplete tool history".into()))?;
        if request.extra.contains_key(rcode_protocol::ACCEPTED_REPLY_KEY) {
            return Err(CoreError::Config("unbound projection cannot attest accepted reply proof metadata".into()));
        }
        let mut ids = std::collections::HashSet::new();
        for message in &projection.messages {
            if let Some(id) = message.id.as_ref() {
                if !ids.insert(id.as_str()) {
                    return Err(CoreError::Config("context projection contains duplicate message IDs".into()));
                }
            }
        }
        if projection.messages.iter().any(|message| {
            message.extra.contains_key(rcode_protocol::ACCEPTED_REPLY_KEY)
        }) {
            let authoritative = self.lease.load_messages(&self.agent).await?;
            for message in &projection.messages {
                let Some(value) = message.extra.get(rcode_protocol::ACCEPTED_REPLY_KEY) else { continue };
                let Some(id) = message.id.as_ref().filter(|id| !id.as_str().is_empty()) else {
                    return Err(CoreError::Config("unbound projection proof lacks a stable message ID".into()));
                };
                let canonical = authoritative.iter().find(|candidate| {
                    candidate.id.as_ref() == Some(id) && candidate.role == message.role
                });
                if canonical.and_then(|candidate| candidate.extra.get(rcode_protocol::ACCEPTED_REPLY_KEY)) != Some(value) {
                    return Err(CoreError::Config("unbound projection accepted reply proof does not match canonical history".into()));
                }
            }
        }
        Ok(())
    }

    async fn close(self: Box<Self>) -> CoreResult<()> {
        match self.inspection {
            Some(inspection) => inspection.finish(Ok(())).await,
            None => Ok(()),
        }
    }
}

pub(crate) struct RuntimeContext(pub(crate) Weak<RuntimeCore>);

impl RuntimeContext {
    fn bind_frontend_scope(&self, authority: &Scope, request: &Scope) -> CoreResult<()> {
        let runtime = self.0.upgrade().ok_or(CoreError::Cancelled)?;
        if authority.id() != runtime.root.id()
            || !request.lineage().contains(&runtime.root.id())
            || request.get_inherited(&keys::AGENT_CONTEXT)?.is_some()
        {
            return Err(CoreError::Config("frontend context scope is not authorized".into()));
        }
        request.set_local(&FRONTEND_BINDING, FrontendBinding {
            runtime: Arc::downgrade(&runtime),
            scope_id: request.id(),
        });
        Ok(())
    }

    fn authorize(&self, runtime: &RuntimeCore, scope: &Scope, session_id: &SessionId, agent_id: &AgentId) -> CoreResult<Scope> {
        let handle = live_session(runtime, session_id)
            .ok_or_else(|| CoreError::Config("context session is not live".into()))?;
        Ok(match scope.get_inherited(&keys::AGENT_CONTEXT)? {
            Some(agent) if &agent.session_id == session_id && &agent.agent_id == agent_id => {
                if scope.id() != handle.agent_scope.id() {
                    let turn = scope.get_inherited(&keys::TURN_STATE)?
                        .filter(|turn| &turn.session_id == session_id && &turn.agent_id == agent_id)
                        .ok_or_else(|| CoreError::Config("context turn scope is not active".into()))?;
                    let lease = scope.get_inherited(&crate::runtime_state::RUNTIME_SESSION_LEASE)?
                        .ok_or_else(|| CoreError::Config("context turn lease is missing".into()))?;
                    let registry = runtime.root.get_inherited(&ACTIVE_EXECUTIONS)?
                        .ok_or_else(|| CoreError::Config("context execution registry is unavailable".into()))?;
                    let (_, _, execution_scope, active_lease) = registry.find(session_id, agent_id, Some(&turn.turn_id))
                        .ok_or_else(|| CoreError::Config("context turn is no longer active".into()))?;
                    if !scope.lineage().contains(&execution_scope.id()) || !Arc::ptr_eq(&lease, &active_lease) {
                        return Err(CoreError::Config("context scope is not part of the active execution".into()));
                    }
                }
                scope.clone()
            }
            Some(_) => return Err(CoreError::Config("context scope does not match the requested agent".into())),
            None if &handle.agent_id == agent_id && (
                scope.id() == runtime.root.id()
                || scope.get_local(&FRONTEND_BINDING)?.is_some_and(|binding| {
                    binding.scope_id == scope.id()
                        && binding.runtime.upgrade().is_some_and(|owner| std::ptr::eq(owner.as_ref(), runtime))
                })
            ) => handle.agent_scope.clone(),
            None => return Err(CoreError::Config("context agent is not authorized".into())),
        })
    }
}

/// Authorizes one VFS identity without reacquiring the active turn's lease.
pub(crate) fn authorizes_root(handle: &SessionHandle, agent: &AgentId) -> bool {
    &handle.agent_id == agent
}

#[async_trait::async_trait]
impl ContextRuntime for RuntimeContext {
    fn bind_frontend(&self, authority: &Scope, request: &Scope) -> CoreResult<()> {
        self.bind_frontend_scope(authority, request)
    }

    async fn open(&self, scope: &Scope, session_id: &SessionId, agent_id: &AgentId) -> CoreResult<Box<dyn ContextExecution>> {
        if scope.cancellation().is_cancelled() { return Err(CoreError::Cancelled); }
        let runtime = self.0.upgrade().ok_or(CoreError::Cancelled)?;
        let actual_scope = self.authorize(&runtime, scope, session_id, agent_id)?;
        let handle = live_session(&runtime, session_id).ok_or(CoreError::Config("context session is not live".into()))?;
        if let Some(turn) = scope.get_inherited(&keys::TURN_STATE)? {
            if &turn.session_id != session_id || &turn.agent_id != agent_id {
                return Err(CoreError::Config("context turn scope does not match the requested agent".into()));
            }
            let scoped_lease = scope.get_inherited(&crate::runtime_state::RUNTIME_SESSION_LEASE)?
                .ok_or_else(|| CoreError::Config("context turn lease is missing".into()))?;
            let registry = runtime.root.get_inherited(&ACTIVE_EXECUTIONS)?
                .ok_or_else(|| CoreError::Config("context execution registry is unavailable".into()))?;
            let (_, _, _, lease) = registry.find(session_id, agent_id, Some(&turn.turn_id))
                .ok_or_else(|| CoreError::Config("context turn is no longer active".into()))?;
            if !Arc::ptr_eq(&lease, &scoped_lease) {
                return Err(CoreError::Config("context turn lease does not match the active execution".into()));
            }
            let inspection = runtime.borrow_context_lease(&handle, scope, &lease).await?;
            return Ok(Box::new(TurnContextExecution {
                scope: actual_scope, lease: inspection.lease.clone(), agent: agent_id.clone(), inspection: Some(inspection), native_attempt: None, replay_validator: None, native_preparer: None, _cancellation_link: None,
            }));
        }
        let inspection = tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            result = runtime.acquire_standalone_lease(&handle) => result?,
        };
        let (actual_scope, link) = link_cancellation(scope, &actual_scope);
        Ok(Box::new(TurnContextExecution {
            scope: actual_scope, lease: inspection.lease.clone(), agent: agent_id.clone(), inspection: Some(inspection), native_attempt: None, replay_validator: None, native_preparer: None, _cancellation_link: Some(link),
        }))
    }

    async fn status(&self, scope: &Scope, session_id: &SessionId, agent_id: &AgentId) -> CoreResult<ContextStatus> {
        let manager = scope.require_service::<dyn ContextManager>()?;
        let runtime = self.0.upgrade().ok_or(CoreError::Cancelled)?;
        let mut wakeup = runtime.producer_wakeup.subscribe();
        loop {
            if scope.cancellation().is_cancelled() { return Err(CoreError::Cancelled); }
            let _ = *wakeup.borrow_and_update();
            let handle = live_session(&runtime, session_id).ok_or(CoreError::Cancelled)?;
            let actual_scope = self.authorize(&runtime, scope, session_id, agent_id)?;
            if !live_session(&runtime, session_id).is_some_and(|current| Arc::ptr_eq(&current, &handle)) {
                continue;
            }
            let active_lease = {
                let activity = crate::util::lock_or_recover(&handle.activity);
                if authorizes_root(&handle, agent_id) {
                    if let Some((turn, status)) = handle.agent_scope.get_local(&ACTIVE_STATUS)? {
                        if activity.current_turn_id.as_ref() == Some(&turn) {
                            return Ok(status);
                        }
                    }
                    activity.turn_lease.clone()
                } else {
                    None
                }
            };
            if let Some(lease) = active_lease {
                let inspection = match runtime.borrow_context_lease(&handle, scope, &lease).await {
                    Ok(inspection) => inspection,
                    Err(error) => {
                        let current = crate::util::lock_or_recover(&handle.activity).turn_lease.clone();
                        if current.as_ref().is_some_and(|current| Arc::ptr_eq(current, &lease)) {
                            return Err(error);
                        }
                        continue;
                    }
                };
                let execution = TurnContextExecution {
                    scope: actual_scope.clone(), lease: inspection.lease.clone(), agent: agent_id.clone(), inspection: Some(inspection), native_attempt: None, replay_validator: None, native_preparer: None, _cancellation_link: None,
                };
                let result = tokio::select! {
                    biased;
                    _ = scope.cancellation().cancelled() => Err(CoreError::Cancelled),
                    result = manager.status(&execution) => result,
                };
                let close = Box::new(execution).close().await;
                return match (result, close) {
                    (Err(error), _) | (Ok(_), Err(error)) => Err(error),
                    (Ok(status), Ok(())) => Ok(status),
                };
            }
            tokio::select! {
                biased;
                _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
                changed = wakeup.changed() => {
                    changed.map_err(|_| CoreError::Cancelled)?;
                }
                execution = self.open(scope, session_id, agent_id) => {
                    let execution = execution?;
                    let result = manager.status(execution.as_ref()).await;
                    let close = execution.close().await;
                    return match (result, close) {
                        (Err(error), _) | (Ok(_), Err(error)) => Err(error),
                        (Ok(status), Ok(())) => Ok(status),
                    };
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::InMemorySessionStore;
    use rcode_protocol::{SessionMeta, SessionStore};

    struct NativeCallCounter(Arc<std::sync::atomic::AtomicUsize>, bool);

    #[async_trait::async_trait]
    impl rcode_protocol::LlmProvider for NativeCallCounter {
        fn id(&self) -> &str { "p" }
        fn native_continuation(&self) -> Option<rcode_protocol::NativeContinuationCapability> {
            self.1.then(|| rcode_protocol::NativeContinuationCapability {
                dialect: rcode_protocol::NativeContinuationDialect::OpenaiResponses,
                scope: "native-test".into(),
            })
        }
        async fn complete(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmResponse> {
            Err(CoreError::Config("unexpected summary call".into()))
        }
        async fn stream(&self, _: &Scope, _: &LlmRequest) -> CoreResult<rcode_protocol::LlmEventStream> {
            Err(CoreError::Config("unexpected stream call".into()))
        }
        async fn compact_native(&self, _: &Scope, _: &LlmRequest) -> CoreResult<Option<NativeCompaction>> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(None)
        }
    }

    #[tokio::test]
    async fn ctx_acc_03_native_sidecall_keeps_admitted_provider_across_replacement() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let root = Scope::new_root(Default::default());
        let registry = Arc::new(ProviderRegistry::new(&root));
        root.register_service::<ProviderRegistry>(registry.clone()).unwrap();
        let owner = registry.claim_owner("native-test", rcode_protocol::ProviderDeclaration::physical(
            |_| Ok(vec![("p".into(), "p".into())]),
        )).unwrap();
        root.config_store().freeze_startup().unwrap();
        registry.publish_initial().unwrap();
        let old_calls = Arc::new(AtomicUsize::new(0));
        let new_calls = Arc::new(AtomicUsize::new(0));
        let old: Arc<dyn rcode_protocol::LlmProvider> = Arc::new(NativeCallCounter(old_calls.clone(), true));
        let new: Arc<dyn rcode_protocol::LlmProvider> = Arc::new(NativeCallCounter(new_calls.clone(), true));
        owner.replace_all(registry.generation(), vec![old.clone()]).unwrap();
        let admission = Arc::new(registry.capture_owners("p", "p").unwrap());
        owner.replace_all(registry.generation(), vec![new]).unwrap();

        let store = InMemorySessionStore::new();
        let session = SessionId::new("native-binding");
        store.create_session(SessionMeta {
            session_id: session.clone(), title: None, directory: None, created_at_ms: 1,
            tags: Vec::new(), metadata: Default::default(), extra: Default::default(),
        }).await.unwrap();
        let lease = store.lease_session(&session).await.unwrap();
        let target = ModelSpec::parse("p/model:default").unwrap();
        let request = LlmRequest {
            provider: "p".into(), model: "model".into(), system_prompt: None, messages: Vec::new(),
            tools: Vec::new(), temperature: None, max_tokens: None, timeout_ms: None,
            streaming_timeout_ms: None, max_retries: None, thinking_level: None, extra: Default::default(),
        };
        let unbound = TurnContextExecution::new(root.clone(), lease.clone(), AgentId::new("native-binding.agent-0"));
        assert!(unbound.compact_native(&target, &request).await.unwrap().is_none());
        assert_eq!(old_calls.load(Ordering::SeqCst), 0);
        assert_eq!(new_calls.load(Ordering::SeqCst), 0);
        let mut execution = TurnContextExecution::new(root, lease.clone(), AgentId::new("native-binding.agent-0"))
            .with_native_attempt(target.clone(), old, admission);
        execution.with_replay_callbacks(
            Arc::new(|_, _| Ok(())),
            Arc::new(|scope: &Scope, request: &LlmRequest, _: &ModelSpec| Ok((scope.fork(), request.clone()))),
        );
        assert!(execution.compact_native(&target, &request).await.unwrap().is_none());
        assert_eq!(old_calls.load(Ordering::SeqCst), 1);
        assert_eq!(new_calls.load(Ordering::SeqCst), 0);
        let mut prior_request = request.clone();
        prior_request.extra.insert(rcode_protocol::NATIVE_COMPACTION_KEY.into(), serde_json::to_value(NativeCompaction {
            version: 1, provider: "p".into(), model: "model".into(),
            dialect: rcode_protocol::NativeContinuationDialect::OpenaiResponses,
            scope: "native-test".into(), source_prefix: "0".repeat(64),
            payload: serde_json::json!([]),
        }).unwrap());
        assert!(execution.compact_native(&target, &prior_request).await.is_err());
        assert_eq!(old_calls.load(Ordering::SeqCst), 1);
        owner.replace_all(registry.generation(), Vec::new()).unwrap();
        assert!(execution.compact_native(&target, &request).await.is_err());
        assert_eq!(old_calls.load(Ordering::SeqCst), 1);
        let unsupported_calls = Arc::new(AtomicUsize::new(0));
        let unsupported: Arc<dyn rcode_protocol::LlmProvider> = Arc::new(NativeCallCounter(unsupported_calls.clone(), false));
        owner.replace_all(registry.generation(), vec![unsupported.clone()]).unwrap();
        let admission = Arc::new(registry.capture_owners("p", "p").unwrap());
        let unsupported_execution = execution.with_native_attempt(target.clone(), unsupported, admission);
        assert!(unsupported_execution.compact_native(&target, &request).await.unwrap().is_none());
        assert_eq!(unsupported_calls.load(Ordering::SeqCst), 0);
        lease.release().await.unwrap();
    }

    struct TestManager;

    #[async_trait::async_trait]
    impl ContextManager for TestManager {
        fn normalize_images(&self, _: &[rcode_protocol::ImageInput]) -> CoreResult<Vec<rcode_protocol::ImageAttachment>> {
            Ok(Vec::new())
        }
        async fn status(&self, _: &dyn ContextExecution) -> CoreResult<ContextStatus> {
            Ok(ContextStatus { observation: None, used_tokens: Some(7), input_budget: None })
        }
        async fn before_dispatch(&self, _: &dyn ContextExecution, request: &LlmRequest, _: &ModelSpec, _: Option<u64>) -> CoreResult<rcode_protocol::ContextProjection> {
            Ok(rcode_protocol::ContextProjection { messages: request.messages.clone(), native: None })
        }
        async fn after_response(&self, _: &dyn ContextExecution, _: &ModelSpec, _: Option<u64>, _: &LlmResponse) -> CoreResult<()> { Ok(()) }
        async fn on_overflow(&self, _: &dyn ContextExecution, _: &LlmRequest, _: &ModelSpec, _: Option<u64>) -> CoreResult<Option<rcode_protocol::ContextProjection>> { Ok(None) }
    }

    #[tokio::test]
    async fn ctx_acc_02_status_rechecks_when_turn_lease_becomes_active() {
        use rcode_core::Extension;
        use rcode_protocol::{OperationContext, OperationIdIssuer, SessionController};

        let root = Scope::new_root(Default::default());
        root.register_service::<dyn ContextManager>(Arc::new(TestManager)).unwrap();
        let extension = crate::AgentRuntimeExtension::new();
        extension.init(&root).await.unwrap();
        root.config_store().freeze_startup().unwrap();
        extension.post_init(&root).await.unwrap();
        let controller = root.require_service::<dyn SessionController>().unwrap();
        let session = controller.create_session(
            OperationContext::new(OperationIdIssuer::new().issue().unwrap()), None, Vec::new(), Default::default(), None, None,
        ).await.unwrap().outcome;
        let agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let bridge = root.require_service::<RuntimeContext>().unwrap();
        let runtime = bridge.0.upgrade().unwrap();
        let handle = live_session(&runtime, &session.session_id).unwrap();
        let turn = TurnId::new("status-transition");
        runtime.prepare_worker_turn(&handle, &turn);
        let waiting = {
            let bridge = bridge.clone();
            let root = root.clone();
            let session_id = session.session_id.clone();
            tokio::spawn(async move { bridge.status(&root, &session_id, &agent).await })
        };
        tokio::task::yield_now().await;
        let lease = runtime.resolve_store().lease_session(&session.session_id).await.unwrap();
        runtime.set_worker_turn_lease(&handle, &turn, Some(lease.clone()));
        let status = tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await.expect("active status must not wait for turn completion").unwrap().unwrap();
        assert_eq!(status.used_tokens, Some(7));
        runtime.set_worker_turn_lease(&handle, &turn, None);
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn ctx_api_01_turn_execution_close_keeps_owner_lease() {
        let store = InMemorySessionStore::new();
        let id = SessionId::new("context-lease");
        store.create_session(SessionMeta {
            session_id: id.clone(), title: None, directory: None, created_at_ms: 1,
            tags: Vec::new(), metadata: Default::default(), extra: Default::default(),
        }).await.unwrap();
        let lease = store.lease_session(&id).await.unwrap();
        let execution = TurnContextExecution::new(
            Scope::new_root(Default::default()), lease.clone(), AgentId::new("context-lease.agent-0"),
        );
        let execution: Box<dyn ContextExecution> = Box::new(execution);
        execution.close().await.unwrap();
        assert!(lease.load_messages(&AgentId::new("context-lease.agent-0")).await.is_ok());
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn ctx_api_01_model_resolution_returns_primary_then_fallbacks() {
        let mut transport = serde_json::Map::new();
        transport.insert(
            "agent_runtime.model_presets".to_string(),
            serde_json::json!({"summary": ["p/a:default", "p/b:high"]}),
        );
        let meta = SessionMeta {
            session_id: SessionId::new("context-models"),
            title: None, directory: None, created_at_ms: 1, tags: Vec::new(),
            metadata: std::collections::BTreeMap::from([
                ("model".into(), "p/main:default".into()),
                ("model_fallbacks".into(), "p/backup:high".into()),
            ]),
            extra: serde_json::Map::from_iter([(
                rcode_protocol::session_metadata_keys::SESSION_SETTINGS.to_string(),
                serde_json::Value::Object(transport),
            )]),
        };
        let store = InMemorySessionStore::new();
        store.create_session(meta.clone()).await.unwrap();
        let lease = store.lease_session(&meta.session_id).await.unwrap();
        let scope = Scope::new_root(Default::default());
        scope.set_local(&keys::SESSION_META, meta);
        let execution = TurnContextExecution::new(scope, lease.clone(), AgentId::new("context-models.agent-0"));
        let defaults = execution.resolve_models(None).unwrap();
        assert_eq!(defaults.iter().map(ToString::to_string).collect::<Vec<_>>(), vec!["p/main:default", "p/backup:high"]);
        let preset = execution.resolve_models(Some("@summary")).unwrap();
        assert_eq!(preset.iter().map(ToString::to_string).collect::<Vec<_>>(), vec!["p/a:default", "p/b:high"]);
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn ctx_acc_01_frontend_binding_is_exact_and_cancelled_wait_is_released() {
        use rcode_core::Extension;
        use rcode_protocol::{OperationContext, OperationIdIssuer, SessionController};

        let root = Scope::new_root(Default::default());
        let extension = crate::AgentRuntimeExtension::new();
        extension.init(&root).await.unwrap();
        root.config_store().freeze_startup().unwrap();
        extension.post_init(&root).await.unwrap();
        let issuer = OperationIdIssuer::new();
        let controller = root.require_service::<dyn SessionController>().unwrap();
        let session = controller.create_session(
            OperationContext::new(issuer.issue().unwrap()), None, Vec::new(), Default::default(), None, None,
        ).await.unwrap().outcome;
        let agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let bridge = root.require_service::<RuntimeContext>().unwrap();
        let runtime = bridge.0.upgrade().unwrap();
        let request = root.fork();
        let sibling = root.fork();
        let descendant = request.fork();
        assert!(bridge.bind_frontend(&root, &request).is_ok());
        assert!(bridge.authorize(&runtime, &request, &session.session_id, &agent).is_ok());
        assert!(bridge.authorize(&runtime, &sibling, &session.session_id, &agent).is_err());
        assert!(bridge.authorize(&runtime, &descendant, &session.session_id, &agent).is_err());
        assert!(bridge.bind_frontend(&sibling, &sibling).is_err());
        assert!(bridge.bind_frontend(&root, &Scope::new_root(Default::default())).is_err());
        let forged = root.fork();
        let handle = live_session(&runtime, &session.session_id).unwrap();
        let agent_context = handle.agent_scope.get_inherited(&keys::AGENT_CONTEXT).unwrap().unwrap();
        forged.set_local(&keys::AGENT_CONTEXT, agent_context);
        assert!(bridge.authorize(&runtime, &forged, &session.session_id, &agent).is_err());

        let held = runtime.resolve_store().lease_session(&session.session_id).await.unwrap();
        let waiting = {
            let bridge = bridge.clone();
            let request = request.clone();
            let session_id = session.session_id.clone();
            let agent = agent.clone();
            tokio::spawn(async move { bridge.open(&request, &session_id, &agent).await })
        };
        tokio::task::yield_now().await;
        request.cancel();
        assert!(matches!(waiting.await.unwrap(), Err(CoreError::Cancelled)));
        held.release().await.unwrap();
        let next = root.fork();
        bridge.bind_frontend(&root, &next).unwrap();
        let execution = bridge.open(&next, &session.session_id, &agent).await.unwrap();
        next.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(1), execution.scope().cancellation().cancelled())
            .await.expect("frontend cancellation reaches context execution");
        execution.close().await.unwrap();
    }

    #[tokio::test]
    async fn ctx_acc_04_unbound_projection_rejects_native_and_duplicate_ids() {
        let scope = Scope::new_root(Default::default());
        let store = InMemorySessionStore::new();
        let session = SessionId::new("projection-check");
        store.create_session(SessionMeta {
            session_id: session.clone(), title: None, directory: None, created_at_ms: 1,
            tags: Vec::new(), metadata: Default::default(), extra: Default::default(),
        }).await.unwrap();
        let lease = store.lease_session(&session).await.unwrap();
        let execution = TurnContextExecution::new(scope, lease.clone(), AgentId::new("ctx.agent-0"));
        let request = LlmRequest {
            provider: "p".into(), model: "m".into(), system_prompt: None, messages: Vec::new(),
            tools: Vec::new(), temperature: None, max_tokens: None, timeout_ms: None,
            streaming_timeout_ms: None, max_retries: None, thinking_level: None, extra: Default::default(),
        };
        let native = NativeCompaction {
            version: 1, provider: "p".into(), model: "m".into(),
            dialect: rcode_protocol::NativeContinuationDialect::OpenaiResponses,
            scope: "test".into(), source_prefix: "0".repeat(64),
            payload: serde_json::json!({"items": []}),
        };
        let rejected = rcode_protocol::ContextProjection { messages: Vec::new(), native: Some(native) };
        assert!(execution.validate_projection(&request, &rejected).await.is_err());
        let message = rcode_protocol::DialogMessage {
            id: Some(rcode_protocol::MessageId::new("duplicate")),
            role: rcode_protocol::Role::User, content: "one".into(),
            tool_calls: Vec::new(), tool_call_id: None, timestamp_ms: 1, extra: Default::default(),
        };
        let duplicate = rcode_protocol::ContextProjection { messages: vec![message.clone(), message.clone()], native: None };
        assert!(execution.validate_projection(&request, &duplicate).await.is_err());
        let mut accepted_message = message.clone();
        accepted_message.id = Some(rcode_protocol::MessageId::new("accepted"));
        accepted_message.extra.insert(rcode_protocol::ACCEPTED_REPLY_KEY.into(), serde_json::json!({}));
        let accepted = rcode_protocol::ContextProjection { messages: vec![accepted_message], native: None };
        assert!(execution.validate_projection(&request, &accepted).await.is_err());
        let mut accepted_request = request.clone();
        accepted_request.extra.insert(rcode_protocol::ACCEPTED_REPLY_KEY.into(), serde_json::json!({}));
        let empty = rcode_protocol::ContextProjection { messages: Vec::new(), native: None };
        assert!(execution.validate_projection(&accepted_request, &empty).await.is_err());
        lease.release().await.unwrap();
    }

    async fn canonical_proof_fixture(
        name: &str,
    ) -> (Arc<dyn SessionLease>, AgentId, Vec<rcode_protocol::DialogMessage>, LlmRequest) {
        let store = InMemorySessionStore::new();
        let session = SessionId::new(name);
        store.create_session(SessionMeta {
            session_id: session.clone(), title: None, directory: None, created_at_ms: 1,
            tags: Vec::new(), metadata: Default::default(), extra: Default::default(),
        }).await.unwrap();
        let lease = store.lease_session(&session).await.unwrap();
        let agent = AgentId::new(format!("{name}.agent-0"));
        let mut input = rcode_protocol::DialogMessage::user("question", 1);
        input.id = Some(rcode_protocol::MessageId::new("proof-input"));
        let mut reply = rcode_protocol::DialogMessage::assistant("answer", Vec::new(), 2);
        reply.id = Some(rcode_protocol::MessageId::new("proof-reply"));
        rcode_protocol::AcceptedReplyProof::new(
            session, agent.clone(), reply.id.clone().unwrap(), input.id.clone().unwrap(),
        ).write_to_message(&mut reply).unwrap();
        let mut plain = rcode_protocol::DialogMessage::assistant("plain", Vec::new(), 3);
        plain.id = Some(rcode_protocol::MessageId::new("proof-plain"));
        for message in [&input, &reply, &plain] {
            lease.append_message(&agent, message.clone()).await.unwrap();
        }
        let request = LlmRequest {
            provider: "p".into(), model: "m".into(), system_prompt: None, messages: Vec::new(),
            tools: Vec::new(), temperature: None, max_tokens: None, timeout_ms: None,
            streaming_timeout_ms: None, max_retries: None, thinking_level: None, extra: Default::default(),
        };
        (lease, agent, vec![input, reply, plain], request)
    }

    #[tokio::test]
    async fn ctx_acc_04_unbound_projection_keeps_unchanged_canonical_proof() {
        let (lease, agent, canonical, request) = canonical_proof_fixture("proof-keep").await;
        let execution = TurnContextExecution::new(
            Scope::new_root(Default::default()), lease.clone(), agent,
        );
        assert!(execution.replay_validator.is_none());
        let full = rcode_protocol::ContextProjection { messages: canonical.clone(), native: None };
        assert!(execution.validate_projection(&request, &full).await.is_ok());
        let retained = rcode_protocol::ContextProjection {
            messages: vec![canonical[0].clone(), canonical[1].clone()],
            native: None,
        };
        assert!(execution.validate_projection(&request, &retained).await.is_ok());
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn ctx_acc_04_unbound_projection_rejects_added_forged_modified_or_duplicate_proof() {
        let (lease, agent, canonical, request) = canonical_proof_fixture("proof-reject").await;
        let execution = TurnContextExecution::new(
            Scope::new_root(Default::default()), lease.clone(), agent,
        );
        let proof_value = canonical[1].extra.get(rcode_protocol::ACCEPTED_REPLY_KEY).unwrap().clone();
        let mut rejected = Vec::new();

        let mut added_to_plain = canonical[2].clone();
        added_to_plain.extra.insert(rcode_protocol::ACCEPTED_REPLY_KEY.into(), proof_value.clone());
        rejected.push(vec![added_to_plain]);

        let mut added_to_derived = canonical[1].clone();
        added_to_derived.id = Some(rcode_protocol::MessageId::new("derived-reply"));
        rejected.push(vec![added_to_derived]);

        let mut missing_id = canonical[1].clone();
        missing_id.id = None;
        rejected.push(vec![missing_id]);

        let mut empty_id = canonical[1].clone();
        empty_id.id = Some(rcode_protocol::MessageId::new(""));
        rejected.push(vec![empty_id]);

        let mut malformed = canonical[1].clone();
        malformed.extra.insert(rcode_protocol::ACCEPTED_REPLY_KEY.into(), serde_json::json!({}));
        rejected.push(vec![malformed]);

        let mut modified = canonical[1].clone();
        let mut modified_value = proof_value.clone();
        modified_value["input_id"] = serde_json::Value::String("other-input".into());
        modified.extra.insert(rcode_protocol::ACCEPTED_REPLY_KEY.into(), modified_value);
        rejected.push(vec![modified]);

        let mut wrong_role = canonical[1].clone();
        wrong_role.role = rcode_protocol::Role::User;
        rejected.push(vec![wrong_role]);

        rejected.push(vec![canonical[1].clone(), canonical[1].clone()]);

        for messages in rejected {
            let projection = rcode_protocol::ContextProjection { messages, native: None };
            assert!(execution.validate_projection(&request, &projection).await.is_err());
        }
        lease.release().await.unwrap();
    }
}
