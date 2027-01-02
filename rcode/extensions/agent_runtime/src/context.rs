//! Trusted execution bridge for context services (`PROTO-API-14`).

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use futures_util::FutureExt;
use rcode_core::{CoreError, CoreResult, Scope, StateKey};
use rcode_protocol::{keys, AgentBlob, AgentId, ContextDecision, ContextDispatchTrace, ContextExecution, ContextManager, ContextRuntime, ContextStatus, LlmRequest, LlmResponse, ModelSpec, NativeCompaction, ProviderRegistry, SessionId, SessionLease, SessionModelConfig, TurnId};
use crate::runtime::{ChildInspectionLease, RuntimeCore, SessionHandle, live_session};
use crate::injection::InjectionQueue;
use crate::util::lock_or_recover;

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

fn link_cancellation(caller: &Scope, execution: Scope) -> (Scope, CancellationLink) {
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


#[derive(Clone)]
struct SaveOutcome {
    result: Result<bool, Arc<CoreError>>,
}

type SharedSave = futures_util::future::Shared<
    Pin<Box<dyn Future<Output = SaveOutcome> + Send + 'static>>,
>;

/// Keeps the execution's access/inspection guard alive while any admitted save settles.
///
/// The execution owns the holder and takes the inspection lease only on close; admitted save
/// futures hold a clone so dropping a caller future never releases the guard mid-write.
struct InspectionHolder {
    inspection: Mutex<Option<ChildInspectionLease>>,
}

impl InspectionHolder {
    fn new(inspection: ChildInspectionLease) -> Arc<Self> {
        Arc::new(Self { inspection: Mutex::new(Some(inspection)) })
    }

    fn take(&self) -> Option<ChildInspectionLease> {
        lock_or_recover(&self.inspection).take()
    }
}

struct SaveState {
    lease: Arc<dyn SessionLease>,
    agent: AgentId,
    inspection: Option<Arc<InspectionHolder>>,
    saves: Mutex<Vec<SharedSave>>,
    /// One supervisor task per execution drives admitted saves independently of callers and of
    /// execution lifetime; dropping this sender closes the queue after all admitted saves drain.
    sender: Mutex<Option<tokio::sync::mpsc::UnboundedSender<SharedSave>>>,
}

impl SaveState {
    fn new(lease: Arc<dyn SessionLease>, agent: AgentId, inspection: Option<Arc<InspectionHolder>>) -> Self {
        Self {
            lease,
            agent,
            inspection,
            saves: Mutex::new(Vec::new()),
            sender: Mutex::new(None),
        }
    }

    /// Admits one save synchronously and chains it behind every previously admitted save.
    fn admit(&self, namespace: &str, expected_revision: Option<u64>, blob: AgentBlob) -> SharedSave {
        let mut saves = lock_or_recover(&self.saves);
        let previous = saves.last().cloned();
        let lease = Arc::clone(&self.lease);
        let agent = self.agent.clone();
        let inspection = self.inspection.clone();
        let namespace = namespace.to_owned();
        let future = async move {
            if let Some(previous) = previous {
                let _ = previous.await;
            }
            let result = lease
                .save_agent_blob(&agent, &namespace, expected_revision, &blob)
                .await;
            // Keep the access guard alive until the admitted lease write has settled.
            drop(inspection);
            SaveOutcome { result: result.map_err(Arc::new) }
        };
        let future: Pin<Box<dyn Future<Output = SaveOutcome> + Send + 'static>> = Box::pin(future);
        let shared = future.shared();
        saves.push(shared.clone());
        let mut sender = lock_or_recover(&self.sender);
        if sender.is_none() {
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<SharedSave>();
            tokio::spawn(async move {
                while let Some(save) = rx.recv().await {
                    let _ = save.await;
                }
            });
            *sender = Some(tx);
        }
        if let Some(tx) = sender.as_ref() {
            let _ = tx.send(shared.clone());
        }
        shared
    }

    /// Waits only the saves already admitted, preserving the first failure.
    async fn settle(&self) -> CoreResult<()> {
        let saves = lock_or_recover(&self.saves).clone();
        let mut first_error = None;
        for save in saves {
            match save.await.result {
                Ok(true) => {}
                Ok(false) => {
                    if first_error.is_none() {
                        first_error = Some(save_not_applied_error());
                    }
                }
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(clone_save_error(&error));
                    }
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

fn save_not_applied_error() -> CoreError {
    CoreError::External {
        extension: crate::SOURCE.to_string(),
        message: "admitted context save was not applied by the session store".to_string(),
    }
}

fn clone_save_error(error: &CoreError) -> CoreError {
    match error {
        CoreError::External { extension, message } => CoreError::External {
            extension: extension.clone(),
            message: message.clone(),
        },
        CoreError::Config(message) => CoreError::Config(message.clone()),
        CoreError::Cancelled => CoreError::Cancelled,
        CoreError::Timeout { operation, timeout_ms } => CoreError::Timeout {
            operation: operation.clone(),
            timeout_ms: *timeout_ms,
        },
        CoreError::ServiceMissing(name) => CoreError::ServiceMissing(*name),
        CoreError::LimitExceeded { resource, limit } => CoreError::LimitExceeded {
            resource: resource.clone(),
            limit: *limit,
        },
        other => CoreError::External {
            extension: crate::SOURCE.to_string(),
            message: other.to_string(),
        },
    }
}

pub(crate) struct TurnContextExecution {
    scope: Scope,
    lease: Arc<dyn SessionLease>,
    agent: AgentId,
    inspection: Option<Arc<InspectionHolder>>,
    owns_inspection: bool,
    saves: Arc<SaveState>,
    native_attempt: Option<NativeAttempt>,
    replay_validator: Option<Arc<ReplayValidator>>,
    native_preparer: Option<Arc<NativeRequestPreparer>>,
    pending_decisions: Arc<crate::dispatch_trace::PendingDecisions>,
    trace_handle: Option<Weak<SessionHandle>>,
    _cancellation_link: Option<CancellationLink>,
}

impl TurnContextExecution {
    pub(crate) fn new(scope: Scope, lease: Arc<dyn SessionLease>, agent: AgentId) -> Self {
        let saves = Arc::new(SaveState::new(Arc::clone(&lease), agent.clone(), None));
        Self {
            scope,
            lease,
            agent,
            inspection: None,
            owns_inspection: false,
            saves,
            native_attempt: None,
            replay_validator: None,
            native_preparer: None,
            pending_decisions: Arc::new(crate::dispatch_trace::PendingDecisions::new()),
            trace_handle: None,
            _cancellation_link: None,
        }
    }

    fn from_inspection(
        scope: Scope,
        agent: AgentId,
        inspection: ChildInspectionLease,
        cancellation_link: Option<CancellationLink>,
    ) -> Self {
        let lease = Arc::clone(&inspection.lease);
        let holder = InspectionHolder::new(inspection);
        let saves = Arc::new(SaveState::new(Arc::clone(&lease), agent.clone(), Some(Arc::clone(&holder))));
        Self {
            scope,
            lease,
            agent,
            inspection: Some(holder),
            owns_inspection: true,
            saves,
            native_attempt: None,
            replay_validator: None,
            native_preparer: None,
            pending_decisions: Arc::new(crate::dispatch_trace::PendingDecisions::new()),
            trace_handle: None,
            _cancellation_link: cancellation_link,
        }
    }

    pub(crate) fn with_native_attempt(
        &self,
        target: ModelSpec,
        provider: Arc<dyn rcode_protocol::LlmProvider>,
        admission: Arc<rcode_protocol::ProviderAdmission>,
    ) -> Self {
        Self {
            scope: self.scope.clone(),
            lease: Arc::clone(&self.lease),
            agent: self.agent.clone(),
            inspection: self.inspection.clone(),
            owns_inspection: false,
            saves: Arc::clone(&self.saves),
            native_attempt: Some(NativeAttempt { target, provider, admission }),
            replay_validator: None,
            native_preparer: None,
            pending_decisions: Arc::clone(&self.pending_decisions),
            trace_handle: self.trace_handle.clone(),
            _cancellation_link: None,
        }
    }

    /// Binds the exact authorized live handle whose memory-only trace store this execution
    /// bridges; a retired handle yields no trace and is never replaced by a later handle.
    pub(crate) fn with_trace_handle(mut self, handle: Weak<SessionHandle>) -> Self {
        self.trace_handle = Some(handle);
        self
    }

    /// Clears staged decisions before a fresh projection is prepared.
    pub(crate) fn clear_pending_decisions(&self) {
        self.pending_decisions.clear();
    }

    /// Consumes the staged decisions for the current projection at provider dispatch start.
    pub(crate) fn take_pending_decisions(&self) -> Vec<ContextDecision> {
        self.pending_decisions.take()
    }

    /// Settles saves already admitted on this execution, surfacing the actual lease outcome.
    ///
    /// Idempotent: completed saves retain their outcome for repeated settlement.
    pub(crate) async fn settle_save(&self) -> CoreResult<()> {
        self.saves.settle().await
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

    /// Resolves the pinned request timeout for side calls, preferring the active execution's
    /// recovery limits and otherwise the scope's pinned configuration snapshot.
    async fn pinned_request_timeout_ms(&self) -> CoreResult<Option<u64>> {
        if let Some(recovery) = self.scope.get_inherited(&crate::recovery::RECOVERY_EXECUTION)? {
            let record = recovery.snapshot().await;
            return Ok(Some(
                crate::recovery::EffectiveExecutionLimits::from_settings(&record.settings)
                    .request_timeout_ms,
            ));
        }
        let Some(runtime) = self.scope.service::<RuntimeContext>()
            .and_then(|bridge| bridge.0.upgrade())
        else {
            return Ok(None);
        };
        let config = runtime.read_config_snapshot(&self.scope.config())?;
        Ok(Some(config.request_timeout_ms))
    }
}

const SUMMARY_TIMEOUT_OPERATION: &str = "context.summarize";
const NATIVE_COMPACTION_TIMEOUT_OPERATION: &str = "context.compact_native";

async fn bounded_side_call<T>(
    scope: &Scope,
    operation: &'static str,
    timeout_ms: Option<u64>,
    call: impl Future<Output = CoreResult<T>>,
) -> CoreResult<T> {
    let bounded = async move {
        match timeout_ms {
            Some(timeout_ms) => match tokio::time::timeout(
                std::time::Duration::from_millis(timeout_ms),
                call,
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Err(CoreError::Timeout {
                    operation: operation.to_string(),
                    timeout_ms,
                }),
            },
            None => call.await,
        }
    };
    tokio::select! {
        biased;
        _ = scope.cancellation().cancelled() => Err(CoreError::Cancelled),
        result = bounded => result,
    }
}

#[async_trait::async_trait]
impl ContextExecution for TurnContextExecution {
    fn scope(&self) -> &Scope { &self.scope }
    fn lease(&self) -> &dyn SessionLease { self.lease.as_ref() }
    fn agent_id(&self) -> &AgentId { &self.agent }

    fn stage_decisions(&self, decisions: Vec<ContextDecision>) {
        self.pending_decisions.stage(decisions);
    }

    fn dispatch_trace(&self) -> Option<Arc<ContextDispatchTrace>> {
        let handle = self.trace_handle.as_ref()?.upgrade()?;
        handle.dispatch_traces.get(&self.agent)
    }

    fn root_agent_id(&self) -> Option<AgentId> {
        let handle = self.trace_handle.as_ref()?.upgrade()?;
        Some(handle.agent_id.clone())
    }

    fn agent_dispatch_trace(&self, agent: &AgentId) -> Option<Arc<ContextDispatchTrace>> {
        let handle = self.trace_handle.as_ref()?.upgrade()?;
        handle.dispatch_traces.get(agent)
    }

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
        if self.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let timeout_ms = self.pinned_request_timeout_ms().await?;
        if self.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let mut request = request.clone();
        if let Some(timeout_ms) = timeout_ms {
            request.timeout_ms = Some(timeout_ms);
        }
        let provider = self.provider(target, &request)?;
        bounded_side_call(
            &self.scope,
            SUMMARY_TIMEOUT_OPERATION,
            timeout_ms,
            provider.complete(&self.scope, &request),
        )
        .await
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
        if provider.native_continuation().is_none() {
            return Ok(None);
        }
        if self.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let timeout_ms = self.pinned_request_timeout_ms().await?;
        if self.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let mut source_request = request.clone();
        if let Some(timeout_ms) = timeout_ms {
            source_request.timeout_ms = Some(timeout_ms);
        }
        let preparer = self.native_preparer.as_ref()
            .ok_or_else(|| CoreError::Config("trusted native replay preparation is unavailable".into()))?;
        let (invocation_scope, mut prepared_request) = preparer(&self.scope, &source_request, target)?;
        if let Some(timeout_ms) = timeout_ms {
            prepared_request.timeout_ms = Some(timeout_ms);
        }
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
        bounded_side_call(
            &self.scope,
            NATIVE_COMPACTION_TIMEOUT_OPERATION,
            timeout_ms,
            provider.compact_native(&invocation_scope, &prepared_request),
        )
        .await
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

    async fn save_agent_blob(&self, namespace: &str, expected_revision: Option<u64>, blob: AgentBlob) -> CoreResult<bool> {
        if self.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        // Admission is synchronous and precedes the first yield; only the admitted shared future
        // can complete the write even if this caller is dropped.
        let outcome = self.saves.admit(namespace, expected_revision, blob).await;
        match outcome.result {
            Ok(value) => Ok(value),
            Err(error) => Err(clone_save_error(&error)),
        }
    }

    async fn close(self: Box<Self>) -> CoreResult<()> {
        let settled = self.settle_save().await;
        if !self.owns_inspection {
            return settled;
        }
        let Some(inspection) = self.inspection.as_ref().and_then(|holder| holder.take()) else {
            return settled;
        };
        let finished = inspection.finish(Ok(())).await;
        match (settled, finished) {
            (Err(error), _) | (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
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
            return Ok(Box::new(TurnContextExecution::from_inspection(
                actual_scope, agent_id.clone(), inspection, None,
            ).with_trace_handle(Arc::downgrade(&handle))));
        }
        let inspection = tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            result = runtime.acquire_standalone_lease(&handle) => result?,
        };
        let execution = handle
            .agent_scope
            .fork_with_pinned_config(runtime.session_current_snapshot(&handle));
        let (actual_scope, link) = link_cancellation(scope, execution);
        Ok(Box::new(TurnContextExecution::from_inspection(
            actual_scope, agent_id.clone(), inspection, Some(link),
        ).with_trace_handle(Arc::downgrade(&handle))))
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
                let execution = TurnContextExecution::from_inspection(
                    actual_scope.clone(), agent_id.clone(), inspection, None,
                ).with_trace_handle(Arc::downgrade(&handle));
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

    enum NativeCompactReply {
        Candidate(NativeCompaction),
        Error,
    }

    struct NativeReplyProvider {
        calls: Arc<std::sync::atomic::AtomicUsize>,
        capability: rcode_protocol::NativeContinuationCapability,
        reply: NativeCompactReply,
    }

    #[async_trait::async_trait]
    impl rcode_protocol::LlmProvider for NativeReplyProvider {
        fn id(&self) -> &str { "p" }
        fn native_continuation(&self) -> Option<rcode_protocol::NativeContinuationCapability> {
            Some(self.capability.clone())
        }
        async fn complete(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmResponse> {
            Err(CoreError::Config("unexpected complete call".into()))
        }
        async fn stream(&self, _: &Scope, _: &LlmRequest) -> CoreResult<rcode_protocol::LlmEventStream> {
            Err(CoreError::Config("unexpected stream call".into()))
        }
        async fn compact_native(&self, _: &Scope, _: &LlmRequest) -> CoreResult<Option<NativeCompaction>> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            match &self.reply {
                NativeCompactReply::Candidate(candidate) => Ok(Some(candidate.clone())),
                NativeCompactReply::Error => Err(CoreError::External {
                    extension: "provider-test".to_string(),
                    message: "native compaction failed".to_string(),
                }),
            }
        }
    }

    enum ControlledReply {
        Hang,
        Immediate(&'static str),
    }

    struct ControlledProvider {
        id: &'static str,
        requests: Arc<Mutex<Vec<LlmRequest>>>,
        started: Arc<tokio::sync::Notify>,
        reply: ControlledReply,
    }

    #[async_trait::async_trait]
    impl rcode_protocol::LlmProvider for ControlledProvider {
        fn id(&self) -> &str { self.id }
        async fn complete(&self, _: &Scope, request: &LlmRequest) -> CoreResult<LlmResponse> {
            self.requests
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(request.clone());
            self.started.notify_one();
            match &self.reply {
                ControlledReply::Hang => {
                    std::future::pending::<CoreResult<LlmResponse>>().await
                }
                ControlledReply::Immediate(text) => Ok(LlmResponse {
                    message: rcode_protocol::DialogMessage::assistant(*text, Vec::new(), 0),
                    finish_reason: rcode_protocol::FinishReason::Stop,
                    usage: rcode_protocol::TokenUsage::default(),
                    request_output_duration_ns: None,
                    extra: Default::default(),
                }),
            }
        }
        async fn stream(&self, _: &Scope, _: &LlmRequest) -> CoreResult<rcode_protocol::LlmEventStream> {
            Err(CoreError::Config("unexpected stream call".into()))
        }
    }

    fn controlled_provider(
        id: &'static str,
        reply: ControlledReply,
        started: Arc<tokio::sync::Notify>,
    ) -> (Arc<dyn rcode_protocol::LlmProvider>, Arc<Mutex<Vec<LlmRequest>>>) {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let provider: Arc<dyn rcode_protocol::LlmProvider> = Arc::new(ControlledProvider {
            id,
            requests: requests.clone(),
            started,
            reply,
        });
        (provider, requests)
    }

    fn summary_request(target: &ModelSpec) -> LlmRequest {
        LlmRequest {
            provider: target.provider.clone(),
            model: target.model.clone(),
            system_prompt: None,
            messages: vec![rcode_protocol::DialogMessage::user("summarize", 0)],
            tools: Vec::new(),
            native_tool_appends: Vec::new(),
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: target.thinking_level.clone(),
            extra: Default::default(),
        }
    }

    struct ContextFixture {
        _extension: crate::AgentRuntimeExtension,
        root: Scope,
        bridge: Arc<RuntimeContext>,
        runtime: Arc<RuntimeCore>,
        session_id: SessionId,
        agent: AgentId,
        registry: Arc<ProviderRegistry>,
        owner: rcode_protocol::ProviderOwner,
    }

    async fn context_fixture(request_timeout_ms: u64) -> ContextFixture {
        use rcode_core::Extension;
        use rcode_protocol::{OperationContext, OperationIdIssuer, SessionController};

        let config = crate::config::AgentRuntimeConfig {
            default_provider: "p".into(),
            default_model: "m".into(),
            request_timeout_ms,
            ..crate::config::AgentRuntimeConfig::default()
        };
        let mut document = rcode_core::ConfigDocument::new();
        document.insert(
            "agent_runtime".into(),
            serde_json::to_value(&config).unwrap(),
        );
        let root = Scope::new_root(document);
        let registry = Arc::new(ProviderRegistry::new(&root));
        root.register_service::<ProviderRegistry>(registry.clone()).unwrap();
        let owner = registry
            .claim_owner(
                "test",
                rcode_protocol::ProviderDeclaration::physical(|_| {
                    Ok(vec![
                        ("p".into(), "p".into()),
                        ("q".into(), "q".into()),
                    ])
                }),
            )
            .unwrap();
        let extension = crate::AgentRuntimeExtension::new();
        extension.init(&root).await.unwrap();
        root.config_store().freeze_startup().unwrap();
        extension.post_init(&root).await.unwrap();
        registry.publish_initial().unwrap();
        let controller = root.require_service::<dyn SessionController>().unwrap();
        let session = controller
            .create_session(
                OperationContext::new(OperationIdIssuer::new().issue().unwrap()),
                None,
                Vec::new(),
                Default::default(),
                None,
                None,
            )
            .await
            .unwrap()
            .outcome
            .meta;
        let session_id = session.session_id;
        let agent = AgentId::new(format!("{}.agent-0", session_id.0));
        let bridge = root.require_service::<RuntimeContext>().unwrap();
        let runtime = bridge.0.upgrade().unwrap();
        ContextFixture {
            _extension: extension,
            root,
            bridge,
            runtime,
            session_id,
            agent,
            registry,
            owner,
        }
    }

    #[tokio::test]
    async fn ctx_summary_timeout_manual_standalone_propagates_and_enforces_pinned_limit() {
        let fixture = context_fixture(100).await;
        let (provider, requests) = controlled_provider(
            "p",
            ControlledReply::Hang,
            Arc::new(tokio::sync::Notify::new()),
        );
        fixture.owner.replace_all(fixture.registry.generation(), vec![provider]).unwrap();
        let target = ModelSpec::parse("p/m:default").unwrap();
        let request = summary_request(&target);
        let execution = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            fixture.bridge.open(&fixture.root, &fixture.session_id, &fixture.agent),
        )
        .await
        .expect("standalone open must be bounded")
        .unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            execution.summarize(&target, &request),
        )
        .await
        .expect("summary timeout must be enforced independently of the provider");
        assert!(
            matches!(result, Err(CoreError::Timeout { timeout_ms: 100, .. })),
            "unexpected summary result: {result:?}"
        );
        let requests = requests.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].timeout_ms, Some(100));
        drop(requests);
        execution.close().await.unwrap();
    }

    #[tokio::test]
    async fn ctx_summary_timeout_preserves_cancellation() {
        let fixture = context_fixture(2_000).await;
        let started = Arc::new(tokio::sync::Notify::new());
        let (provider, _) = controlled_provider("p", ControlledReply::Hang, started.clone());
        fixture.owner.replace_all(fixture.registry.generation(), vec![provider]).unwrap();
        let request_scope = fixture.root.fork();
        fixture.bridge.bind_frontend(&fixture.root, &request_scope).unwrap();
        let execution = fixture
            .bridge
            .open(&request_scope, &fixture.session_id, &fixture.agent)
            .await
            .unwrap();
        let canonical = vec![rcode_protocol::DialogMessage::user("preserved history", 1)];
        execution.lease().append_message(&fixture.agent, canonical[0].clone()).await.unwrap();
        let target = ModelSpec::parse("p/m:default").unwrap();
        let task = tokio::spawn(async move {
            let request = summary_request(&target);
            let result = execution.summarize(&target, &request).await;
            let _ = execution.close().await;
            result
        });
        started.notified().await;
        request_scope.cancel();
        let result = tokio::time::timeout(std::time::Duration::from_secs(1), task)
            .await
            .expect("cancellation must win before the 2s request timeout")
            .unwrap();
        assert!(matches!(result, Err(CoreError::Cancelled)));
        let lease = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            fixture.runtime.resolve_store().lease_session(&fixture.session_id),
        )
        .await
        .expect("closing standalone execution must release its lease")
        .unwrap();
        assert_eq!(lease.load_messages(&fixture.agent).await.unwrap(), canonical);
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn standalone_execution_rejects_save_after_lease_loss() {
        let fixture = context_fixture(2_000).await;
        let execution = fixture.bridge.open(&fixture.root, &fixture.session_id, &fixture.agent).await.unwrap();
        let canonical = vec![rcode_protocol::DialogMessage::user("preserved history", 1)];
        execution.lease().append_message(&fixture.agent, canonical[0].clone()).await.unwrap();
        execution.lease().release().await.unwrap();
        assert!(execution.save_agent_blob("context_management", None, save_blob(1)).await.is_err());
        assert!(execution.close().await.is_err());
        let lease = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            fixture.runtime.resolve_store().lease_session(&fixture.session_id),
        )
        .await
        .expect("lost standalone lease must not block reacquisition")
        .unwrap();
        assert_eq!(lease.load_messages(&fixture.agent).await.unwrap(), canonical);
        assert!(lease.load_agent_blob(&fixture.agent, "context_management").await.unwrap().is_none());
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn ctx_summary_timeout_active_borrowed_uses_pinned_execution_limit() {
        let fixture = context_fixture(5_000).await;
        let (provider, requests) = controlled_provider(
            "p",
            ControlledReply::Hang,
            Arc::new(tokio::sync::Notify::new()),
        );
        fixture.owner.replace_all(fixture.registry.generation(), vec![provider]).unwrap();
        let handle = live_session(&fixture.runtime, &fixture.session_id).unwrap();
        let turn_id = TurnId::new("context-summary-timeout");
        fixture.runtime.prepare_worker_turn(&handle, &turn_id);
        let lease = fixture
            .runtime
            .resolve_store()
            .lease_session(&fixture.session_id)
            .await
            .unwrap();
        fixture
            .runtime
            .set_worker_turn_lease(&handle, &turn_id, Some(lease.clone()));
        let turn_scope = handle.agent_scope.fork_pinned();
        turn_scope.set_local(
            &keys::TURN_STATE,
            rcode_protocol::TurnState {
                session_id: fixture.session_id.clone(),
                agent_id: fixture.agent.clone(),
                turn_id: turn_id.clone(),
                iteration: 0,
                provider: "p".into(),
                model: "m".into(),
                started_at_ms: 0,
            },
        );
        turn_scope.set_local(
            &crate::runtime_state::RUNTIME_SESSION_LEASE,
            lease.clone(),
        );
        let agent_context = handle
            .agent_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .unwrap();
        let target = ModelSpec::parse("p/m:default").unwrap();
        crate::recovery::prepare_root_turn(
            &lease,
            &turn_scope,
            &fixture.session_id,
            &agent_context,
            vec![target.clone()],
            None,
            None,
            None,
            100,
            5_000,
            2,
            5_000,
            4,
            Arc::new(rcode_protocol::AgentMailbox::new(4)),
        )
        .await
        .unwrap();
        let (queue, guard) = handle.open_injections(&turn_scope, &fixture.agent);
        let execution = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            fixture.bridge.open(&turn_scope, &fixture.session_id, &fixture.agent),
        )
        .await
        .expect("active borrowed open must not wait")
        .unwrap();
        let request = summary_request(&target);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            execution.summarize(&target, &request),
        )
        .await
        .expect("active borrowed summary must obey the pinned execution timeout");
        assert!(
            matches!(result, Err(CoreError::Timeout { timeout_ms: 100, .. })),
            "unexpected summary result: {result:?}"
        );
        let requests = requests.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].timeout_ms, Some(100));
        drop(requests);
        execution.close().await.unwrap();
        assert!(
            lease.load_messages(&fixture.agent).await.is_ok(),
            "closing a borrowed execution must not release the turn lease"
        );
        let execution = fixture.bridge.open(&turn_scope, &fixture.session_id, &fixture.agent).await.unwrap();
        lease.release().await.unwrap();
        assert!(execution.save_agent_blob("context_management", None, save_blob(1)).await.is_err());
        assert!(execution.close().await.is_err());
        let replacement = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            fixture.runtime.resolve_store().lease_session(&fixture.session_id),
        )
        .await
        .expect("lost borrowed lease must not block reacquisition")
        .unwrap();
        assert!(replacement.load_agent_blob(&fixture.agent, "context_management").await.unwrap().is_none());
        replacement.release().await.unwrap();
        queue.close();
        drop(guard);
        fixture.runtime.set_worker_turn_lease(&handle, &turn_id, None);
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn ctx_summary_timeout_preserves_ordered_candidate_fallback() {
        let fixture = context_fixture(100).await;
        let (primary, primary_requests) = controlled_provider(
            "p",
            ControlledReply::Hang,
            Arc::new(tokio::sync::Notify::new()),
        );
        let (fallback, fallback_requests) = controlled_provider(
            "q",
            ControlledReply::Immediate("fallback summary"),
            Arc::new(tokio::sync::Notify::new()),
        );
        fixture
            .owner
            .replace_all(fixture.registry.generation(), vec![primary, fallback])
            .unwrap();
        let execution = fixture
            .bridge
            .open(&fixture.root, &fixture.session_id, &fixture.agent)
            .await
            .unwrap();
        let primary_target = ModelSpec::parse("p/m:default").unwrap();
        let fallback_target = ModelSpec::parse("q/m:default").unwrap();
        let first = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            execution.summarize(&primary_target, &summary_request(&primary_target)),
        )
        .await
        .expect("first candidate timeout must be bounded");
        assert!(matches!(first, Err(CoreError::Timeout { timeout_ms: 100, .. })));
        let second = execution
            .summarize(&fallback_target, &summary_request(&fallback_target))
            .await
            .unwrap();
        assert_eq!(second.message.content, "fallback summary");
        assert_eq!(
            primary_requests.lock().unwrap_or_else(|e| e.into_inner())[0].timeout_ms,
            Some(100)
        );
        assert_eq!(
            fallback_requests.lock().unwrap_or_else(|e| e.into_inner())[0].timeout_ms,
            Some(100)
        );
        execution.close().await.unwrap();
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
            tools: Vec::new(), native_tool_appends: Vec::new(), temperature: None, max_tokens: None, timeout_ms: None,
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

    #[tokio::test]
    async fn ctx_acc_03_native_compaction_returns_candidate_for_runtime_validation() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let root = Scope::new_root(Default::default());
        let registry = Arc::new(ProviderRegistry::new(&root));
        root.register_service::<ProviderRegistry>(registry.clone()).unwrap();
        let owner = registry.claim_owner("native-validation-test", rcode_protocol::ProviderDeclaration::physical(
            |_| Ok(vec![("p".into(), "p".into())]),
        )).unwrap();
        root.config_store().freeze_startup().unwrap();
        registry.publish_initial().unwrap();
        let store = InMemorySessionStore::new();
        let session = SessionId::new("native-validation");
        store.create_session(SessionMeta {
            session_id: session.clone(), title: None, directory: None, created_at_ms: 1,
            tags: Vec::new(), metadata: Default::default(), extra: Default::default(),
        }).await.unwrap();
        let lease = store.lease_session(&session).await.unwrap();
        let target = ModelSpec::parse("p/model:default").unwrap();
        let request = LlmRequest {
            provider: "p".into(), model: "model".into(), system_prompt: None, messages: Vec::new(),
            tools: Vec::new(), native_tool_appends: Vec::new(), temperature: None, max_tokens: None, timeout_ms: None,
            streaming_timeout_ms: None, max_retries: None, thinking_level: None, extra: Default::default(),
        };
        let capability = rcode_protocol::NativeContinuationCapability {
            dialect: rcode_protocol::NativeContinuationDialect::OpenaiResponses,
            scope: "native-test".into(),
        };
        let validator_capability = capability.clone();
        let validator_target = target.clone();
        let validator: Arc<ReplayValidator> = Arc::new(move |request, projection| {
            let native = projection.native.as_ref()
                .ok_or_else(|| CoreError::Config("native validation requires a candidate".into()))?;
            if native.version != 1
                || request.provider != validator_target.provider
                || request.model != validator_target.model
                || native.provider != validator_target.provider
                || native.model != validator_target.model
                || validator_capability.scope.is_empty()
                || native.scope != validator_capability.scope
                || native.dialect != validator_capability.dialect
            {
                return Err(CoreError::Config(
                    "native compaction does not match the physical provider capability".into(),
                ));
            }
            Ok(())
        });
        let preparer: Arc<NativeRequestPreparer> = Arc::new(
            |scope: &Scope, request: &LlmRequest, _: &ModelSpec| Ok((scope.fork(), request.clone())),
        );
        for candidate in [
            NativeCompaction {
                version: 1, provider: "p".into(), model: "model".into(),
                dialect: capability.dialect, scope: "wrong-scope".into(),
                source_prefix: "0".repeat(64), payload: serde_json::json!([]),
            },
            NativeCompaction {
                version: 1, provider: "p".into(), model: "model".into(),
                dialect: rcode_protocol::NativeContinuationDialect::AnthropicMessages,
                scope: "native-test".into(),
                source_prefix: "0".repeat(64), payload: serde_json::json!([]),
            },
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let provider: Arc<dyn rcode_protocol::LlmProvider> = Arc::new(NativeReplyProvider {
                calls: calls.clone(),
                capability: capability.clone(),
                reply: NativeCompactReply::Candidate(candidate.clone()),
            });
            owner.replace_all(registry.generation(), vec![provider.clone()]).unwrap();
            let admission = Arc::new(registry.capture_owners("p", "p").unwrap());
            let mut execution = TurnContextExecution::new(
                root.clone(), lease.clone(), AgentId::new("native-validation.agent-0"),
            ).with_native_attempt(target.clone(), provider, admission);
            execution.with_replay_callbacks(validator.clone(), preparer.clone());
            let returned = execution.compact_native(&target, &request).await
                .expect("provider candidate must not be pre-rejected as a provider error")
                .expect("mismatched candidate must be returned as a typed candidate");
            assert_eq!(returned, candidate);
            let projection = rcode_protocol::ContextProjection {
                messages: request.messages.clone(),
                native: Some(returned),
            };
            assert!(
                execution.validate_projection(&request, &projection).await.is_err(),
                "runtime validation must terminal-reject the mismatched candidate"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let provider: Arc<dyn rcode_protocol::LlmProvider> = Arc::new(NativeReplyProvider {
            calls: calls.clone(),
            capability,
            reply: NativeCompactReply::Error,
        });
        owner.replace_all(registry.generation(), vec![provider.clone()]).unwrap();
        let admission = Arc::new(registry.capture_owners("p", "p").unwrap());
        let mut execution = TurnContextExecution::new(
            root, lease.clone(), AgentId::new("native-validation.agent-0"),
        ).with_native_attempt(target.clone(), provider, admission);
        execution.with_replay_callbacks(validator, preparer);
        let error = execution.compact_native(&target, &request).await.unwrap_err();
        assert!(
            matches!(
                &error,
                CoreError::External { extension, message }
                    if extension.as_str() == "provider-test"
                        && message.as_str() == "native compaction failed"
            ),
            "ordinary provider failure must stay an error: {error:?}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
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
        ).await.unwrap().outcome.meta;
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
        ).await.unwrap().outcome.meta;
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
            tools: Vec::new(), native_tool_appends: Vec::new(), temperature: None, max_tokens: None, timeout_ms: None,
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
            tools: Vec::new(), native_tool_appends: Vec::new(), temperature: None, max_tokens: None, timeout_ms: None,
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

    #[derive(Clone, Copy)]
    enum SaveReply {
        Applied,
        Unsupported,
        Conflict,
    }

    struct ControlledSaveLease {
        session: SessionId,
        reply: SaveReply,
        block: std::sync::atomic::AtomicBool,
        started: tokio::sync::Notify,
        gate: tokio::sync::Notify,
        calls: Mutex<Vec<(String, Option<u64>, AgentBlob)>>,
        active: std::sync::atomic::AtomicBool,
        releases: std::sync::atomic::AtomicUsize,
    }

    impl ControlledSaveLease {
        fn new(session: &str, reply: SaveReply) -> Arc<Self> {
            Arc::new(Self {
                session: SessionId::new(session),
                reply,
                block: std::sync::atomic::AtomicBool::new(false),
                started: tokio::sync::Notify::new(),
                gate: tokio::sync::Notify::new(),
                calls: Mutex::new(Vec::new()),
                active: std::sync::atomic::AtomicBool::new(true),
                releases: std::sync::atomic::AtomicUsize::new(0),
            })
        }

        fn block(&self) {
            self.block.store(true, std::sync::atomic::Ordering::SeqCst);
        }

        fn unblock(&self) {
            self.block.store(false, std::sync::atomic::Ordering::SeqCst);
        }

        fn release_gate(&self) {
            self.gate.notify_one();
        }

        fn calls(&self) -> Vec<(String, Option<u64>, AgentBlob)> {
            self.calls.lock().unwrap_or_else(|e| e.into_inner()).clone()
        }

        fn release_count(&self) -> usize {
            self.releases.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl SessionLease for ControlledSaveLease {
        fn session_id(&self) -> &SessionId {
            &self.session
        }

        async fn save_agent_blob(
            &self,
            _agent_id: &AgentId,
            namespace: &str,
            expected_revision: Option<u64>,
            blob: &AgentBlob,
        ) -> CoreResult<bool> {
            self.calls
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((namespace.to_owned(), expected_revision, blob.clone()));
            self.started.notify_one();
            if self.block.load(std::sync::atomic::Ordering::SeqCst) {
                self.gate.notified().await;
            }
            if !self.active.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(CoreError::External {
                    extension: "session_store".to_string(),
                    message: "session lease was released".to_string(),
                });
            }
            match self.reply {
                SaveReply::Applied => Ok(true),
                SaveReply::Unsupported => Ok(false),
                SaveReply::Conflict => Err(CoreError::External {
                    extension: "session_store".to_string(),
                    message: "agent blob revision conflict".to_string(),
                }),
            }
        }

        async fn append_message(&self, _: &AgentId, _: rcode_protocol::DialogMessage) -> CoreResult<()> {
            Err(CoreError::Config("append is unsupported in test lease".into()))
        }

        async fn load_messages(&self, _: &AgentId) -> CoreResult<Vec<rcode_protocol::DialogMessage>> {
            if self.active.load(std::sync::atomic::Ordering::SeqCst) {
                Ok(Vec::new())
            } else {
                Err(CoreError::External {
                    extension: "session_store".to_string(),
                    message: "session lease was released".to_string(),
                })
            }
        }

        async fn fork_messages(&self, _: &AgentId, _: &AgentId) -> CoreResult<()> {
            Err(CoreError::Config("fork is unsupported in test lease".into()))
        }

        async fn release(&self) -> CoreResult<()> {
            self.releases.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.active.store(false, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    fn save_blob(revision: u64) -> AgentBlob {
        AgentBlob { version: 1, revision, payload: vec![revision as u8] }
    }

    struct DropProbeState {
        started: tokio::sync::Notify,
        gate: tokio::sync::Notify,
        completed: tokio::sync::Notify,
        lease_dropped: std::sync::atomic::AtomicBool,
        explicit_releases: std::sync::atomic::AtomicUsize,
    }

    struct DropProbeLease {
        session: SessionId,
        state: Arc<DropProbeState>,
    }

    impl Drop for DropProbeLease {
        fn drop(&mut self) {
            self.state
                .lease_dropped
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[async_trait::async_trait]
    impl SessionLease for DropProbeLease {
        fn session_id(&self) -> &SessionId {
            &self.session
        }

        async fn save_agent_blob(
            &self,
            _: &AgentId,
            _: &str,
            _: Option<u64>,
            _: &AgentBlob,
        ) -> CoreResult<bool> {
            self.state.started.notify_one();
            self.state.gate.notified().await;
            self.state.completed.notify_one();
            Ok(true)
        }

        async fn append_message(&self, _: &AgentId, _: rcode_protocol::DialogMessage) -> CoreResult<()> {
            Err(CoreError::Config("append is unsupported in test lease".into()))
        }

        async fn load_messages(&self, _: &AgentId) -> CoreResult<Vec<rcode_protocol::DialogMessage>> {
            Ok(Vec::new())
        }

        async fn fork_messages(&self, _: &AgentId, _: &AgentId) -> CoreResult<()> {
            Err(CoreError::Config("fork is unsupported in test lease".into()))
        }

        async fn release(&self) -> CoreResult<()> {
            self.state
                .explicit_releases
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    async fn admit_and_drop_save(
        execution: &TurnContextExecution,
        lease: &ControlledSaveLease,
        expected_revision: Option<u64>,
        revision: u64,
    ) {
        let mut save = Box::pin(execution.save_agent_blob(
            "context_management",
            expected_revision,
            save_blob(revision),
        ));
        tokio::select! {
            biased;
            result = &mut save => panic!("save unexpectedly completed while blocked: {result:?}"),
            _ = lease.started.notified() => {}
        }
    }

    async fn inspection_execution(
        lease: Arc<ControlledSaveLease>,
        standalone: bool,
    ) -> (TurnContextExecution, Arc<tokio::sync::Mutex<()>>) {
        let access = Arc::new(tokio::sync::Mutex::new(()));
        let guard = access.clone().lock_owned().await;
        let agent = AgentId::new(format!("{}.agent-0", lease.session.0));
        let inspection = ChildInspectionLease::test(lease, standalone, Some(guard));
        let execution = TurnContextExecution::from_inspection(
            Scope::new_root(Default::default()),
            agent,
            inspection,
            None,
        );
        (execution, access)
    }

    #[tokio::test]
    async fn ctx_api_14_save_cancellation_settles_admitted_cas_success_without_manager_wait() {
        let scope = Scope::new_root(Default::default());
        let lease = ControlledSaveLease::new("save-success", SaveReply::Applied);
        lease.block();
        let execution = TurnContextExecution::new(
            scope.clone(),
            lease.clone(),
            AgentId::new("save-success.agent-0"),
        );
        {
            let manager = async {
                let mut save = Box::pin(execution.save_agent_blob(
                    "context_management",
                    None,
                    save_blob(1),
                ));
                tokio::select! {
                    biased;
                    result = &mut save => panic!("save unexpectedly completed while blocked: {result:?}"),
                    _ = lease.started.notified() => {}
                }
                drop(save);
                std::future::pending::<()>().await;
            };
            tokio::pin!(manager);
            tokio::select! {
                biased;
                result = &mut manager => panic!("manager unexpectedly completed: {result:?}"),
                _ = std::future::ready(()) => {}
            }
        }
        scope.cancel();
        let mut settle = Box::pin(execution.settle_save());
        tokio::select! {
            biased;
            result = &mut settle => panic!("settle finished before the admitted save: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        assert_eq!(lease.calls().len(), 1);
        lease.release_gate();
        tokio::time::timeout(std::time::Duration::from_secs(1), settle)
            .await
            .expect("settle must finish once the admitted save completes")
            .expect("admitted save settlement must succeed");
        execution.settle_save().await.unwrap();
        assert_eq!(lease.calls().len(), 1, "settling must not repeat the write");
    }

    #[tokio::test]
    async fn ctx_api_14_save_cancellation_surfaces_error_and_false_outcomes() {
        for (reply, expected_message) in [
            (SaveReply::Conflict, Some("agent blob revision conflict")),
            (SaveReply::Unsupported, None),
        ] {
            let scope = Scope::new_root(Default::default());
            let lease = ControlledSaveLease::new("save-outcome", reply);
            lease.block();
            let execution = TurnContextExecution::new(
                scope.clone(),
                lease.clone(),
                AgentId::new("save-outcome.agent-0"),
            );
            admit_and_drop_save(&execution, &lease, None, 1).await;
            scope.cancel();
            lease.unblock();
            lease.release_gate();
            let error = tokio::time::timeout(std::time::Duration::from_secs(1), execution.settle_save())
                .await
                .expect("settle must be bounded by the admitted save")
                .unwrap_err();
            match expected_message {
                Some(message) => assert!(
                    matches!(&error, CoreError::External { message: actual, .. } if actual.as_str() == message),
                    "unexpected lease error: {error:?}"
                ),
                None => assert!(
                    matches!(&error, CoreError::External { message, .. } if message.contains("not applied")),
                    "unexpected unsupported-save error: {error:?}"
                ),
            }
            assert!(
                execution.settle_save().await.is_err(),
                "repeated settlement must preserve the failure"
            );
        }

        let lease = ControlledSaveLease::new("save-false-direct", SaveReply::Unsupported);
        let execution = TurnContextExecution::new(
            Scope::new_root(Default::default()),
            lease,
            AgentId::new("save-false-direct.agent-0"),
        );
        assert!(!execution
            .save_agent_blob("context_management", None, save_blob(1))
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn ctx_api_14_save_pre_cancel_rejects_without_admission() {
        let scope = Scope::new_root(Default::default());
        let lease = ControlledSaveLease::new("save-pre-cancel", SaveReply::Applied);
        let execution = TurnContextExecution::new(
            scope.clone(),
            lease.clone(),
            AgentId::new("save-pre-cancel.agent-0"),
        );
        let pending = execution.save_agent_blob("context_management", None, save_blob(1));
        scope.cancel();
        assert!(matches!(pending.await, Err(CoreError::Cancelled)));
        assert!(lease.calls().is_empty());
        assert!(execution.settle_save().await.is_ok());
        assert!(matches!(
            execution.save_agent_blob("context_management", None, save_blob(1)).await,
            Err(CoreError::Cancelled)
        ));
        assert!(lease.calls().is_empty());
    }

    #[tokio::test]
    async fn ctx_api_14_sequential_saves_chain_behind_admitted_save() {
        let scope = Scope::new_root(Default::default());
        let lease = ControlledSaveLease::new("save-sequential", SaveReply::Applied);
        lease.block();
        let execution = TurnContextExecution::new(
            scope.clone(),
            lease.clone(),
            AgentId::new("save-sequential.agent-0"),
        );
        admit_and_drop_save(&execution, &lease, None, 1).await;
        {
            let mut second = Box::pin(execution.save_agent_blob(
                "context_management",
                Some(1),
                save_blob(2),
            ));
            tokio::select! {
                biased;
                result = &mut second => panic!("second save bypassed the admitted first save: {result:?}"),
                _ = std::future::ready(()) => {}
            }
        }
        assert_eq!(lease.calls().len(), 1, "second save must wait for the first admitted save");
        lease.unblock();
        lease.release_gate();
        tokio::time::timeout(std::time::Duration::from_secs(1), execution.settle_save())
            .await
            .expect("both admitted saves must settle")
            .unwrap();
        let calls = lease.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].1, None);
        assert_eq!(calls[1].1, Some(1));
        assert_eq!(calls[0].0, "context_management");
        assert_eq!(calls[1].0, "context_management");
    }

    #[tokio::test]
    async fn ctx_api_14_admitted_save_completes_after_last_execution_drops() {
        let state = Arc::new(DropProbeState {
            started: tokio::sync::Notify::new(),
            gate: tokio::sync::Notify::new(),
            completed: tokio::sync::Notify::new(),
            lease_dropped: std::sync::atomic::AtomicBool::new(false),
            explicit_releases: std::sync::atomic::AtomicUsize::new(0),
        });
        let lease: Arc<dyn SessionLease> = Arc::new(DropProbeLease {
            session: SessionId::new("save-drop"),
            state: Arc::clone(&state),
        });
        let access = Arc::new(tokio::sync::Mutex::new(()));
        let guard = access.clone().lock_owned().await;
        let inspection = ChildInspectionLease::test(lease, true, Some(guard));
        let execution = TurnContextExecution::from_inspection(
            Scope::new_root(Default::default()),
            AgentId::new("save-drop.agent-0"),
            inspection,
            None,
        );
        {
            let manager = async {
                let mut save = Box::pin(execution.save_agent_blob(
                    "context_management",
                    None,
                    save_blob(1),
                ));
                tokio::select! {
                    biased;
                    result = &mut save => panic!("save unexpectedly completed while blocked: {result:?}"),
                    _ = state.started.notified() => {}
                }
                drop(save);
                std::future::pending::<()>().await;
            };
            tokio::pin!(manager);
            tokio::select! {
                biased;
                result = &mut manager => panic!("manager unexpectedly completed: {result:?}"),
                _ = std::future::ready(()) => {}
            }
        }
        drop(execution);
        assert!(
            access.try_lock().is_err(),
            "an admitted save must retain the access guard after the last execution drops"
        );
        assert!(
            !state.lease_dropped.load(std::sync::atomic::Ordering::SeqCst),
            "an admitted save must retain the lease after the last execution drops"
        );
        state.gate.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(1), state.completed.notified())
            .await
            .expect("an admitted save must complete independently of the dropped execution");
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if access.try_lock().is_ok()
                    && state.lease_dropped.load(std::sync::atomic::Ordering::SeqCst)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a completed admitted save must drop its retained guard and last lease handle");
        assert_eq!(
            state.explicit_releases.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "dropping the last handle must release without a second explicit release"
        );
    }

    #[tokio::test]
    async fn ctx_api_14_close_settles_admitted_save_before_releasing_standalone_lease() {
        for standalone in [false, true] {
            let lease = ControlledSaveLease::new(
                if standalone { "save-close-standalone" } else { "save-close-borrowed" },
                SaveReply::Applied,
            );
            lease.block();
            let agent = AgentId::new(format!("{}.agent-0", lease.session.0));
            let (execution, access) = inspection_execution(lease.clone(), standalone).await;
            admit_and_drop_save(&execution, &lease, None, 1).await;
            lease.unblock();
            let mut close = Box::pin(Box::new(execution).close());
            tokio::select! {
                biased;
                result = &mut close => panic!("close finished before the admitted save settled: {result:?}"),
                _ = tokio::task::yield_now() => {}
            }
            assert!(
                access.try_lock().is_err(),
                "the access guard must stay held while the admitted save is blocked"
            );
            assert_eq!(lease.release_count(), 0);
            lease.release_gate();
            tokio::time::timeout(std::time::Duration::from_secs(1), close)
                .await
                .expect("close must be bounded by the admitted save")
                .unwrap();
            assert_eq!(lease.calls().len(), 1);
            assert_eq!(lease.release_count(), if standalone { 1 } else { 0 });
            assert!(
                access.try_lock().is_ok(),
                "close must release the access guard after settlement"
            );
            assert_eq!(
                lease.load_messages(&agent).await.is_ok(),
                !standalone,
                "a borrowed lease must remain active after close"
            );
        }
    }

    #[test]
    fn pending_decisions_are_shared_across_attempts_and_never_exposed() {
        use std::sync::atomic::AtomicUsize;
        let root = Scope::new_root(Default::default());
        let registry = Arc::new(ProviderRegistry::new(&root));
        root.register_service::<ProviderRegistry>(registry.clone()).unwrap();
        let owner = registry
            .claim_owner(
                "pending-test",
                rcode_protocol::ProviderDeclaration::physical(|_| {
                    Ok(vec![("p".into(), "p".into())])
                }),
            )
            .unwrap();
        root.config_store().freeze_startup().unwrap();
        registry.publish_initial().unwrap();
        let provider: Arc<dyn rcode_protocol::LlmProvider> = Arc::new(NativeCallCounter(
            Arc::new(AtomicUsize::new(0)),
            false,
        ));
        owner
            .replace_all(registry.generation(), vec![Arc::clone(&provider)])
            .unwrap();
        let admission = Arc::new(registry.capture_owners("p", "p").unwrap());
        let lease = ControlledSaveLease::new("pending-shared", SaveReply::Applied);
        let base = TurnContextExecution::new(
            root,
            lease,
            AgentId::new("pending-shared.agent-0"),
        );
        let attempt = base.with_native_attempt(
            ModelSpec::parse("p/m:default").unwrap(),
            provider,
            admission,
        );
        let decision = ContextDecision {
            refs: vec!["context://history/m1".to_string()],
            action: rcode_protocol::ContextDecisionAction::Included,
            reason: rcode_protocol::ContextDecisionReason::Retained,
            token_delta: None,
        };
        attempt.stage_decisions(vec![decision.clone()]);
        assert!(
            base.dispatch_trace().is_none(),
            "pending decisions are never exposed as a dispatch trace"
        );
        assert_eq!(base.take_pending_decisions(), vec![decision.clone()]);
        attempt.stage_decisions(vec![decision.clone()]);
        base.clear_pending_decisions();
        assert!(
            attempt.take_pending_decisions().is_empty(),
            "a fresh projection clears the shared pending slot"
        );
        base.stage_decisions(vec![decision.clone()]);
        assert_eq!(
            attempt.take_pending_decisions(),
            vec![decision.clone()],
            "a recovered projection preserves shared pending decisions"
        );
    }

    #[tokio::test]
    async fn dispatch_trace_bridge_is_bound_by_authorized_open_and_hides_pending() {
        let fixture = context_fixture(1_000).await;
        let handle = live_session(&fixture.runtime, &fixture.session_id).unwrap();
        let execution = fixture
            .bridge
            .open(&fixture.root, &fixture.session_id, &fixture.agent)
            .await
            .unwrap();
        let decision = ContextDecision {
            refs: vec!["context://history/m1".to_string()],
            action: rcode_protocol::ContextDecisionAction::Included,
            reason: rcode_protocol::ContextDecisionReason::Retained,
            token_delta: Some(3),
        };
        execution.stage_decisions(vec![decision.clone()]);
        assert!(
            execution.dispatch_trace().is_none(),
            "staging decisions alone never reports a dispatch"
        );
        let target = ModelSpec::parse("p/m:default").unwrap();
        let snapshot = handle.dispatch_traces.publish(
            fixture.agent.clone(),
            TurnId::new("turn-1"),
            9,
            target.clone(),
            Some(128),
            rcode_protocol::ContextRequestCounts {
                messages: 2,
                tools: 1,
                ..rcode_protocol::ContextRequestCounts::default()
            },
            vec![decision.clone()],
        );
        let trace = execution
            .dispatch_trace()
            .expect("authorized open bridges the live handle trace");
        assert_eq!(trace.generation, snapshot.generation);
        assert_eq!(trace.call_id, 9);
        assert_eq!(trace.target, target);
        assert_eq!(trace.window, Some(128));
        assert_eq!(trace.counts.messages, 2);
        assert_eq!(trace.counts.tools, 1);
        assert_eq!(trace.decisions, vec![decision]);
        let measured = rcode_protocol::TokenMeasurements {
            input_tokens: Some(0),
            output_tokens: None,
            ..rcode_protocol::TokenMeasurements::default()
        };
        assert!(handle.dispatch_traces.attach_measurements(
            &fixture.agent,
            &TurnId::new("turn-1"),
            9,
            measured,
        ));
        let updated = execution
            .dispatch_trace()
            .expect("measured trace stays bridged");
        assert_eq!(updated.measurements, Some(measured));
        assert!(updated.generation > trace.generation);
        execution.close().await.unwrap();
    }

    #[tokio::test]
    async fn runtime_selectors_expose_root_and_peer_traces_for_live_child_reads() {
        use rcode_protocol::{AgentContextState, ChildConversation, ContextMode};

        let fixture = context_fixture(1_000).await;
        let handle = live_session(&fixture.runtime, &fixture.session_id).unwrap();
        let root = fixture.agent.clone();
        let child = AgentId::new(format!("{}.agent-1", fixture.session_id.0));
        let target = ModelSpec::parse("p/m:default").unwrap();
        let counts = rcode_protocol::ContextRequestCounts {
            messages: 3,
            tools: 1,
            ..rcode_protocol::ContextRequestCounts::default()
        };

        let seeded = fixture
            .runtime
            .resolve_store()
            .lease_session(&fixture.session_id)
            .await
            .unwrap();
        assert!(seeded
            .register_child_conversation(&ChildConversation {
                child_agent_id: child.clone(),
                parent_agent_id: root.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::Isolated,
                created_at: Some(1),
                resumed_at: None,
            })
            .await
            .unwrap());
        seeded
            .append_message(&root, rcode_protocol::DialogMessage::user("root input", 1))
            .await
            .unwrap();
        seeded
            .append_message(&child, rcode_protocol::DialogMessage::user("child input", 2))
            .await
            .unwrap();
        seeded.release().await.unwrap();

        let root_execution = fixture
            .bridge
            .open(&fixture.root, &fixture.session_id, &root)
            .await
            .unwrap();
        assert_eq!(root_execution.root_agent_id(), Some(root.clone()));
        assert!(root_execution.dispatch_trace().is_none());
        assert!(root_execution.agent_dispatch_trace(&root).is_none());
        assert!(root_execution.agent_dispatch_trace(&child).is_none());
        let root_trace = handle.dispatch_traces.publish(
            root.clone(),
            TurnId::new("root-trace-turn"),
            4,
            target.clone(),
            Some(64),
            counts.clone(),
            Vec::new(),
        );
        let child_trace = handle.dispatch_traces.publish(
            child.clone(),
            TurnId::new("child-trace-turn"),
            5,
            target.clone(),
            Some(96),
            counts.clone(),
            Vec::new(),
        );
        assert_eq!(
            root_execution.agent_dispatch_trace(&root).unwrap().generation,
            root_trace.generation
        );
        assert_eq!(
            root_execution.agent_dispatch_trace(&child).unwrap().generation,
            child_trace.generation
        );
        assert!(root_execution
            .agent_dispatch_trace(&AgentId::new("unknown-peer"))
            .is_none());
        root_execution.close().await.unwrap();

        let lease = fixture
            .runtime
            .resolve_store()
            .lease_session(&fixture.session_id)
            .await
            .unwrap();
        let root_context = handle
            .agent_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .unwrap();
        let child_scope = handle.agent_scope.fork();
        child_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: fixture.session_id.clone(),
                agent_id: child.clone(),
                parent_agent_id: Some(root.clone()),
                depth: root_context.depth + 1,
                context_mode: ContextMode::Isolated,
                role: None,
                allowed_tools: None,
            },
        );
        child_scope.set_local(
            &crate::runtime_state::RUNTIME_SESSION_LEASE,
            lease.clone(),
        );
        let child_turn = TurnId::new("child-live-turn");
        let child_turn_scope = child_scope.fork_pinned();
        child_turn_scope.set_local(
            &keys::TURN_STATE,
            rcode_protocol::TurnState {
                session_id: fixture.session_id.clone(),
                agent_id: child.clone(),
                turn_id: child_turn.clone(),
                iteration: 0,
                provider: "p".into(),
                model: "m".into(),
                started_at_ms: 0,
            },
        );

        let forged_scope = child_scope.fork_pinned();
        forged_scope.set_local(
            &keys::TURN_STATE,
            rcode_protocol::TurnState {
                session_id: fixture.session_id.clone(),
                agent_id: child.clone(),
                turn_id: child_turn.clone(),
                iteration: 0,
                provider: "p".into(),
                model: "m".into(),
                started_at_ms: 0,
            },
        );
        let root_turn = TurnId::new("root-live-turn");
        fixture.runtime.prepare_worker_turn(&handle, &root_turn);
        fixture
            .runtime
            .set_worker_turn_lease(&handle, &root_turn, Some(lease.clone()));
        let (child_queue, child_guard) = handle.open_injections(&child_turn_scope, &child);
        assert!(matches!(
            fixture
                .bridge
                .open(&forged_scope, &fixture.session_id, &child)
                .await,
            Err(CoreError::Config(_))
        ));

        let live_child_scope = child_turn_scope.fork_pinned();
        let execution = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            fixture
                .bridge
                .open(&live_child_scope, &fixture.session_id, &child),
        )
        .await
        .expect("live child peer open must not wait for the turn lease")
        .unwrap();
        assert_eq!(execution.agent_id(), &child);
        assert_eq!(execution.root_agent_id(), Some(root.clone()));
        assert_eq!(
            execution.agent_dispatch_trace(&child).unwrap().generation,
            child_trace.generation
        );
        assert_eq!(
            execution.agent_dispatch_trace(&root).unwrap().generation,
            root_trace.generation
        );
        assert_eq!(
            execution.dispatch_trace().unwrap().generation,
            child_trace.generation
        );
        assert_eq!(
            execution.lease().load_messages(&root).await.unwrap().len(),
            1
        );
        assert_eq!(
            execution.lease().load_messages(&child).await.unwrap().len(),
            1
        );
        assert_eq!(
            execution
                .lease()
                .load_child_conversation(&child)
                .await
                .unwrap()
                .unwrap()
                .child_agent_id,
            child
        );
        execution.close().await.unwrap();
        child_queue.close();
        drop(child_guard);
        fixture
            .runtime
            .set_worker_turn_lease(&handle, &root_turn, None);
        lease.release().await.unwrap();
    }
}
