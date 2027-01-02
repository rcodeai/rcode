//! Shared isolated test doubles and harness for `rcode-agent-runtime` component tests.
//!
//! CTR-INV-07: every test builds its own `Scope` tree and injects fake providers/executors/stores.
//! No environment or CWD mutation, no fixed ports, no arbitrary sleeps.

#![allow(dead_code)]

use async_trait::async_trait;
use rcode_agent_runtime::{create_extension, AgentRuntimeConfig};
use rcode_core::{
    BoxFuture, ConfigDocument, ConfigReloadOutcome, ConfigSourceAuthority, CoreError, CoreResult,
    Engine, EngineBuilder, EventReceiver, EventTopic, Extension, QuiescePhase, Scope, ScopeFilter,
};
use rcode_protocol::{
    keys, session_metadata_keys, AgentHistoryBinding, AgentId, AgentLaunchKind,
    AgentMailboxSnapshot, AgentModelSettings, AgentRecovery, AgentRecoveryCeiling,
    AgentRecoveryPhase, AgentRecoverySettings, AgentRetryState, ChildConversation,
    CommandContext, CommandKind, CommandOutput, CommandRegistry, ContextMode, DataApplied,
    DataCommit, DataEntry, DataExpectation, DataMutationOutcome, DataNamespace, DialogMessage,
    FinishReason, LlmEventStream, LlmPromptCacheResponse, LlmPromptCacheStream, LlmProvider,
    LlmRequest, LlmResponse, LlmStreamEvent, ModelFieldPatch, ModelSpec, OperationContext,
    OperationId, OperationIdIssuer, OperationSource, ProviderDeclaration, ProviderOwner,
    PromptCacheCandidate, PromptCacheContext, PromptCacheStreamCandidate, ProviderRegistry, SessionController, SessionId,
    SessionMeta, SessionModelConfig, SessionModelPatch, SessionPromptCache, SessionDataOwner,
    SessionSettingsInitializer, SessionStore, StoreDeleteOutcome,
    StoreModelPatchOutcome, SubagentResume, SubagentSpawner, Tool, ToolCallRequest, ToolCallResult,
    ToolDefinition, ToolExecutor, ToolRegistry, TokenUsage, TurnId, TurnMetricsRecord,
    TurnMetricsSummary, TurnMetricsTotals, TurnSubmittedEvent, WorkspacePolicy,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use rcode_protocol::topics;

static TEST_OPERATION_IDS: LazyLock<OperationIdIssuer> = LazyLock::new(OperationIdIssuer::new);

pub fn operation_id() -> OperationId {
    TEST_OPERATION_IDS
        .issue()
        .expect("issue a unique test operation ID")
}

pub fn operation_context() -> OperationContext {
    OperationContext::new(operation_id())
}

pub fn operation_context_with_id() -> (OperationContext, OperationId) {
    let operation_id = operation_id();
    (OperationContext::new(operation_id.clone()), operation_id)
}

pub async fn execute_command(
    registry: &CommandRegistry,
    scope: &Scope,
    context: &CommandContext,
    input: &str,
) -> CoreResult<CommandOutput> {
    let prepared = registry.prepare(input)?;
    let operation = match prepared.kind() {
        CommandKind::Query => None,
        CommandKind::Action => Some(operation_context()),
        CommandKind::Caller => {
            return Err(CoreError::External {
                extension: "agent_runtime".to_string(),
                message: "caller-bound command reached the shared command test helper".to_string(),
            });
        }
    };
    registry.execute(scope, operation, context, prepared).await
}

pub async fn execute_command_with_operation(
    scope: &Scope,
    registry: &CommandRegistry,
    operation: Option<OperationContext>,
    context: &CommandContext,
    input: &str,
) -> CoreResult<CommandOutput> {
    let prepared = registry.prepare(input)?;
    registry.execute(scope, operation, context, prepared).await
}


/// Coerces a fake provider into the registry's trait-object service type.
pub fn as_provider(provider: Arc<FakeProvider>) -> Arc<dyn LlmProvider> {
    provider
}

/// Coerces a fake executor into the `ToolExecutor` service type.
pub fn as_executor(executor: Arc<FakeExecutor>) -> Arc<dyn ToolExecutor> {
    executor
}

/// Coerces the recording store into the `SessionStore` service type.
pub fn as_store(store: Arc<MemoryStore>) -> Arc<dyn SessionStore> {
    store
}

/// Asserts that a legacy system prompt remains the first `StaticPrefix` section ahead of the
/// runtime's built-in context providers (`AGT-API-11`).
pub fn assert_legacy_prompt_composed(
    prompt: Option<&str>,
    legacy: &str,
    active_model: &str,
) {
    let prompt = prompt.expect("system prompt must be present");
    assert!(
        prompt.starts_with(&format!("{legacy}\n\n")),
        "legacy prompt must remain the first section, got: {prompt:?}"
    );
    assert!(
        prompt.contains("Current date: "),
        "built-in current date context must be composed, got: {prompt:?}"
    );
    assert!(
        prompt.contains(&format!("Active model: {active_model}")),
        "built-in model info context must identify the active model, got: {prompt:?}"
    );
    assert!(
        prompt.contains("Session: "),
        "built-in session context must be composed, got: {prompt:?}"
    );
}

/// Serializable initial configuration for a `Scope::new_root` composition.
pub fn config_document(config: &AgentRuntimeConfig) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(
        "agent_runtime".to_string(),
        serde_json::to_value(config).expect("agent runtime config must serialize"),
    );
    document
}

/// Captured runtime-owned session settings for one effective agent runtime configuration,
/// keyed by canonical qualified path (`CQC-INV-90`).
pub fn agent_session_settings(config: &AgentRuntimeConfig) -> serde_json::Map<String, serde_json::Value> {
    let mut settings = serde_json::Map::new();
    settings.insert(
        "agent_runtime.default_provider".to_string(),
        serde_json::Value::String(config.default_provider.clone()),
    );
    settings.insert(
        "agent_runtime.default_model".to_string(),
        serde_json::Value::String(config.default_model.clone()),
    );
    settings.insert(
        "agent_runtime.default_thinking_level".to_string(),
        serde_json::Value::String(config.default_thinking_level.clone()),
    );
    settings.insert(
        "agent_runtime.fallback_models".to_string(),
        serde_json::Value::Array(
            config
                .fallback_models
                .iter()
                .cloned()
                .map(serde_json::Value::String)
                .collect(),
        ),
    );
    settings.insert("agent_runtime.roles".to_string(), serde_json::Value::Null);
    settings
}

/// Inserts the captured agent session settings into a stored metadata fixture's `extra`.
pub fn with_agent_session_settings(meta: &mut SessionMeta, config: &AgentRuntimeConfig) {
    meta.extra.insert(
        session_metadata_keys::SESSION_SETTINGS.to_string(),
        serde_json::Value::Object(agent_session_settings(config)),
    );
}

/// Bounded cooperative wait (no sleeps): yields until `condition` holds.
pub async fn wait_until<F: FnMut() -> bool>(mut condition: F) {
    for _ in 0..100_000 {
        if condition() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition was not satisfied before the bounded yield budget elapsed");
}

/// Wraps a scenario in a bounded timeout so a regression fails instead of hanging.
pub async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("test scenario exceeded its bounded deadline")
}

/// One-shot, lost-wakeup-free asynchronous gate built on `tokio::sync::watch`.
#[derive(Clone)]
pub struct Gate {
    sender: tokio::sync::watch::Sender<bool>,
    receiver: tokio::sync::watch::Receiver<bool>,
}

impl Default for Gate {
    fn default() -> Self {
        Self::new()
    }
}

impl Gate {
    pub fn new() -> Self {
        let (sender, receiver) = tokio::sync::watch::channel(false);
        Self { sender, receiver }
    }

    pub fn open(&self) {
        let _ = self.sender.send(true);
    }

    pub fn is_open(&self) -> bool {
        *self.receiver.borrow()
    }

    pub async fn wait(&self) {
        let mut receiver = self.receiver.clone();
        loop {
            if *receiver.borrow() {
                return;
            }
            if receiver.changed().await.is_err() {
                return;
            }
        }
    }
}

struct PromptCacheLoadDropSignal(Gate);

impl Drop for PromptCacheLoadDropSignal {
    fn drop(&mut self) {
        self.0.open();
    }
}

// --- Fake LLM provider ---

/// Test responder receiving the caller scope, the request, and the 0-based call index.
pub type Respond =
    Arc<dyn Fn(Scope, LlmRequest, usize) -> BoxFuture<'static, CoreResult<LlmResponse>> + Send + Sync>;

pub struct FakeProvider {
    id: String,
    responder: Respond,
    calls: Mutex<Vec<LlmRequest>>,
    scopes: Mutex<Vec<Scope>>,
}

impl FakeProvider {
    pub fn new(id: &str, responder: Respond) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_string(),
            responder,
            calls: Mutex::new(Vec::new()),
            scopes: Mutex::new(Vec::new()),
        })
    }

    pub fn call_count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }

    pub fn requests(&self) -> Vec<LlmRequest> {
        self.calls.lock().unwrap().clone()
    }

    pub fn request(&self, index: usize) -> LlmRequest {
        self.calls.lock().unwrap()[index].clone()
    }

    pub fn scopes(&self) -> Vec<Scope> {
        self.scopes.lock().unwrap().clone()
    }

    pub fn scope(&self, index: usize) -> Scope {
        self.scopes.lock().unwrap()[index].clone()
    }
}

#[async_trait]
impl LlmProvider for FakeProvider {
    fn id(&self) -> &str {
        &self.id
    }

    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse> {
        let index = {
            let mut calls = self.calls.lock().unwrap();
            let index = calls.len();
            calls.push(req.clone());
            index
        };
        self.scopes.lock().unwrap().push(scope.clone());
        (self.responder)(scope.clone(), req.clone(), index).await
    }

    async fn stream(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream> {
        // The runtime assembles the response through a streaming delta plus Completed event.
        let response = self.complete(scope, req).await?;
        let content = response.message.content.clone();
        let mut items: Vec<CoreResult<LlmStreamEvent>> = Vec::with_capacity(2);
        if !content.is_empty() {
            items.push(Ok(LlmStreamEvent::TextDelta(content)));
        }
        items.push(Ok(LlmStreamEvent::Completed(response)));
        Ok(Box::pin(futures_util::stream::iter(items)))
    }
}

#[derive(Clone)]
pub struct PromptCacheInvocation {
    pub request: LlmRequest,
    pub records: Vec<SessionPromptCache>,
    pub seed: [u8; 32],
    pub streaming: bool,
}

pub enum PromptCacheOutcome {
    Complete {
        response: LlmResponse,
        candidate: Option<PromptCacheCandidate>,
    },
    Stream {
        events: Vec<CoreResult<LlmStreamEvent>>,
        candidate: Option<PromptCacheStreamCandidate>,
    },
}

pub type PromptCacheRespond = Arc<
    dyn Fn(
            Scope,
            PromptCacheInvocation,
            usize,
        ) -> BoxFuture<'static, CoreResult<PromptCacheOutcome>>
        + Send
        + Sync,
>;

pub struct PromptCacheProvider {
    id: String,
    responder: PromptCacheRespond,
    invocations: Mutex<Vec<PromptCacheInvocation>>,
}

impl PromptCacheProvider {
    pub fn new(id: &str, responder: PromptCacheRespond) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_string(),
            responder,
            invocations: Mutex::new(Vec::new()),
        })
    }

    pub fn call_count(&self) -> usize {
        self.invocations.lock().unwrap().len()
    }

    pub fn invocations(&self) -> Vec<PromptCacheInvocation> {
        self.invocations.lock().unwrap().clone()
    }

    async fn invoke(
        &self,
        scope: &Scope,
        request: &LlmRequest,
        cache: &PromptCacheContext,
        streaming: bool,
    ) -> CoreResult<PromptCacheOutcome> {
        let invocation = PromptCacheInvocation {
            request: request.clone(),
            records: cache.records().to_vec(),
            seed: *cache.opaque_seed(),
            streaming,
        };
        let index = {
            let mut invocations = self.invocations.lock().unwrap();
            let index = invocations.len();
            invocations.push(invocation.clone());
            index
        };
        (self.responder)(scope.clone(), invocation, index).await
    }
}

#[async_trait]
impl LlmProvider for PromptCacheProvider {
    fn id(&self) -> &str {
        &self.id
    }

    async fn complete(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::External {
            extension: "prompt-cache-tests".to_string(),
            message: "ordinary complete path was not expected".to_string(),
        })
    }

    async fn stream(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::External {
            extension: "prompt-cache-tests".to_string(),
            message: "ordinary stream path was not expected".to_string(),
        })
    }

    async fn complete_with_cache(
        &self,
        scope: &Scope,
        request: &LlmRequest,
        cache: &PromptCacheContext,
    ) -> CoreResult<LlmPromptCacheResponse> {
        match self.invoke(scope, request, cache, false).await? {
            PromptCacheOutcome::Complete { response, candidate } => {
                Ok(LlmPromptCacheResponse {
                    response,
                    candidate,
                })
            }
            PromptCacheOutcome::Stream { .. } => Err(CoreError::External {
                extension: "prompt-cache-tests".to_string(),
                message: "stream outcome returned from complete path".to_string(),
            }),
        }
    }

    async fn stream_with_cache(
        &self,
        scope: &Scope,
        request: &LlmRequest,
        cache: &PromptCacheContext,
    ) -> CoreResult<LlmPromptCacheStream> {
        match self.invoke(scope, request, cache, true).await? {
            PromptCacheOutcome::Stream { events, candidate } => Ok(LlmPromptCacheStream {
                stream: Box::pin(futures_util::stream::iter(events)),
                candidate,
            }),
            PromptCacheOutcome::Complete { .. } => Err(CoreError::External {
                extension: "prompt-cache-tests".to_string(),
                message: "complete outcome returned from stream path".to_string(),
            }),
        }
    }
}

pub fn as_cache_provider(provider: Arc<PromptCacheProvider>) -> Arc<dyn LlmProvider> {
    provider
}

/// Assistant text response with deterministic token accounting.
pub fn text_response(content: &str) -> LlmResponse {
    LlmResponse {
        message: DialogMessage::assistant(content.to_string(), Vec::new(), 1),
        finish_reason: FinishReason::Stop,
        usage: TokenUsage {
            input_tokens: 3,
            output_tokens: 5,
            measured: Default::default(),
        },
        request_output_duration_ns: None,
        extra: serde_json::Map::new(),
    }
}

/// Assistant response requesting one or more tool calls.
pub fn tool_response(content: &str, calls: Vec<ToolCallRequest>) -> LlmResponse {
    LlmResponse {
        message: DialogMessage::assistant(content.to_string(), calls, 1),
        finish_reason: FinishReason::ToolCalls,
        usage: TokenUsage {
            input_tokens: 2,
            output_tokens: 4,
            measured: Default::default(),
        },
        request_output_duration_ns: None,
        extra: serde_json::Map::new(),
    }
}

pub fn tool_call(id: &str, name: &str, args: &[(&str, serde_json::Value)]) -> ToolCallRequest {
    let mut arguments = serde_json::Map::new();
    for (key, value) in args {
        arguments.insert((*key).to_string(), value.clone());
    }
    ToolCallRequest {
        id: id.to_string(),
        name: name.to_string(),
        arguments,
    }
}

pub fn ok_results(calls: &[ToolCallRequest]) -> Vec<ToolCallResult> {
    calls
        .iter()
        .map(|call| ToolCallResult { call_id: call.id.clone(),
        name: call.name.clone(),
        output: format!("executed:{}", call.name),
        is_error: false, truncated: false, images: Vec::new(),  })
        .collect()
}

pub fn last_message(req: &LlmRequest) -> Option<&DialogMessage> {
    req.messages.last()
}

/// Boxes an already-assembled provider response as a fake responder result.
pub fn respond_ok(
    response: LlmResponse,
) -> BoxFuture<'static, CoreResult<LlmResponse>> {
    Box::pin(async move { Ok(response) })
}

/// Boxes an immediate successful tool batch result.
pub fn respond_ok_results(
    calls: Vec<ToolCallRequest>,
) -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
    Box::pin(async move { Ok(ok_results(&calls)) })
}

/// Builds a named spec that tests can adjust field-by-field.
pub fn subagent_spec(
    name: &str,
    task: &str,
    context_mode: rcode_protocol::ContextMode,
) -> rcode_protocol::SubagentSpec {
    rcode_protocol::SubagentSpec {
        name: name.to_string(),
        task: task.to_string(),
        system_prompt_override: None,
        role: None,
        context_mode,
        provider_override: None,
        model_override: None,
        allowed_tools: None,
        max_iterations: None,
        thinking_level: None,
        timeout_ms: None,
        extra: serde_json::Map::new(),
    }
}

/// Computes the exact executable history binding for test-seeded recovery records.
pub fn history_binding_for(messages: &[DialogMessage]) -> AgentHistoryBinding {
    let bytes = rcode_protocol::agent_history_binding_bytes(messages)
        .expect("history binding preimage");
    let digest = Sha256::digest(&bytes);
    let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    AgentHistoryBinding::new(messages.len() as u64, hex).expect("valid history binding")
}

/// Builds a valid Direct-launch child recovery record with default test model settings.
pub fn direct_child_recovery(
    session_id: &SessionId,
    child_agent_id: &AgentId,
    parent_agent_id: &AgentId,
    role: Option<String>,
    context_mode: ContextMode,
    history: &[DialogMessage],
) -> AgentRecovery {
    AgentRecovery {
        version: rcode_protocol::AGENT_RECOVERY_VERSION,
        session_id: session_id.clone(),
        agent_id: child_agent_id.clone(),
        launch_kind: AgentLaunchKind::Direct,
        parent_agent_id: Some(parent_agent_id.clone()),
        depth: 1,
        context_mode,
        role,
        settings: AgentRecoverySettings {
            system_prompt: None,
            models: AgentModelSettings {
                candidates: vec![ModelSpec {
                    provider: "fake".to_string(),
                    model: "gpt-4o-mini".to_string(),
                    thinking_level: None,
                }],
            },
            temperature: None,
            max_tokens: None,
            request_timeout_ms: 120_000,
            streaming_timeout_ms: None,
            max_retries: 2,
            tool_batch_timeout_ms: 120_000,
        },
        ceiling: AgentRecoveryCeiling {
            allowed_tools: None,
            max_iterations: 8,
            timeout_ms: None,
            workspace_policy: None,
        },
        mailbox: AgentMailboxSnapshot {
            capacity: 32,
            unread: Vec::new(),
        },
        shared_artifacts: Default::default(),
        latest_request_anchor: None,
        history_binding: history_binding_for(history),
        phase: AgentRecoveryPhase::Idle,
        retry: AgentRetryState {
            remaining_budget: 0,
            remaining_iterations: 8,
            eligible: false,
            block_reason: None,
            provenance: None,
        },
        retry_links: Vec::new(),
        terminal_outcome: None,
        explicit_model_snapshot: None,
    }
}

pub fn direct_resume(agent_id: AgentId, task: Option<&str>) -> SubagentResume {
    SubagentResume {
        agent_id,
        task: task.map(str::to_string),
        allow_builtin: false,
        allow_custom: false,
    }
}

// --- Fake tool executor ---

/// Minimal named tool used to observe role tool ceilings in scoped discovery and execution.
pub struct NamedTool {
    name: &'static str,
}

impl NamedTool {
    pub fn new(name: &'static str) -> Arc<dyn Tool> {
        Arc::new(Self { name })
    }
}

#[async_trait]
impl Tool for NamedTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.to_string(),
            description: format!("{} test tool", self.name),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _arguments: serde_json::Map<String, serde_json::Value>,
    ) -> CoreResult<String> {
        Ok(format!("executed:{}", self.name))
    }
}

#[derive(Clone)]
pub struct CapturedBatch {
    pub batch_id: String,
    pub calls: Vec<ToolCallRequest>,
    /// `TURN_STATE.iteration` as observed at execution time, before the live scope advances.
    pub iteration: Option<u32>,
}

pub type ExecuteBatch =
    Arc<dyn Fn(Scope, String, Vec<ToolCallRequest>) -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> + Send + Sync>;

pub struct FakeExecutor {
    responder: ExecuteBatch,
    batches: Mutex<Vec<CapturedBatch>>,
    scopes: Mutex<Vec<Scope>>,
}

impl FakeExecutor {
    pub fn new(responder: ExecuteBatch) -> Arc<Self> {
        Arc::new(Self {
            responder,
            batches: Mutex::new(Vec::new()),
            scopes: Mutex::new(Vec::new()),
        })
    }

    pub fn batches(&self) -> Vec<CapturedBatch> {
        self.batches.lock().unwrap().clone()
    }

    pub fn scopes(&self) -> Vec<Scope> {
        self.scopes.lock().unwrap().clone()
    }
}

#[async_trait]
impl ToolExecutor for FakeExecutor {
    async fn execute_batch(
        &self,
        scope: &Scope,
        batch_id: String,
        calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        let iteration = scope
            .get_inherited(&keys::TURN_STATE)
            .ok()
            .flatten()
            .map(|state| state.iteration);
        self.batches.lock().unwrap().push(CapturedBatch {
            batch_id: batch_id.clone(),
            calls: calls.clone(),
            iteration,
        });
        self.scopes.lock().unwrap().push(scope.clone());
        (self.responder)(scope.clone(), batch_id, calls).await
    }
}

// --- Fake session store ---

/// Extension identity carried by this test double's `CoreError::External` (`PROTO-API-06`).
pub const STORE_IDENTITY: &str = "memory_store";

fn store_external(message: String) -> CoreError {
    CoreError::External {
        extension: STORE_IDENTITY.to_string(),
        message,
    }
}

fn missing_session(session_id: &SessionId) -> CoreError {
    store_external(format!("unknown session '{}'", session_id.0))
}

fn duplicate_session(session_id: &SessionId) -> CoreError {
    store_external(format!("session '{}' already exists", session_id.0))
}

/// Runs one missing-only session settings initialization on a private candidate under the
/// already-held lease (`PROTO-API-06`, `CQC-INV-90`), mirroring the runtime fallback store.
fn initialize_session_settings_meta(
    authoritative: &SessionMeta,
    initializer: &dyn SessionSettingsInitializer,
) -> CoreResult<Option<SessionMeta>> {
    match authoritative
        .extra
        .get(session_metadata_keys::SESSION_SETTINGS)
    {
        None | Some(serde_json::Value::Object(_)) => {}
        Some(_) => {
            return Err(store_external(
                "reserved session settings must be a JSON object".to_string(),
            ))
        }
    }
    SessionModelConfig::from_metadata(&authoritative.metadata)?;

    let mut candidate = authoritative.clone();
    initializer.initialize(&mut candidate)?;

    match candidate.extra.get(session_metadata_keys::SESSION_SETTINGS) {
        None | Some(serde_json::Value::Object(_)) => {}
        Some(_) => {
            return Err(store_external(
                "reserved session settings must be a JSON object".to_string(),
            ))
        }
    }
    SessionModelConfig::from_metadata(&candidate.metadata)?;

    let mut merged = authoritative.clone();
    let mut changed = false;
    if let Some(serde_json::Value::Object(candidate_settings)) =
        candidate.extra.get(session_metadata_keys::SESSION_SETTINGS)
    {
        match merged
            .extra
            .get_mut(session_metadata_keys::SESSION_SETTINGS)
        {
            Some(serde_json::Value::Object(existing)) => {
                for (key, value) in candidate_settings {
                    if !existing.contains_key(key) {
                        existing.insert(key.clone(), value.clone());
                        changed = true;
                    }
                }
            }
            None => {
                if !candidate_settings.is_empty() {
                    merged.extra.insert(
                        session_metadata_keys::SESSION_SETTINGS.to_string(),
                        serde_json::Value::Object(candidate_settings.clone()),
                    );
                    changed = true;
                }
            }
            Some(_) => {
                return Err(store_external(
                    "reserved session settings must be a JSON object".to_string(),
                ))
            }
        }
    }
    for key in [
        session_metadata_keys::MODEL,
        session_metadata_keys::MODEL_FALLBACKS,
    ] {
        if !merged.metadata.contains_key(key) {
            if let Some(value) = candidate.metadata.get(key) {
                merged.metadata.insert(key.to_string(), value.clone());
                changed = true;
            }
        }
    }
    if !changed {
        return Ok(None);
    }
    SessionModelConfig::from_metadata(&merged.metadata)?;
    Ok(Some(merged))
}

/// One lease-bound operation observed by [`MemoryStore`], used to prove handle propagation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseOp {
    pub lease_id: usize,
    pub agent_id: AgentId,
    pub operation: &'static str,
}

#[derive(Default)]
struct StoreInner {
    sessions: Mutex<HashMap<SessionId, SessionMeta>>,
    messages: Mutex<HashMap<(SessionId, AgentId), Vec<DialogMessage>>>,
    children: Mutex<HashMap<(SessionId, AgentId), ChildConversation>>,
    recoveries: Mutex<HashMap<(SessionId, AgentId), AgentRecovery>>,
    turn_metrics: Mutex<HashMap<SessionId, Vec<TurnMetricsRecord>>>,
    prompt_caches: Mutex<HashMap<(SessionId, AgentId), Vec<SessionPromptCache>>>,
    prompt_cache_load_gate: Mutex<Option<(Gate, Gate, Gate)>>,
    prompt_cache_load_error: Mutex<Option<String>>,
    prompt_cache_store_error: Mutex<Option<String>>,
    recovery_store_gate: Mutex<Option<(AgentId, Gate, Gate)>>,
    recovery_store_error: Mutex<Option<(AgentId, String)>>,
    metrics_unsupported: AtomicBool,
    named_child_registration_unsupported: AtomicBool,
    metrics_error: Mutex<Option<String>>,
    metrics_read_error: Mutex<Option<String>>,
    session_data: Mutex<HashMap<(SessionId, SessionDataOwner, DataNamespace, String), DataEntry>>,
    data_get_error: Mutex<Option<String>>,
    data_set_error: Mutex<Option<String>>,
    data_conflict_on_next: AtomicBool,
    forks: Mutex<Vec<(SessionId, AgentId, AgentId)>>,
    locks: Mutex<HashMap<SessionId, Arc<tokio::sync::Semaphore>>>,
    next_lease_id: AtomicUsize,
    lease_session_calls: AtomicUsize,
    lease_releases: AtomicUsize,
    active_leases: AtomicUsize,
    load_session_calls: AtomicUsize,
    create_session_calls: AtomicUsize,
    initialize_session_settings_calls: AtomicUsize,
    internal_lease_acquisitions: AtomicUsize,
    internal_lease_releases: AtomicUsize,
    lease_handles: Mutex<Vec<usize>>,
    lease_ops: Mutex<Vec<LeaseOp>>,
    /// Test-controlled gate inside `load_session`, to overlap concurrent attaches.
    load_entered: Gate,
    load_gate: Mutex<Option<Gate>>,
    /// Test-controlled gate inside `create_session`, to park the ingress consumer.
    create_entered: Mutex<Gate>,
    create_gate: Mutex<Option<Gate>>,
}

/// Recording session store with exclusive per-session leases, matching `PROTO-API-06`.
pub struct MemoryStore {
    inner: Arc<StoreInner>,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self {
            inner: Arc::new(StoreInner::default()),
        }
    }
}

impl MemoryStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    pub fn set_data_get_error(&self, message: Option<String>) {
        *self.inner.data_get_error.lock().unwrap() = message;
    }
    pub fn set_data_set_error(&self, message: Option<String>) {
        *self.inner.data_set_error.lock().unwrap() = message;
    }
    pub fn conflict_next_data_set(&self) {
        self.inner.data_conflict_on_next.store(true, Ordering::SeqCst);
    }
    pub fn seed_child_conversation(&self, session: &SessionId, child: ChildConversation) {
        self.inner
            .children
            .lock()
            .unwrap()
            .insert((session.clone(), child.child_agent_id.clone()), child);
    }
    pub fn child_conversation(
        &self,
        session: &SessionId,
        child_agent_id: &AgentId,
    ) -> Option<ChildConversation> {
        self.inner
            .children
            .lock()
            .unwrap()
            .get(&(session.clone(), child_agent_id.clone()))
            .cloned()
    }
    pub fn child_conversations(&self, session: &SessionId) -> Vec<ChildConversation> {
        let mut children: Vec<ChildConversation> = self
            .inner
            .children
            .lock()
            .unwrap()
            .iter()
            .filter(|((stored_session, _), _)| stored_session == session)
            .map(|(_, child)| child.clone())
            .collect();
        children.sort_by(|left, right| {
            left.child_agent_id
                .0
                .cmp(&right.child_agent_id.0)
        });
        children
    }
    pub fn seed_agent_recovery(
        &self,
        session: &SessionId,
        agent_id: &AgentId,
        recovery: AgentRecovery,
    ) {
        self.inner
            .recoveries
            .lock()
            .unwrap()
            .insert((session.clone(), agent_id.clone()), recovery);
    }
    pub fn agent_recovery(
        &self,
        session: &SessionId,
        agent_id: &AgentId,
    ) -> Option<AgentRecovery> {
        self.inner
            .recoveries
            .lock()
            .unwrap()
            .get(&(session.clone(), agent_id.clone()))
            .cloned()
    }
    pub fn gate_recovery_store(&self, agent_id: &AgentId, entered: Gate, release: Gate) {
        *self.inner.recovery_store_gate.lock().unwrap() =
            Some((agent_id.clone(), entered, release));
    }
    pub fn set_recovery_store_error(&self, agent_id: &AgentId, message: Option<String>) {
        *self.inner.recovery_store_error.lock().unwrap() =
            message.map(|message| (agent_id.clone(), message));
    }
    /// Seeds a valid Direct child recovery record matching the child's stored history.
    pub fn seed_direct_child_recovery(
        &self,
        session: &SessionId,
        child_agent_id: &AgentId,
        parent_agent_id: &AgentId,
        role: Option<String>,
        context_mode: ContextMode,
    ) {
        let history = self.messages(session, child_agent_id);
        let recovery = direct_child_recovery(
            session,
            child_agent_id,
            parent_agent_id,
            role,
            context_mode,
            &history,
        );
        self.seed_agent_recovery(session, child_agent_id, recovery);
    }
    pub fn seed_messages(
        &self,
        session: &SessionId,
        agent: &AgentId,
        messages: Vec<DialogMessage>,
    ) {
        self.inner
            .messages
            .lock()
            .unwrap()
            .insert((session.clone(), agent.clone()), messages);
    }

    pub fn messages(&self, session: &SessionId, agent: &AgentId) -> Vec<DialogMessage> {
        self.inner
            .messages
            .lock()
            .unwrap()
            .get(&(session.clone(), agent.clone()))
            .cloned()
            .unwrap_or_default()
    }

    /// All messages for one session across every agent, sorted by (agent, insertion order).
    pub fn session_messages(&self, session: &SessionId) -> Vec<(AgentId, Vec<DialogMessage>)> {
        let mut entries: Vec<(AgentId, Vec<DialogMessage>)> = self
            .inner
            .messages
            .lock()
            .unwrap()
            .iter()
            .filter(|((stored_session, _), _)| stored_session == session)
            .map(|((_, agent), messages)| (agent.clone(), messages.clone()))
            .collect();
        entries.sort_by(|left, right| left.0.0.cmp(&right.0.0));
        entries
    }

    pub fn forks(&self) -> Vec<(SessionId, AgentId, AgentId)> {
        self.inner.forks.lock().unwrap().clone()
    }

    pub fn lease_session_calls(&self) -> usize {
        self.inner.lease_session_calls.load(Ordering::SeqCst)
    }

    pub fn lease_releases(&self) -> usize {
        self.inner.lease_releases.load(Ordering::SeqCst)
    }

    pub fn active_lease_count(&self) -> usize {
        self.inner.active_leases.load(Ordering::SeqCst)
    }

    pub fn load_session_calls(&self) -> usize {
        self.inner.load_session_calls.load(Ordering::SeqCst)
    }

    pub fn create_session_calls(&self) -> usize {
        self.inner.create_session_calls.load(Ordering::SeqCst)
    }

    pub fn initialize_session_settings_calls(&self) -> usize {
        self.inner
            .initialize_session_settings_calls
            .load(Ordering::SeqCst)
    }

    pub fn internal_lease_acquisitions(&self) -> usize {
        self.inner.internal_lease_acquisitions.load(Ordering::SeqCst)
    }

    pub fn internal_lease_releases(&self) -> usize {
        self.inner.internal_lease_releases.load(Ordering::SeqCst)
    }

    pub fn lease_handles(&self) -> Vec<usize> {
        self.inner.lease_handles.lock().unwrap().clone()
    }

    pub fn lease_ops(&self) -> Vec<LeaseOp> {
        self.inner.lease_ops.lock().unwrap().clone()
    }

    pub fn prompt_cache(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
    ) -> Vec<SessionPromptCache> {
        self.inner
            .prompt_caches
            .lock()
            .unwrap()
            .get(&(session_id.clone(), agent_id.clone()))
            .cloned()
            .unwrap_or_default()
    }

    pub fn fail_prompt_cache_loads(&self, message: &str) {
        *self.inner.prompt_cache_load_error.lock().unwrap() = Some(message.to_string());
    }
    /// Blocks the next lease-bound prompt-cache load until `gate` opens. Returns entry and drop
    /// signals so cancellation can be observed without timing sleeps.
    pub fn hold_next_prompt_cache_load_until(&self, gate: Gate) -> (Gate, Gate) {
        let entered = Gate::new();
        let dropped = Gate::new();
        *self.inner.prompt_cache_load_gate.lock().unwrap() =
            Some((gate, entered.clone(), dropped.clone()));
        (entered, dropped)
    }

    pub fn fail_prompt_cache_stores(&self, message: &str) {
        *self.inner.prompt_cache_store_error.lock().unwrap() = Some(message.to_string());
    }
    pub fn turn_metrics(&self, session: &SessionId) -> Vec<TurnMetricsRecord> {
        self.inner
            .turn_metrics
            .lock()
            .unwrap()
            .get(session)
            .cloned()
            .unwrap_or_default()
    }

    pub fn set_metrics_unsupported(&self, unsupported: bool) {
        self.inner
            .metrics_unsupported
            .store(unsupported, Ordering::SeqCst);
    }

    pub fn set_named_child_registration_unsupported(&self, unsupported: bool) {
        self.inner
            .named_child_registration_unsupported
            .store(unsupported, Ordering::SeqCst);
    }

    pub fn fail_metric_records(&self, message: &str) {
        *self.inner.metrics_error.lock().unwrap() = Some(message.to_string());
    }

    pub fn fail_metric_summaries(&self, message: &str) {
        *self.inner.metrics_read_error.lock().unwrap() = Some(message.to_string());
    }

    /// Blocks [`load_session`](SessionStore::load_session) inside the standalone read until the
    /// gate opens, so attach tests can deterministically overlap concurrent attaches.
    pub fn hold_loads_until(&self, gate: Gate) {
        *self.inner.load_gate.lock().unwrap() = Some(gate);
    }

    pub fn load_entered(&self) -> Gate {
        self.inner.load_entered.clone()
    }

    /// Blocks [`create_session`](SessionStore::create_session) inside the store until the gate
    /// opens, deterministically parking the runtime ingress consumer during a drain test.
    pub fn hold_creates_until(&self, gate: Gate) {
        *self.inner.create_entered.lock().unwrap() = Gate::new();
        *self.inner.create_gate.lock().unwrap() = Some(gate);
    }

    pub fn create_entered(&self) -> Gate {
        self.inner.create_entered.lock().unwrap().clone()
    }

    async fn acquire_internal(
        &self,
        lock: &Arc<tokio::sync::Semaphore>,
    ) -> CoreResult<tokio::sync::OwnedSemaphorePermit> {
        let permit = Arc::clone(lock)
            .acquire_owned()
            .await
            .map_err(|_| store_external("session lease is unavailable".to_string()))?;
        self.inner
            .internal_lease_acquisitions
            .fetch_add(1, Ordering::SeqCst);
        Ok(permit)
    }

    fn release_internal(&self, permit: tokio::sync::OwnedSemaphorePermit) {
        drop(permit);
        self.inner
            .internal_lease_releases
            .fetch_add(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl SessionStore for MemoryStore {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        self.inner.create_entered.lock().unwrap().open();
        let create_gate = self.inner.create_gate.lock().unwrap().clone();
        if let Some(gate) = create_gate {
            gate.wait().await;
        }
        self.inner.create_session_calls.fetch_add(1, Ordering::SeqCst);
        let lock = Arc::new(tokio::sync::Semaphore::new(1));
        {
            let mut sessions = self.inner.sessions.lock().unwrap();
            if sessions.contains_key(&meta.session_id) {
                return Err(duplicate_session(&meta.session_id));
            }
            sessions.insert(meta.session_id.clone(), meta.clone());
            self.inner
                .locks
                .lock()
                .unwrap()
                .insert(meta.session_id.clone(), Arc::clone(&lock));
        }
        let permit = self.acquire_internal(&lock).await?;
        let current = self
            .inner
            .locks
            .lock()
            .unwrap()
            .get(&meta.session_id)
            .map_or(false, |current| Arc::ptr_eq(current, &lock));
        self.release_internal(permit);
        if current {
            Ok(())
        } else {
            Err(missing_session(&meta.session_id))
        }
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        let mut sessions: Vec<SessionMeta> = self
            .inner
            .sessions
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        sessions.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
        Ok(sessions)
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.inner
            .load_session_calls
            .fetch_add(1, Ordering::SeqCst);
        self.inner.load_entered.open();
        let load_gate = self.inner.load_gate.lock().unwrap().clone();
        if let Some(gate) = load_gate {
            gate.wait().await;
        }
        let (meta, lock) = {
            let sessions = self.inner.sessions.lock().unwrap();
            let meta = sessions
                .get(session_id)
                .cloned()
                .ok_or_else(|| missing_session(session_id))?;
            let lock = self
                .inner
                .locks
                .lock()
                .unwrap()
                .get(session_id)
                .cloned()
                .ok_or_else(|| missing_session(session_id))?;
            (meta, lock)
        };
        let permit = self.acquire_internal(&lock).await?;
        let current = self
            .inner
            .locks
            .lock()
            .unwrap()
            .get(session_id)
            .map_or(false, |current| Arc::ptr_eq(current, &lock));
        self.release_internal(permit);
        if current {
            Ok(meta)
        } else {
            Err(missing_session(session_id))
        }
    }
    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<SessionMeta> {
        let lock = self
            .inner
            .locks
            .lock()
            .unwrap()
            .get(session_id)
            .cloned()
            .ok_or_else(|| missing_session(session_id))?;
        let permit = self.acquire_internal(&lock).await?;
        let current = self
            .inner
            .locks
            .lock()
            .unwrap()
            .get(session_id)
            .map_or(false, |current| Arc::ptr_eq(current, &lock));
        if !current {
            self.release_internal(permit);
            return Err(missing_session(session_id));
        }

        let mut sessions = self.inner.sessions.lock().unwrap();
        let Some(meta) = sessions.get_mut(session_id) else {
            drop(sessions);
            self.release_internal(permit);
            return Err(missing_session(session_id));
        };
        for (key, value) in metadata {
            match value {
                Some(value) => {
                    meta.metadata.insert(key, value);
                }
                None => {
                    meta.metadata.remove(&key);
                }
            }
        }
        let meta = meta.clone();
        drop(sessions);
        self.release_internal(permit);
        Ok(meta)
    }
    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        let lock = self
            .inner
            .locks
            .lock()
            .unwrap()
            .get(session_id)
            .cloned()
            .ok_or_else(|| missing_session(session_id))?;
        let permit = self.acquire_internal(&lock).await?;
        let current = self
            .inner
            .locks
            .lock()
            .unwrap()
            .get(session_id)
            .map_or(false, |current| Arc::ptr_eq(current, &lock));
        if !current {
            self.release_internal(permit);
            return Err(missing_session(session_id));
        }

        let mut sessions = self.inner.sessions.lock().unwrap();
        let Some(meta) = sessions.get_mut(session_id) else {
            drop(sessions);
            self.release_internal(permit);
            return Err(missing_session(session_id));
        };
        if matches!(&patch.primary, ModelFieldPatch::Prepend(_) | ModelFieldPatch::PrependReset(_) | ModelFieldPatch::SetResolved(_))
            || matches!(&patch.fallbacks, ModelFieldPatch::PrependReset(_)) {
            drop(sessions);
            self.release_internal(permit);
            return Err(CoreError::Config("unresolved model patch".to_string()));
        }
        let requires_validation = matches!(&patch.primary, ModelFieldPatch::SetIfAbsent(_))
            || matches!(&patch.fallbacks, ModelFieldPatch::SetIfAbsent(_) | ModelFieldPatch::Prepend(_) | ModelFieldPatch::SetResolved(_));
        if requires_validation {
            if let Err(error) = SessionModelConfig::from_metadata(&meta.metadata) {
                drop(sessions);
                self.release_internal(permit);
                return Err(error);
            }
        }
        let mut changed = false;
        match patch.primary {
            ModelFieldPatch::Preserve => {}
            ModelFieldPatch::Prepend(_) | ModelFieldPatch::PrependReset(_) | ModelFieldPatch::SetResolved(_) => unreachable!(),
            ModelFieldPatch::Clear => {
                changed |= meta.metadata.remove(session_metadata_keys::MODEL).is_some();
            }
            ModelFieldPatch::Set(model) => {
                let matches = meta
                    .metadata
                    .get(session_metadata_keys::MODEL)
                    .map_or(false, |raw| {
                        ModelSpec::parse(raw).map_or(false, |current| current == model)
                    });
                if !matches {
                    meta.metadata
                        .insert(session_metadata_keys::MODEL.to_string(), model.to_string());
                    changed = true;
                }
            }
            ModelFieldPatch::SetIfAbsent(model) => {
                if !meta.metadata.contains_key(session_metadata_keys::MODEL) {
                    meta.metadata
                        .insert(session_metadata_keys::MODEL.to_string(), model.to_string());
                    changed = true;
                }
            }
        }
        match patch.fallbacks {
            ModelFieldPatch::Preserve => {}
            ModelFieldPatch::Clear => {
                changed |= meta
                    .metadata
                    .remove(session_metadata_keys::MODEL_FALLBACKS)
                    .is_some();
            }
            ModelFieldPatch::Set(fallbacks) => {
                let matches = meta
                    .metadata
                    .get(session_metadata_keys::MODEL_FALLBACKS)
                    .map_or(false, |raw| {
                        ModelSpec::parse_list(raw).map_or(false, |current| current == fallbacks)
                    });
                if !matches {
                    meta.metadata.insert(
                        session_metadata_keys::MODEL_FALLBACKS.to_string(),
                        ModelSpec::format_list(&fallbacks),
                    );
                    changed = true;
                }
            }
            ModelFieldPatch::SetIfAbsent(fallbacks) => {
                if !meta.metadata.contains_key(session_metadata_keys::MODEL_FALLBACKS) {
                    meta.metadata.insert(
                        session_metadata_keys::MODEL_FALLBACKS.to_string(),
                        ModelSpec::format_list(&fallbacks),
                    );
                    changed = true;
                }
            }
            ModelFieldPatch::PrependReset(_) => unreachable!(),
            ModelFieldPatch::SetResolved(fallbacks) => {
                let current = SessionModelConfig::from_metadata(&meta.metadata).expect("validated metadata");
                let mut unique = Vec::new();
                for model in fallbacks {
                    if current.primary.as_ref() != Some(&model) && !unique.contains(&model) {
                        unique.push(model);
                    }
                }
                let raw = ModelSpec::format_list(&unique);
                if meta.metadata.get(session_metadata_keys::MODEL_FALLBACKS) != Some(&raw) {
                    meta.metadata.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), raw);
                    changed = true;
                }
            }
            ModelFieldPatch::Prepend(mut fallbacks) => {
                let current = SessionModelConfig::from_metadata(&meta.metadata).expect("validated metadata");
                fallbacks.extend(current.fallbacks);
                let mut unique = Vec::new();
                for model in fallbacks {
                    if current.primary.as_ref() != Some(&model) && !unique.contains(&model) {
                        unique.push(model);
                    }
                }
                let raw = ModelSpec::format_list(&unique);
                if meta.metadata.get(session_metadata_keys::MODEL_FALLBACKS) != Some(&raw) {
                    meta.metadata.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), raw);
                    changed = true;
                }
            }
        }
        let meta = meta.clone();
        drop(sessions);
        self.release_internal(permit);
        Ok(StoreModelPatchOutcome { meta, changed })
    }

    async fn initialize_session_settings(
        &self,
        session_id: &SessionId,
        initializer: &dyn SessionSettingsInitializer,
    ) -> CoreResult<StoreModelPatchOutcome> {
        self.inner
            .initialize_session_settings_calls
            .fetch_add(1, Ordering::SeqCst);
        let lock = self
            .inner
            .locks
            .lock()
            .unwrap()
            .get(session_id)
            .cloned()
            .ok_or_else(|| missing_session(session_id))?;
        let permit = self.acquire_internal(&lock).await?;
        let current = self
            .inner
            .locks
            .lock()
            .unwrap()
            .get(session_id)
            .map_or(false, |current| Arc::ptr_eq(current, &lock));
        if !current {
            self.release_internal(permit);
            return Err(missing_session(session_id));
        }
        let outcome = {
            let mut sessions = self.inner.sessions.lock().unwrap();
            let Some(meta) = sessions.get_mut(session_id) else {
                drop(sessions);
                self.release_internal(permit);
                return Err(missing_session(session_id));
            };
            match initialize_session_settings_meta(meta, initializer) {
                Ok(Some(merged)) => {
                    *meta = merged.clone();
                    Ok(StoreModelPatchOutcome {
                        meta: merged,
                        changed: true,
                    })
                }
                Ok(None) => Ok(StoreModelPatchOutcome {
                    meta: meta.clone(),
                    changed: false,
                }),
                Err(error) => Err(error),
            }
        };
        self.release_internal(permit);
        outcome
    }

    async fn delete_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<StoreDeleteOutcome> {
        let lock = {
            let sessions = self.inner.sessions.lock().unwrap();
            if !sessions.contains_key(session_id) {
                return Ok(StoreDeleteOutcome::NotFound);
            }
            self.inner.locks.lock().unwrap().get(session_id).cloned()
        };
        let Some(lock) = lock else {
            return Ok(StoreDeleteOutcome::NotFound);
        };
        let permit = self.acquire_internal(&lock).await?;
        let removed = {
            let mut sessions = self.inner.sessions.lock().unwrap();
            let mut locks = self.inner.locks.lock().unwrap();
            if locks
                .get(session_id)
                .map_or(false, |current| Arc::ptr_eq(current, &lock))
            {
                let removed = sessions.remove(session_id).is_some();
                if removed {
                    locks.remove(session_id);
                }
                removed
            } else {
                false
            }
        };
        if removed {
            self.inner
                .messages
                .lock()
                .unwrap()
                .retain(|(stored_session, _), _| stored_session != session_id);
            let _ = self
                .inner
                .turn_metrics
                .lock()
                .unwrap()
                .remove(session_id);
            self.inner
                .recoveries
                .lock()
                .unwrap()
                .retain(|(stored_session, _), _| stored_session != session_id);
            self.inner
                .prompt_caches
                .lock()
                .unwrap()
                .retain(|(stored_session, _), _| stored_session != session_id);
            self.inner
                .session_data
                .lock()
                .unwrap()
                .retain(|(stored_session, _, _, _), _| stored_session != session_id);
        }
        self.release_internal(permit);
        Ok(if removed {
            StoreDeleteOutcome::Deleted
        } else {
            StoreDeleteOutcome::NotFound
        })
    }


    async fn lease_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Arc<dyn rcode_protocol::SessionLease>> {
        self.inner
            .lease_session_calls
            .fetch_add(1, Ordering::SeqCst);
        let lock = self
            .inner
            .locks
            .lock()
            .unwrap()
            .get(session_id)
            .cloned()
            .ok_or_else(|| missing_session(session_id))?;
        let permit = Arc::clone(&lock)
            .acquire_owned()
            .await
            .map_err(|_| store_external("session lease is unavailable".to_string()))?;
        let current = self
            .inner
            .locks
            .lock()
            .unwrap()
            .get(session_id)
            .map_or(false, |current| Arc::ptr_eq(current, &lock));
        if !current {
            return Err(missing_session(session_id));
        }
        let lease_id = self.inner.next_lease_id.fetch_add(1, Ordering::SeqCst);
        self.inner.active_leases.fetch_add(1, Ordering::SeqCst);
        self.inner.lease_handles.lock().unwrap().push(lease_id);
        Ok(Arc::new(MemoryLease {
            lease_id,
            session_id: session_id.clone(),
            inner: Arc::clone(&self.inner),
            permit: Mutex::new(Some(permit)),
        }))
    }
}

struct MemoryLease {
    lease_id: usize,
    session_id: SessionId,
    inner: Arc<StoreInner>,
    permit: Mutex<Option<tokio::sync::OwnedSemaphorePermit>>,
}

impl MemoryLease {
    fn ensure_active(&self) -> CoreResult<()> {
        if self.permit.lock().unwrap().is_none() {
            return Err(store_external(format!(
                "session lease already released: {}",
                self.session_id.0
            )));
        }
        Ok(())
    }

    fn record(&self, operation: &'static str, agent_id: &AgentId) {
        self.inner.lease_ops.lock().unwrap().push(LeaseOp {
            lease_id: self.lease_id,
            agent_id: agent_id.clone(),
            operation,
        });
    }
}

impl Drop for MemoryLease {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.lock().unwrap().take() {
            drop(permit);
            self.inner.active_leases.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

fn data_expectation_matches(
    expectation: DataExpectation,
    current: Option<&DataEntry>,
) -> bool {
    match expectation {
        DataExpectation::Any => true,
        DataExpectation::Absent => current.is_none(),
        DataExpectation::Revision(revision) => {
            current.is_some_and(|entry| entry.revision == revision)
        }
    }
}

fn validate_data_key(key: &str) -> CoreResult<()> {
    if key.is_empty() || key.len() > rcode_protocol::DATA_KEY_MAX_BYTES || key.contains('\0') {
        return Err(store_external("invalid session data key".to_string()));
    }
    Ok(())
}

fn validate_data_value(value: &serde_json::Value) -> CoreResult<()> {
    let encoded = serde_json::to_vec(value)
        .map_err(|_| store_external("session data value is not JSON".to_string()))?;
    if encoded.len() > rcode_protocol::DATA_VALUE_MAX_BYTES {
        return Err(store_external("session data value exceeds limit".to_string()));
    }
    Ok(())
}

#[async_trait]
impl rcode_protocol::SessionLease for MemoryLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn route_metadata(&self) -> CoreResult<SessionMeta> {
        self.ensure_active()?;
        self.inner.sessions.lock().unwrap().get(&self.session_id).cloned()
            .ok_or_else(|| missing_session(&self.session_id))
    }

    async fn patch_route_preference(
        &self,
        expected: Option<rcode_protocol::RoutePreference>,
        replacement: rcode_protocol::RoutePreference,
    ) -> CoreResult<(SessionMeta, bool)> {
        self.ensure_active()?;
        let mut sessions = self.inner.sessions.lock().unwrap();
        let meta = sessions.get_mut(&self.session_id).ok_or_else(|| missing_session(&self.session_id))?;
        let matched = rcode_protocol::patch_route_preference(meta, expected.as_ref(), &replacement)?;
        Ok((meta.clone(), matched))
    }

    async fn restore_route_preference(
        &self,
        expected: rcode_protocol::RoutePreference,
        replacement: Option<rcode_protocol::RoutePreference>,
    ) -> CoreResult<(SessionMeta, bool)> {
        self.ensure_active()?;
        let mut sessions = self.inner.sessions.lock().unwrap();
        let meta = sessions.get_mut(&self.session_id).ok_or_else(|| missing_session(&self.session_id))?;
        let matched = rcode_protocol::restore_route_preference(meta, &expected, replacement.as_ref())?;
        Ok((meta.clone(), matched))
    }

    async fn append_message(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<()> {
        self.ensure_active()?;
        self.record("append", agent_id);
        if !self
            .inner
            .sessions
            .lock()
            .unwrap()
            .contains_key(&self.session_id)
        {
            return Err(missing_session(&self.session_id));
        }
        self.inner
            .messages
            .lock()
            .unwrap()
            .entry((self.session_id.clone(), agent_id.clone()))
            .or_default()
            .push(message);
        Ok(())
    }

    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        self.ensure_active()?;
        self.record("load", agent_id);
        if !self
            .inner
            .sessions
            .lock()
            .unwrap()
            .contains_key(&self.session_id)
        {
            return Err(missing_session(&self.session_id));
        }
        Ok(self
            .inner
            .messages
            .lock()
            .unwrap()
            .get(&(self.session_id.clone(), agent_id.clone()))
            .cloned()
            .unwrap_or_default())
    }

    async fn fork_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()> {
        self.ensure_active()?;
        self.record("fork-source", source_agent);
        self.record("fork-target", target_agent);
        if !self
            .inner
            .sessions
            .lock()
            .unwrap()
            .contains_key(&self.session_id)
        {
            return Err(missing_session(&self.session_id));
        }
        let snapshot = self
            .inner
            .messages
            .lock()
            .unwrap()
            .get(&(self.session_id.clone(), source_agent.clone()))
            .cloned()
            .unwrap_or_default();
        self.inner
            .messages
            .lock()
            .unwrap()
            .insert((self.session_id.clone(), target_agent.clone()), snapshot);
        self.inner.forks.lock().unwrap().push((
            self.session_id.clone(),
            source_agent.clone(),
            target_agent.clone(),
        ));
        Ok(())
    }
    async fn fork_child_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
        active_call_ids: Option<Arc<[String]>>,
    ) -> CoreResult<()> {
        self.ensure_active()?;
        self.record("fork-source", source_agent);
        self.record("fork-target", target_agent);
        if !self
            .inner
            .sessions
            .lock()
            .unwrap()
            .contains_key(&self.session_id)
        {
            return Err(missing_session(&self.session_id));
        }
        let source = self
            .inner
            .messages
            .lock()
            .unwrap()
            .get(&(self.session_id.clone(), source_agent.clone()))
            .cloned()
            .unwrap_or_default();
        let prefix =
            rcode_protocol::child_history_prefix(&source, active_call_ids.as_deref())
                .map_err(store_external)?;
        let snapshot = prefix.to_vec();
        self.inner
            .messages
            .lock()
            .unwrap()
            .insert((self.session_id.clone(), target_agent.clone()), snapshot);
        self.inner.forks.lock().unwrap().push((
            self.session_id.clone(),
            source_agent.clone(),
            target_agent.clone(),
        ));
        Ok(())
    }


    async fn load_prompt_cache(
        &self,
        agent_id: &AgentId,
    ) -> CoreResult<Vec<SessionPromptCache>> {
        self.ensure_active()?;
        self.record("load-prompt-cache", agent_id);
        let load_gate = self.inner.prompt_cache_load_gate.lock().unwrap().take();
        if let Some((gate, entered, dropped)) = load_gate {
            entered.open();
            let _drop_signal = PromptCacheLoadDropSignal(dropped);
            gate.wait().await;
        }
        if let Some(message) = self.inner.prompt_cache_load_error.lock().unwrap().clone() {
            return Err(store_external(message));
        }
        if !self
            .inner
            .sessions
            .lock()
            .unwrap()
            .contains_key(&self.session_id)
        {
            return Err(missing_session(&self.session_id));
        }
        Ok(self
            .inner
            .prompt_caches
            .lock()
            .unwrap()
            .get(&(self.session_id.clone(), agent_id.clone()))
            .cloned()
            .unwrap_or_default())
    }

    async fn store_prompt_cache(
        &self,
        agent_id: &AgentId,
        records: &[SessionPromptCache],
    ) -> CoreResult<bool> {
        self.ensure_active()?;
        self.record("store-prompt-cache", agent_id);
        if let Some(message) = self.inner.prompt_cache_store_error.lock().unwrap().clone() {
            return Err(store_external(message));
        }
        if !self
            .inner
            .sessions
            .lock()
            .unwrap()
            .contains_key(&self.session_id)
        {
            return Err(missing_session(&self.session_id));
        }
        let mut caches = self.inner.prompt_caches.lock().unwrap();
        let stored = caches
            .entry((self.session_id.clone(), agent_id.clone()))
            .or_default();
        for record in records {
            if let Some(existing) = stored
                .iter_mut()
                .find(|existing| existing.binding == record.binding)
            {
                *existing = record.clone();
            } else {
                stored.push(record.clone());
            }
        }
        Ok(true)
    }

    async fn record_turn_metrics(&self, record: &TurnMetricsRecord) -> CoreResult<bool> {
        self.ensure_active()?;
        if self.inner.metrics_unsupported.load(Ordering::SeqCst) {
            return Ok(false);
        }
        if let Some(message) = self.inner.metrics_error.lock().unwrap().clone() {
            return Err(store_external(message));
        }
        let mut records = self.inner.turn_metrics.lock().unwrap();
        let session_records = records.entry(self.session_id.clone()).or_default();
        if session_records
            .iter()
            .any(|existing| existing.record_id == record.record_id)
        {
            return Ok(false);
        }
        session_records.push(record.clone());
        Ok(true)
    }

    async fn summarize_turn_metrics(&self) -> CoreResult<Option<TurnMetricsSummary>> {
        self.ensure_active()?;
        if self.inner.metrics_unsupported.load(Ordering::SeqCst) {
            return Ok(None);
        }
        if let Some(message) = self.inner.metrics_read_error.lock().unwrap().clone() {
            return Err(store_external(message));
        }
        let records = self
            .inner
            .turn_metrics
            .lock()
            .unwrap()
            .get(&self.session_id)
            .cloned()
            .unwrap_or_default();
        let mut summary = TurnMetricsSummary {
            subagent_totals: Some(TurnMetricsTotals::default()),
            ..TurnMetricsSummary::default()
        };
        if records.is_empty() {
            return Ok(Some(summary));
        }
        for record in &records {
            summary.push(record);
        }
        Ok(Some(summary))
    }

    async fn register_child_conversation(
        &self,
        child: &ChildConversation,
    ) -> CoreResult<bool> {
        self.ensure_active()?;
        let key = (self.session_id.clone(), child.child_agent_id.clone());
        let mut children = self.inner.children.lock().unwrap();
        match children.get(&key) {
            Some(existing)
                if existing.child_agent_id == child.child_agent_id
                    && existing.parent_agent_id == child.parent_agent_id
                    && existing.role == child.role
                    && existing.title == child.title
                    && existing.context_mode == child.context_mode
                    && existing.created_at == child.created_at =>
            {
                Ok(true)
            }
            Some(_) => Err(store_external("conflicting child registration".to_string())),
            None => {
                children.insert(key, child.clone());
                Ok(true)
            }
        }
    }

    async fn register_named_child_conversation(
        &self,
        child: &ChildConversation,
        fork: Option<(&AgentId, Option<Arc<[String]>>)>,
    ) -> CoreResult<bool> {
        self.ensure_active()?;
        if self
            .inner
            .named_child_registration_unsupported
            .load(Ordering::SeqCst)
        {
            return Ok(false);
        }
        let key = (self.session_id.clone(), child.child_agent_id.clone());
        let mut children = self.inner.children.lock().unwrap();
        if let Some(existing) = children.get(&key) {
            if existing.child_agent_id == child.child_agent_id
                && existing.parent_agent_id == child.parent_agent_id
                && existing.role == child.role
                && existing.title == child.title
                && existing.context_mode == child.context_mode
                && existing.created_at == child.created_at
            {
                return Ok(true);
            }
            return Err(store_external("conflicting child registration".to_string()));
        }
        let title = child
            .title
            .as_deref()
            .map(str::trim)
            .filter(|title| !title.is_empty());
        if let Some(title) = title {
            let conflict = children.iter().any(|((session_id, _), existing)| {
                session_id == &self.session_id
                    && existing
                        .title
                        .as_deref()
                        .map(str::trim)
                        .filter(|title| !title.is_empty())
                        == Some(title)
            });
            if conflict {
                return Err(store_external("conflicting child title".to_string()));
            }
        }
        if let Some((source, active_call_ids)) = fork {
            if source == &child.child_agent_id {
                return Err(store_external(
                    "child fork source and target must differ".to_string(),
                ));
            }
            let mut messages = self.inner.messages.lock().unwrap();
            let source_history = messages
                .get(&(self.session_id.clone(), source.clone()))
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let prefix =
                rcode_protocol::child_history_prefix(source_history, active_call_ids.as_deref())
                    .map_err(store_external)?
                    .to_vec();
            messages.insert(
                (self.session_id.clone(), child.child_agent_id.clone()),
                prefix,
            );
            drop(messages);
            self.record("fork-source", source);
            self.record("fork-target", &child.child_agent_id);
            self.inner.forks.lock().unwrap().push((
                self.session_id.clone(),
                source.clone(),
                child.child_agent_id.clone(),
            ));
        }
        children.insert(key, child.clone());
        Ok(true)
    }
    async fn record_child_resume(
        &self,
        child_agent_id: &AgentId,
        resumed_at: u64,
    ) -> CoreResult<bool> {
        self.ensure_active()?;
        let key = (self.session_id.clone(), child_agent_id.clone());
        let mut children = self.inner.children.lock().unwrap();
        let child = children
            .get_mut(&key)
            .ok_or_else(|| store_external("child conversation is not registered".to_string()))?;
        child.resumed_at = Some(resumed_at);
        Ok(true)
    }

    async fn load_child_conversation(
        &self,
        child_agent_id: &AgentId,
    ) -> CoreResult<Option<ChildConversation>> {
        self.ensure_active()?;
        Ok(self
            .inner
            .children
            .lock()
            .unwrap()
            .get(&(self.session_id.clone(), child_agent_id.clone()))
            .cloned())
    }
    async fn list_child_conversations(&self) -> CoreResult<Option<Vec<ChildConversation>>> {
        self.ensure_active()?;
        let mut registrations: Vec<_> = self
            .inner
            .children
            .lock()
            .unwrap()
            .iter()
            .filter(|((session_id, _), _)| session_id == &self.session_id)
            .map(|(_, registration)| registration.clone())
            .collect();
        registrations.sort_by(|left, right| {
            left.child_agent_id.0.cmp(&right.child_agent_id.0)
        });
        Ok(Some(registrations))
    }

    async fn load_agent_recovery(
        &self,
        agent_id: &AgentId,
    ) -> CoreResult<Option<AgentRecovery>> {
        self.ensure_active()?;
        self.record("load_recovery", agent_id);
        Ok(self
            .inner
            .recoveries
            .lock()
            .unwrap()
            .get(&(self.session_id.clone(), agent_id.clone()))
            .cloned())
    }

    async fn store_agent_recovery(
        &self,
        agent_id: &AgentId,
        recovery: &AgentRecovery,
    ) -> CoreResult<bool> {
        self.ensure_active()?;
        self.record("store_recovery", agent_id);
        let gate = {
            let mut slot = self.inner.recovery_store_gate.lock().unwrap();
            match slot.as_ref() {
                Some((target, _, _)) if target == agent_id => slot.take(),
                _ => None,
            }
        };
        if let Some((_, entered, release)) = gate {
            entered.open();
            release.wait().await;
        }
        let failure = {
            let slot = self.inner.recovery_store_error.lock().unwrap();
            slot.as_ref()
                .filter(|(target, _)| target == agent_id)
                .map(|(_, message)| store_external(message.clone()))
        };
        if let Some(error) = failure {
            return Err(error);
        }
        recovery.validate_for(&self.session_id, agent_id)?;
        self.inner
            .recoveries
            .lock()
            .unwrap()
            .insert((self.session_id.clone(), agent_id.clone()), recovery.clone());
        Ok(true)
    }

    async fn data_get(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<Option<DataEntry>> {
        self.ensure_active()?;
        validate_data_key(key)?;
        if let Some(message) = self.inner.data_get_error.lock().unwrap().clone() {
            return Err(store_external(message));
        }
        if !self
            .inner
            .sessions
            .lock()
            .unwrap()
            .contains_key(&self.session_id)
        {
            return Err(missing_session(&self.session_id));
        }
        Ok(self
            .inner
            .session_data
            .lock()
            .unwrap()
            .get(&(self.session_id.clone(), owner.clone(), namespace.clone(), key.to_string()))
            .cloned())
    }

    async fn data_contains(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<bool> {
        Ok(self.data_get(owner, namespace, key).await?.is_some())
    }

    async fn data_keys(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
    ) -> CoreResult<Vec<String>> {
        self.ensure_active()?;
        if !self
            .inner
            .sessions
            .lock()
            .unwrap()
            .contains_key(&self.session_id)
        {
            return Err(missing_session(&self.session_id));
        }
        let mut keys: Vec<String> = self
            .inner
            .session_data
            .lock()
            .unwrap()
            .keys()
            .filter(|(session, stored_owner, stored_namespace, _)| {
                session == &self.session_id
                    && stored_owner == owner
                    && stored_namespace == namespace
            })
            .map(|(_, _, _, key)| key.clone())
            .collect();
        keys.sort();
        Ok(keys)
    }

    async fn data_set(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: serde_json::Value,
    ) -> CoreResult<DataMutationOutcome> {
        self.ensure_active()?;
        validate_data_key(key)?;
        validate_data_value(&value)?;
        if let Some(message) = self.inner.data_set_error.lock().unwrap().clone() {
            return Err(store_external(message));
        }
        if !self
            .inner
            .sessions
            .lock()
            .unwrap()
            .contains_key(&self.session_id)
        {
            return Err(missing_session(&self.session_id));
        }
        if self.inner.data_conflict_on_next.swap(false, Ordering::SeqCst) {
            let current = self
                .inner
                .session_data
                .lock()
                .unwrap()
                .get(&(
                    self.session_id.clone(),
                    owner.clone(),
                    namespace.clone(),
                    key.to_string(),
                ))
                .cloned();
            return Ok(DataMutationOutcome::Conflict { current });
        }
        let map_key = (
            self.session_id.clone(),
            owner.clone(),
            namespace.clone(),
            key.to_string(),
        );
        let mut data = self.inner.session_data.lock().unwrap();
        let current = data.get(&map_key).cloned();
        if !data_expectation_matches(expectation, current.as_ref()) {
            return Ok(DataMutationOutcome::Conflict { current });
        }
        if current.as_ref().is_some_and(|entry| entry.value == value) {
            return Ok(DataMutationOutcome::Unchanged);
        }
        if current.is_none() {
            let count = data
                .keys()
                .filter(|(session, stored_owner, stored_namespace, _)| {
                    session == &self.session_id
                        && stored_owner == owner
                        && stored_namespace == namespace
                })
                .count();
            if count >= rcode_protocol::DATA_NAMESPACE_MAX_KEYS {
                return Err(store_external("session data namespace key limit reached".to_string()));
            }
        }
        let revision = current
            .map(|entry| entry.revision)
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| store_external("session data revision overflow".to_string()))?;
        let entry = DataEntry { value, revision };
        data.insert(map_key, entry.clone());
        Ok(DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Set(entry),
        }))
    }

    async fn data_remove(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        self.ensure_active()?;
        validate_data_key(key)?;
        if !self
            .inner
            .sessions
            .lock()
            .unwrap()
            .contains_key(&self.session_id)
        {
            return Err(missing_session(&self.session_id));
        }
        let map_key = (
            self.session_id.clone(),
            owner.clone(),
            namespace.clone(),
            key.to_string(),
        );
        let mut data = self.inner.session_data.lock().unwrap();
        let current = data.get(&map_key).cloned();
        if !data_expectation_matches(expectation, current.as_ref()) {
            return Ok(DataMutationOutcome::Conflict { current });
        }
        if data.remove(&map_key).is_none() {
            return Ok(DataMutationOutcome::Unchanged);
        }
        Ok(DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Removed,
        }))
    }

    async fn data_clear(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
    ) -> CoreResult<DataMutationOutcome> {
        self.ensure_active()?;
        if !self
            .inner
            .sessions
            .lock()
            .unwrap()
            .contains_key(&self.session_id)
        {
            return Err(missing_session(&self.session_id));
        }
        let mut data = self.inner.session_data.lock().unwrap();
        let before = data.len();
        data.retain(|(session, stored_owner, stored_namespace, _), _| {
            !(session == &self.session_id
                && stored_owner == owner
                && stored_namespace == namespace)
        });
        let removed = before - data.len();
        if removed == 0 {
            return Ok(DataMutationOutcome::Unchanged);
        }
        Ok(DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Cleared { removed },
        }))
    }

    async fn release(&self) -> CoreResult<()> {
        let permit = self.permit.lock().unwrap().take();
        if let Some(permit) = permit {
            drop(permit);
            self.inner.active_leases.fetch_sub(1, Ordering::SeqCst);
            self.inner.lease_releases.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

/// Test-only extension that enables providers during the normal Engine initialization phase.
#[derive(Default)]
pub struct TestProviderPlugin {
    pending: Mutex<Vec<Arc<dyn LlmProvider>>>,
    owners: Mutex<HashMap<String, ProviderOwner>>,
    registry: Mutex<Option<Arc<ProviderRegistry>>>,
}

impl TestProviderPlugin {
    pub fn declare_provider(&self, provider: Arc<dyn LlmProvider>) {
        self.pending.lock().unwrap().push(provider);
    }

    pub fn replace_provider(&self, provider: Arc<dyn LlmProvider>) -> CoreResult<()> {
        let id = provider.id();
        let owners = self.owners.lock().unwrap();
        let owner = owners.get(id).ok_or_else(|| CoreError::External {
            extension: "agent_runtime_test_provider".to_string(),
            message: format!("provider owner was not declared: {id}"),
        })?;
        let registry = self.registry.lock().unwrap();
        owner.replace_all(registry.as_ref().unwrap().generation(), vec![provider])
    }

    pub fn disable_provider(&self, id: &str) -> CoreResult<()> {
        let owners = self.owners.lock().unwrap();
        let owner = owners.get(id).ok_or_else(|| CoreError::External {
            extension: "agent_runtime_test_provider".to_string(),
            message: format!("provider owner was not declared: {id}"),
        })?;
        let registry = self.registry.lock().unwrap();
        owner.replace_all(registry.as_ref().unwrap().generation(), Vec::new())
    }
}

#[async_trait]
impl Extension for TestProviderPlugin {
    fn name(&self) -> &str {
        "agent_runtime_test_provider"
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.get_or_init_service::<ProviderRegistry, _>(|| {
            Arc::new(ProviderRegistry::new(scope))
        });
        let pending = self.pending.lock().unwrap();
        let mut owners = self.owners.lock().unwrap();
        for provider in pending.iter() {
            let id = provider.id().to_string();
            let declared_id = id.clone();
            let owner = registry.claim_owner(
                &format!("agent_runtime_test_provider_{id}"),
                ProviderDeclaration::physical(move |_| {
                    Ok(vec![(declared_id.clone(), declared_id.clone())])
                }),
            )?;
            owners.insert(id, owner);
        }
        *self.registry.lock().unwrap() = Some(registry);
        Ok(())
    }

    async fn post_init(&self, _scope: &Scope) -> CoreResult<()> {
        let owners = self.owners.lock().unwrap();
        let registry = self.registry.lock().unwrap();
        let registry = registry.as_ref().unwrap();
        registry.publish_initial()?;
        for provider in self.pending.lock().unwrap().drain(..) {
            owners.get(provider.id()).unwrap().replace_all(registry.generation(), vec![provider])?;
        }
        Ok(())
    }
}


const CONFIG_SOURCE_COORDINATOR: &str = "agent_runtime_test_config_source";

/// Minimal source-coordinator fixture that proposes through the privately bound authority.
#[derive(Clone, Default)]
pub struct TestConfigSource {
    authority: Arc<Mutex<Option<ConfigSourceAuthority>>>,
}

impl TestConfigSource {
    pub async fn propose_reload(
        &self,
        scope: &Scope,
        desired: ConfigDocument,
    ) -> CoreResult<ConfigReloadOutcome> {
        let authority = self
            .authority
            .lock()
            .expect("config source authority lock")
            .clone()
            .ok_or_else(|| {
                CoreError::Config("config source authority was not bound".to_string())
            })?;
        authority.propose_reload(scope, desired).await
    }
}

#[async_trait]
impl Extension for TestConfigSource {
    fn name(&self) -> &str {
        CONFIG_SOURCE_COORDINATOR
    }

    fn bind_config_source(&self, authority: ConfigSourceAuthority) -> CoreResult<()> {
        let mut slot = self
            .authority
            .lock()
            .expect("config source authority lock");
        if slot.is_some() {
            return Err(CoreError::Config(
                "config source authority was already bound".to_string(),
            ));
        }
        *slot = Some(authority);
        Ok(())
    }
}

// --- Harness ---

pub struct Harness {
    _engine: Engine,
    pub root: Scope,
    pub extension: Arc<dyn Extension>,
    pub config_source: TestConfigSource,
    pub providers: Arc<ProviderRegistry>,
    pub provider_plugin: Arc<TestProviderPlugin>,
    pub tools: Arc<ToolRegistry>,
    pub controller: Arc<dyn SessionController>,
    pub spawner: Arc<dyn SubagentSpawner>,
    run_task: Option<tokio::task::JoinHandle<CoreResult<()>>>,
}

impl Harness {
    pub async fn start<F>(config: &AgentRuntimeConfig, setup: F) -> Self
    where
        F: FnOnce(&Scope, &Arc<TestProviderPlugin>, &Arc<ToolRegistry>),
    {
        Self::start_with_config_source(config, TestConfigSource::default(), setup).await
    }

    pub async fn start_with_config_source<F>(
        config: &AgentRuntimeConfig,
        config_source: TestConfigSource,
        setup: F,
    ) -> Self
    where
        F: FnOnce(&Scope, &Arc<TestProviderPlugin>, &Arc<ToolRegistry>),
    {
        let extension = create_extension().expect("agent runtime factory");
        let provider_plugin = Arc::new(TestProviderPlugin::default());
        let provider_plugin_extension: Arc<dyn Extension> = provider_plugin.clone();
        let engine = EngineBuilder::new()
            .register_arc(provider_plugin_extension)
            .expect("register test provider plugin")
            .register_arc(Arc::new(config_source.clone()))
            .expect("register test config source")
            .register_arc(Arc::clone(&extension))
            .expect("register agent runtime")
            .with_initial_config(config_document(config))
            .with_config_source_coordinator(CONFIG_SOURCE_COORDINATOR)
            .build()
            .expect("build test engine");
        let root = engine.root_scope();
        let tools = Arc::new(ToolRegistry::new());
        root.register_service::<ToolRegistry>(Arc::clone(&tools))
            .expect("tool registry service");
        setup(&root, &provider_plugin, &tools);

        engine.init().await.expect("engine init");
        let providers = root
            .require_service::<ProviderRegistry>()
            .expect("provider registry service");
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller service");
        let spawner = root
            .require_service::<dyn SubagentSpawner>()
            .expect("subagent spawner service");

        let run_scope = root.clone();
        let run_extension = Arc::clone(&extension);
        let run_task = tokio::spawn(async move { run_extension.run(run_scope).await });

        Self {
            _engine: engine,
            root,
            extension,
            config_source,
            providers,
            provider_plugin,
            tools,
            controller,
            spawner,
            run_task: Some(run_task),
        }
    }

    pub async fn stop(mut self) {
        self.root.cancel();
        if let Some(run_task) = self.run_task.take() {
            let _ = run_task.await;
        }
        self.extension
            .shutdown(&self.root)
            .await
            .expect("agent runtime shutdown");
    }


    pub async fn create_session(&self) -> SessionMeta {
        self.controller
            .create_session(operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
            .await
            .expect("create session")
            .outcome.meta
    }

    /// Drives one graceful-quiescence phase through the extension's public lifecycle contract.
    pub async fn quiesce(&self, phase: QuiescePhase) {
        self.extension
            .quiesce(&self.root, phase)
            .await
            .expect("agent runtime quiesce phase");
    }

    pub fn subscribe<T: Send + Sync + 'static>(&self, topic: &EventTopic<T>) -> EventReceiver<T> {
        self.root
            .event_bus()
            .subscribe(topic, ScopeFilter::All)
            .expect("subscribe")
    }

    pub fn observe<T: Send + Sync + 'static>(&self, topic: &EventTopic<T>) -> EventReceiver<T> {
        self.root
            .event_bus()
            .subscribe_observer(topic, ScopeFilter::All)
            .expect("observe")
    }

    pub async fn publish<T: Send + Sync + 'static>(&self, topic: &EventTopic<T>, payload: T) {
        self.root
            .event_bus()
            .publish(topic, &self.root, "test", None, payload)
            .await
            .expect("publish event");
    }

    pub async fn submit(&self, session: &SessionId, turn: &str, input: &str) {
        let operation_id = operation_id();
        self.submit_with_operation_id(session, turn, input, Some(operation_id))
            .await;
    }

    pub async fn submit_with_operation_id(
        &self,
        session: &SessionId,
        turn: &str,
        input: &str,
        operation_id: Option<OperationId>,
    ) {
        self.publish(
            &topics::SESSION_TURN_SUBMITTED,
            TurnSubmittedEvent { session_id: session.clone(),
            turn_id: TurnId::new(turn),
            input: input.to_string(), images: Vec::new(), source_frontend: "test".to_string(), source: OperationSource::Internal,
            operation_id, },
        )
        .await;
    }

    pub async fn next_completion(
        receiver: &mut EventReceiver<rcode_protocol::TurnCompletedEvent>,
        turn_id: &TurnId,
    ) -> rcode_protocol::TurnCompletedEvent {
        loop {
            let envelope = receiver.recv().await.expect("turn completed channel closed");
            if &envelope.payload.turn_id == turn_id {
                return (*envelope.payload).clone();
            }
        }
    }

    /// Registers an executor service; the runtime resolves it per turn through the caller scope.
    pub fn register_executor(&self, executor: Arc<dyn ToolExecutor>) {
        self.root
            .register_service::<dyn ToolExecutor>(executor)
            .expect("tool executor service");
    }

    /// Registers an external session store service (`AGT-DEC-02` upgrade path).
    pub fn register_store(&self, store: Arc<dyn SessionStore>) {
        self.root
            .register_service::<dyn SessionStore>(store)
            .expect("session store service");
    }
}

// --- Shared test state helpers ---

#[derive(Default)]
pub struct Counter {
    value: AtomicUsize,
}

impl Counter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn increment(&self) -> usize {
        self.value.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn decrement(&self) -> usize {
        self.value.fetch_sub(1, Ordering::SeqCst) - 1
    }

    pub fn get(&self) -> usize {
        self.value.load(Ordering::SeqCst)
    }
}

/// Mimics `AtomicBool` peaking without a separate crate; used by concurrency tests.
#[derive(Default)]
pub struct Peak {
    value: AtomicUsize,
}

impl Peak {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn observe(&self, value: usize) {
        self.value.fetch_max(value, Ordering::SeqCst);
    }

    pub fn get(&self) -> usize {
        self.value.load(Ordering::SeqCst)
    }
}
