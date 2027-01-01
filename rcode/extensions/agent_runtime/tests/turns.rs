//! `AGT-ACC-01`, `AGT-ACC-02`, `AGT-API-04`: concurrent session isolation, the multi-iteration
//! tool loop, mailbox delivery, ordered hooks/events, streaming, and LLM error handling.

mod common;

use common::{
    as_cache_provider, as_executor, as_provider, as_store, within, wait_until, FakeExecutor,
    FakeProvider, Gate, Harness, MemoryStore, PromptCacheOutcome, PromptCacheProvider,
    PromptCacheRespond, Respond,
};
use rcode_agent_runtime::{AgentRuntimeConfig, TimeContextMode};
use rcode_core::{
    BoxFuture, CoreError, CoreResult, HookOutcome, Scope, ScopeFilter, StateKey,
};
use rcode_protocol::{
    hooks, keys, topics, ActivityStatus, AgentId, AgentMailboxMessage, ContextMode, DialogMessage,
    FinishReason, LlmErrorHookPayload, LlmEventStream, LlmProvider, LlmRequest, LlmRequestHookPayload,
    LlmResponse, LlmResponseHookPayload, LlmStreamEvent, NativeContinuationCapability,
    NativeContinuationDialect, PromptCacheBinding, PromptCacheCandidate, PromptCacheStrategy,
    PromptCacheStreamCandidate, ProviderContinuation, Role, SessionId, SessionStore,
    SubagentSpawner, ThinkingDisplay, TokenMeasurements, Tool, ToolCallRequest, ToolCallResult,
    ToolDefinition, ToolExecutor, ToolReservation, ToolVisibility, TurnCompleteHookPayload,
    TurnCompletionStatus, TurnDisplayAnchorKind, TurnId,
    TurnInputHookPayload, TurnMetricsRecord, TurnMetricsTotals, TurnMetricsView, WorkspacePolicy,
    FilePolicy, ShellPolicy, BGTASK_KEY, BGTASK_REPORT_KEY, PROVIDER_CONTINUATION_KEY, THINKING_DISPLAY_KEY,
    TOOL_PRESENTATION_KEY, TURN_DISPLAY_ANCHOR_KEY,
};
use rcode_protocol::{
    ContextDecision, ContextDecisionAction, ContextDecisionReason, ContextDispatchTrace,
    ContextExecution, ContextManager, ContextProjection, ContextRequestCounts, ContextRuntime,
    ContextStatus,
};
use sha2::{Digest, Sha256};
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const HOOK_LOG: StateKey<Arc<Mutex<Vec<String>>>> =
    StateKey::new("test.agent_runtime.hook_log");
const HOOK_REQUESTS: StateKey<Arc<Mutex<Vec<LlmRequest>>>> =
    StateKey::new("test.agent_runtime.hook_requests");

const HOOK_METRICS_RETARGET: StateKey<Arc<Mutex<bool>>> =
    StateKey::new("test.agent_runtime.hook_metrics_retarget");


fn push_hook_log(scope: &Scope, entry: &str) -> CoreResult<()> {
    if let Some(log) = scope.get_inherited(&HOOK_LOG)? {
        log.lock().unwrap().push(entry.to_string());
    }
    Ok(())
}

fn record_llm_request<'a>(
    scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(requests) = scope.get_inherited(&HOOK_REQUESTS)? {
            requests.lock().unwrap().push(payload.request.clone());
        }
        Ok(HookOutcome::Continue)
    })
}

fn mutate_turn_anchor_test_response<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmResponseHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        match payload.turn_id.0.as_str() {
            "provider-error" | "provider-max-tokens" => {
                payload.response.finish_reason = FinishReason::Stop
            }
            "hook-tool-id" => {
                payload.response.message.tool_call_id = Some("forged".to_string())
            }
            "hook-wrong-role" => payload.response.message.role = Role::User,
            "eligible-final" => payload.response.finish_reason = FinishReason::Error,
            _ => {}
        }
        Ok(HookOutcome::Continue)
    })
}


fn remove_primary_tool_result<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.request.provider == "primary" {
            let mut removed = false;
            payload.request.messages.retain(|message| {
                if !removed && message.role == Role::Tool {
                    removed = true;
                    false
                } else {
                    true
                }
            });
        }
        Ok(HookOutcome::Continue)
    })
}

fn remove_latest_user_from_request<'a>(
    scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(index) = payload
            .request
            .messages
            .iter()
            .rposition(|message| message.role == Role::User)
        {
            payload.request.messages.remove(index);
        }
        if let Some(requests) = scope.get_inherited(&HOOK_REQUESTS)? {
            requests.lock().unwrap().push(payload.request.clone());
        }
        Ok(HookOutcome::Continue)
    })
}

fn short_circuit_tool_batch_after_first_result<'a>(
    scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload
            .request
            .messages
            .iter()
            .any(|message| message.role == Role::Tool)
        {
            let call = common::tool_call("hook-synthetic-call", "lookup", &[]);
            let response = common::tool_response("hook synthetic batch", vec![call]);
            payload.short_circuit_response = Some(response.clone());
            if let Some(requests) = scope.get_inherited(&HOOK_REQUESTS)? {
                requests.lock().unwrap().push(payload.request.clone());
            }
            if let Some(responses) = scope.get_inherited(&HOOK_SHORT_CIRCUIT_RESPONSES)? {
                responses.lock().unwrap().push(response);
            }
            return Ok(HookOutcome::ShortCircuit);
        }
        Ok(HookOutcome::Continue)
    })
}

fn short_circuit_text_after_first_result<'a>(
    scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload
            .request
            .messages
            .iter()
            .any(|message| message.role == Role::Tool)
        {
            let response = common::text_response("hook short-circuit answer");
            payload.short_circuit_response = Some(response.clone());
            if let Some(requests) = scope.get_inherited(&HOOK_REQUESTS)? {
                requests.lock().unwrap().push(payload.request.clone());
            }
            if let Some(responses) = scope.get_inherited(&HOOK_SHORT_CIRCUIT_RESPONSES)? {
                responses.lock().unwrap().push(response);
            }
            return Ok(HookOutcome::ShortCircuit);
        }
        Ok(HookOutcome::Continue)
    })
}


fn add_reserved_tool_result_markers_to_assistant<'a>(
    scope: &'a Scope,
    payload: &'a mut LlmResponseHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.response.message.extra.insert(
            rcode_protocol::TOOL_RESULT_IS_ERROR_KEY.to_string(),
            serde_json::json!(true),
        );
        payload.response.message.extra.insert(
            rcode_protocol::TOOL_RESULT_OUTCOME_KEY.to_string(),
            serde_json::json!(rcode_protocol::TOOL_RESULT_OUTCOME_UNKNOWN),
        );
        if let Some(responses) = scope.get_inherited(&HOOK_RESPONSES)? {
            responses.lock().unwrap().push(payload.response.clone());
        }
        Ok(HookOutcome::Continue)
    })
}


fn display_of(message: &DialogMessage) -> Option<ThinkingDisplay> {
    message
        .extra
        .get(THINKING_DISPLAY_KEY)
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}
fn turn_display_anchor(message: &DialogMessage) -> rcode_protocol::TurnDisplayAnchor {
    serde_json::from_value(
        message
            .extra
            .get(TURN_DISPLAY_ANCHOR_KEY)
            .expect("runtime display anchor persisted")
            .clone(),
    )
    .expect("valid runtime display anchor")
}

fn expected_display(turn: &str, text: &str) -> ThinkingDisplay {
    ThinkingDisplay {
        turn_id: TurnId::new(turn),
        text: text.to_string(),
    }
}

fn log_before_turn<'a>(
    scope: &'a Scope,
    _payload: &'a mut TurnInputHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        push_hook_log(scope, "before_turn")?;
        Ok(HookOutcome::Continue)
    })
}

fn log_llm_before<'a>(
    scope: &'a Scope,
    _payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        push_hook_log(scope, "llm_before")?;
        Ok(HookOutcome::Continue)
    })
}

fn log_llm_after<'a>(
    scope: &'a Scope,
    _payload: &'a mut LlmResponseHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        push_hook_log(scope, "llm_after")?;
        Ok(HookOutcome::Continue)
    })
}

fn log_after_turn<'a>(
    scope: &'a Scope,
    _payload: &'a mut TurnCompleteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        push_hook_log(scope, "after_turn")?;
        Ok(HookOutcome::Continue)
    })
}

fn forged_turn_metrics_view() -> TurnMetricsView {
    TurnMetricsView::from(TurnMetricsRecord {
        record_id: "hook-forged-record".to_string(),
        parent_record_id: None,
        agent_id: AgentId::new("hook-forged-agent"),
        turn_id: TurnId::new("hook-forged-turn"),
        status: TurnCompletionStatus::Failed,
        completed_at_ms: 0,
        duration_ms: 0,
        totals: TurnMetricsTotals::default(),
        intervals: Vec::new(),
        response_ledger: false,
    })
}

fn forge_turn_metrics<'a>(
    scope: &'a Scope,
    payload: &'a mut TurnCompleteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.event.turn_metrics = Some(forged_turn_metrics_view());
        if let Some(retarget) = scope.get_inherited(&HOOK_METRICS_RETARGET)? {
            if *retarget.lock().unwrap() {
                payload.event.turn_id = TurnId::new("hook-retargeted-turn");
            }
        }
        Ok(HookOutcome::Continue)
    })
}

fn short_circuit_turn<'a>(
    _scope: &'a Scope,
    payload: &'a mut TurnInputHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.short_circuit_reply = Some("cached-turn".to_string());
        Ok(HookOutcome::ShortCircuit)
    })
}

fn short_circuit_llm<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let mut response = common::text_response("cached-llm");
        response.request_output_duration_ns = NonZeroU64::new(23);
        payload.short_circuit_response = Some(response);
        Ok(HookOutcome::ShortCircuit)
    })
}

fn log_llm_error<'a>(
    scope: &'a Scope,
    _payload: &'a mut LlmErrorHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        push_hook_log(scope, "on_error")?;
        Ok(HookOutcome::Continue)
    })
}

fn text_responder(input_prefix: &'static str) -> Respond {
    Arc::new(
        move |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
            'static,
            CoreResult<LlmResponse>,
        > {
            let input = request
                .messages
                .iter()
                .rev()
                .find(|message| message.role == Role::User)
                .map(|message| message.content.clone())
                .unwrap_or_default();
            Box::pin(async move { Ok(common::text_response(&format!("{input_prefix}{input}"))) })
        },
    )
}

fn response_with_thinking(content: &str, thinking: &str) -> LlmResponse {
    let mut response = common::text_response(content);
    response.extra.insert(
        "thinking".to_string(),
        serde_json::Value::String(thinking.to_string()),
    );
    response
}

type StreamScript =
    Arc<dyn Fn(usize) -> Vec<CoreResult<LlmStreamEvent>> + Send + Sync>;

/// Provider that yields a per-call scripted stream so tests can place thinking deltas and
/// failures exactly where the retry/fallback gates inspect them.
struct ScriptedStreamProvider {
    id: String,
    script: StreamScript,
    requests: Mutex<Vec<LlmRequest>>,
    scopes: Mutex<Vec<Scope>>,
}

impl ScriptedStreamProvider {
    fn new(id: &str, script: StreamScript) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_string(),
            script,
            requests: Mutex::new(Vec::new()),
            scopes: Mutex::new(Vec::new()),
        })
    }

    fn call_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn request(&self, index: usize) -> LlmRequest {
        self.requests.lock().unwrap()[index].clone()
    }

    fn scope(&self, index: usize) -> Scope {
        self.scopes.lock().unwrap()[index].clone()
    }
}

#[async_trait::async_trait]
impl LlmProvider for ScriptedStreamProvider {
    fn id(&self) -> &str {
        &self.id
    }

    async fn complete(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::External {
            extension: "thinking-tests".to_string(),
            message: "scripted provider only streams".to_string(),
        })
    }

    async fn stream(&self, scope: &Scope, request: &LlmRequest) -> CoreResult<LlmEventStream> {
        let index = {
            let mut requests = self.requests.lock().unwrap();
            let index = requests.len();
            requests.push(request.clone());
            index
        };
        self.scopes.lock().unwrap().push(scope.clone());
        let events = (self.script)(index);
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

fn short_circuit_llm_with_thinking<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.short_circuit_response = Some(response_with_thinking("cached-llm", "cached-thought"));
        Ok(HookOutcome::ShortCircuit)
    })
}

fn add_completed_thinking<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmResponseHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.response.extra.insert(
            "thinking".to_string(),
            serde_json::Value::String("hook-added-thought".to_string()),
        );
        Ok(HookOutcome::Continue)
    })
}

fn mutate_request_output_timing<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmResponseHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.response.request_output_duration_ns = NonZeroU64::new(17);
        payload.response.message.content = "hook-mutated".to_string();
        Ok(HookOutcome::Continue)
    })
}

const HOOK_RESPONSES: StateKey<Arc<Mutex<Vec<LlmResponse>>>> =
    StateKey::new("test.agent_runtime.hook_responses");
const HOOK_SHORT_CIRCUIT_RESPONSES: StateKey<Arc<Mutex<Vec<LlmResponse>>>> =
    StateKey::new("test.agent_runtime.hook_short_circuit_responses");
const HOOK_RETARGET: StateKey<Arc<Mutex<Option<String>>>> =
    StateKey::new("test.agent_runtime.hook_retarget");

struct NativeTestProvider {
    id: String,
    capability: NativeContinuationCapability,
    responder: Respond,
    requests: Mutex<Vec<LlmRequest>>,
}

impl NativeTestProvider {
    fn new(
        id: &str,
        dialect: NativeContinuationDialect,
        scope: &str,
        responder: Respond,
    ) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_string(),
            capability: NativeContinuationCapability {
                dialect,
                scope: scope.to_string(),
            },
            responder,
            requests: Mutex::new(Vec::new()),
        })
    }

    fn call_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn request(&self, index: usize) -> LlmRequest {
        self.requests.lock().unwrap()[index].clone()
    }
}

#[async_trait::async_trait]
impl LlmProvider for NativeTestProvider {
    fn id(&self) -> &str {
        &self.id
    }

    fn native_continuation(&self) -> Option<NativeContinuationCapability> {
        Some(self.capability.clone())
    }

    async fn complete(&self, scope: &Scope, request: &LlmRequest) -> CoreResult<LlmResponse> {
        let index = {
            let mut requests = self.requests.lock().unwrap();
            let index = requests.len();
            requests.push(request.clone());
            index
        };
        (self.responder)(scope.clone(), request.clone(), index).await
    }

    async fn stream(&self, scope: &Scope, request: &LlmRequest) -> CoreResult<LlmEventStream> {
        let response = self.complete(scope, request).await?;
        let mut events: Vec<CoreResult<LlmStreamEvent>> = Vec::with_capacity(2);
        if !response.message.content.is_empty() {
            events.push(Ok(LlmStreamEvent::TextDelta(
                response.message.content.clone(),
            )));
        }
        events.push(Ok(LlmStreamEvent::Completed(response)));
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

fn as_native_provider(provider: Arc<NativeTestProvider>) -> Arc<dyn LlmProvider> {
    provider
}

struct LookupTestTool;

#[async_trait::async_trait]
impl Tool for LookupTestTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "lookup".to_string(),
            description: "lookup test tool".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _args: serde_json::Map<String, serde_json::Value>,
    ) -> CoreResult<String> {
        Err(CoreError::Config(
            "lookup tool must only run through the test executor".to_string(),
        ))
    }
}

fn native_prefix_digest(request: &LlmRequest, prefix_len: usize) -> String {
    let bytes = rcode_protocol::native_continuation_prefix_bytes(request, prefix_len)
        .expect("test native prefix serializes");
    let digest = Sha256::digest(bytes);
    let mut prefix = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        write!(prefix, "{byte:02x}").expect("write SHA-256 hex");
    }
    prefix
}

fn response_with_native_continuation(
    mut response: LlmResponse,
    request: &LlmRequest,
    capability: &NativeContinuationCapability,
) -> LlmResponse {
    let prefix = native_prefix_digest(request, request.messages.len());
    let continuation = ProviderContinuation {
        version: 1,
        provider: request.provider.clone(),
        model: request.model.clone(),
        dialect: capability.dialect,
        scope: capability.scope.clone(),
        payload: serde_json::json!({ "opaque": ["wire", 1] }),
        prefix,
    };
    response.message.extra.insert(
        PROVIDER_CONTINUATION_KEY.to_string(),
        serde_json::to_value(continuation).expect("test continuation serializes"),
    );
    response
}

fn native_text_responder(
    capability: NativeContinuationCapability,
    content: &'static str,
) -> Respond {
    Arc::new(
        move |_scope: Scope,
              request: LlmRequest,
              _index: usize|
              -> BoxFuture<'static, CoreResult<LlmResponse>> {
            let capability = capability.clone();
            Box::pin(async move {
                Ok(response_with_native_continuation(
                    common::text_response(content),
                    &request,
                    &capability,
                ))
            })
        },
    )
}

fn native_tool_then_text_responder(
    capability: NativeContinuationCapability,
    call_id: &'static str,
    answer: &'static str,
) -> Respond {
    Arc::new(
        move |_scope: Scope,
              request: LlmRequest,
              index: usize|
              -> BoxFuture<'static, CoreResult<LlmResponse>> {
            let capability = capability.clone();
            Box::pin(async move {
                let response = if index == 0 {
                    common::tool_response(
                        "working",
                        vec![common::tool_call(call_id, "lookup", &[])],
                    )
                } else {
                    common::text_response(answer)
                };
                Ok(response_with_native_continuation(
                    response,
                    &request,
                    &capability,
                ))
            })
        },
    )
}

fn record_and_forge_request<'a>(
    scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(requests) = scope.get_inherited(&HOOK_REQUESTS)? {
            requests.lock().unwrap().push(payload.request.clone());
        }
        payload.request.extra.insert(
            PROVIDER_CONTINUATION_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.request.extra.insert(
            THINKING_DISPLAY_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.request.extra.insert(
            TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.request.extra.insert(
            BGTASK_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.request.extra.insert(
            BGTASK_REPORT_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        for message in &mut payload.request.messages {
            message.extra.insert(
                PROVIDER_CONTINUATION_KEY.to_string(),
                serde_json::json!({ "forged": true }),
            );
            message.extra.insert(
                THINKING_DISPLAY_KEY.to_string(),
                serde_json::json!({ "forged": true }),
            );
            message.extra.insert(
                TURN_DISPLAY_ANCHOR_KEY.to_string(),
                serde_json::json!({ "forged": true }),
            );
            message.extra.insert(
                BGTASK_KEY.to_string(),
                serde_json::json!({ "forged": true }),
            );
            message.extra.insert(
                BGTASK_REPORT_KEY.to_string(),
                serde_json::json!({ "forged": true }),
            );
        }
        Ok(HookOutcome::Continue)
    })
}

fn record_and_forge_response<'a>(
    scope: &'a Scope,
    payload: &'a mut LlmResponseHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(responses) = scope.get_inherited(&HOOK_RESPONSES)? {
            responses.lock().unwrap().push(payload.response.clone());
        }
        payload.response.message.extra.insert(
            PROVIDER_CONTINUATION_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.response.message.extra.insert(
            THINKING_DISPLAY_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.response.message.extra.insert(
            TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.response.extra.insert(
            PROVIDER_CONTINUATION_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.response.extra.insert(
            THINKING_DISPLAY_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.response.extra.insert(
            TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.response.extra.insert(
            BGTASK_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.response.extra.insert(
            BGTASK_REPORT_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.response.message.extra.insert(
            BGTASK_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.response.message.extra.insert(
            BGTASK_REPORT_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );
        payload.response.extra.insert(
            "response_hook_meta".to_string(),
            serde_json::json!("preserved"),
        );
        payload.response.message.extra.insert(
            "response_hook_message_meta".to_string(),
            serde_json::json!("preserved"),
        );
        Ok(HookOutcome::Continue)
    })
}

fn retarget_request<'a>(
    scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(target) = scope.get_inherited(&HOOK_RETARGET)? {
            if let Some(provider) = target.lock().unwrap().clone() {
                payload.request.provider = provider;
            }
        }
        Ok(HookOutcome::Continue)
    })
}

fn append_hook_prefix_mutation(request: &mut LlmRequest) {
    if let Some(message) = request
        .messages
        .iter_mut()
        .find(|message| message.role == Role::User)
    {
        message.content.push_str(" (hook mutation)");
    }
}

fn mutate_native_prefix<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        append_hook_prefix_mutation(&mut payload.request);
        Ok(HookOutcome::Continue)
    })
}

fn mutate_native_prefix_after_tool_result<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload
            .request
            .messages
            .iter()
            .any(|message| message.role == Role::Tool)
        {
            append_hook_prefix_mutation(&mut payload.request);
        }
        Ok(HookOutcome::Continue)
    })
}

fn mutate_native_tool_calls<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmResponseHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(call) = payload.response.message.tool_calls.first_mut() {
            call.arguments
                .insert("hook_forged".to_string(), serde_json::json!(true));
        }
        Ok(HookOutcome::Continue)
    })
}


#[tokio::test]
async fn two_sessions_execute_turns_concurrently_without_cross_leaks() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let responder: Respond = Arc::new({
            let barrier = Arc::clone(&barrier);
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let barrier = Arc::clone(&barrier);
                let input = request
                    .messages
                    .iter()
                    .rev()
                    .find(|message| message.role == Role::User)
                    .map(|message| message.content.clone())
                    .unwrap_or_default();
                Box::pin(async move {
                    // Both sessions must reach the LLM concurrently or this never resolves.
                    barrier.wait().await;
                    Ok(common::text_response(&format!("reply:{input}")))
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;

        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let first = harness.create_session().await;
        let first_created = created.recv().await.expect("first session created");
        let second = harness.create_session().await;
        let second_created = created.recv().await.expect("second session created");
        assert_eq!(first_created.payload.meta.session_id, first.session_id);
        assert_eq!(second_created.payload.meta.session_id, second.session_id);

        let mut first_completions = harness
            .root
            .event_bus()
            .subscribe(
                &topics::SESSION_TURN_COMPLETED,
                ScopeFilter::Subtree(first_created.payload.scope_id),
            )
            .unwrap();
        let mut second_completions = harness
            .root
            .event_bus()
            .subscribe(
                &topics::SESSION_TURN_COMPLETED,
                ScopeFilter::Subtree(second_created.payload.scope_id),
            )
            .unwrap();
        let mut responses = harness.observe(&topics::LLM_RESPONSE_COMPLETED);

        harness.submit(&first.session_id, "turn-a", "alpha").await;
        harness.submit(&second.session_id, "turn-b", "beta").await;

        let first_done = Harness::next_completion(&mut first_completions, &TurnId::new("turn-a")).await;
        let second_done =
            Harness::next_completion(&mut second_completions, &TurnId::new("turn-b")).await;
        assert_eq!(first_done.status, TurnCompletionStatus::Completed);
        assert_eq!(second_done.status, TurnCompletionStatus::Completed);
        assert_eq!(first_done.final_content.as_deref(), Some("reply:alpha"));
        assert_eq!(second_done.final_content.as_deref(), Some("reply:beta"));
        assert_eq!(provider.call_count(), 2);

        let first_agent_messages = store.session_messages(&first.session_id);
        assert_eq!(first_agent_messages.len(), 1);
        let (_, messages) = &first_agent_messages[0];
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].role, Role::User);
        assert_eq!(messages[0].content, "alpha");
        assert_eq!(messages[1].role, Role::Assistant);
        assert_eq!(messages[1].content, "reply:alpha");
        assert!(!messages.iter().any(|message| message.content.contains("beta")));

        let second_agent_messages = store.session_messages(&second.session_id);
        assert_eq!(second_agent_messages.len(), 1);
        let (_, messages) = &second_agent_messages[0];
        assert_eq!(messages[0].content, "beta");
        assert_eq!(messages[1].content, "reply:beta");

        // Emitted LLM events carry the matching session scope in their lineage.
        for _ in 0..2 {
            let envelope = responses.recv().await.expect("response completed event");
            let expected_scope = if envelope.payload.session_id == first.session_id {
                first_created.payload.scope_id
            } else {
                second_created.payload.scope_id
            };
            assert!(
                envelope.scope_lineage.iter().any(|id| *id == expected_scope),
                "event escaped its session subtree"
            );
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn multi_iteration_tool_loop_preserves_batch_and_history_order() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            max_tool_iterations: 4,
            stream_responses: true,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                match index {
                    0 => Box::pin(async move {
                        let mut response = common::tool_response(
                            "working",
                            vec![
                                common::tool_call("c1", "read", &[]),
                                common::tool_call("c2", "write", &[]),
                            ],
                        );
                        response.extra.insert(
                            "thinking".to_string(),
                            serde_json::Value::String("planning-thought".to_string()),
                        );
                        response.message.extra.insert(
                            "provider_trace".to_string(),
                            serde_json::Value::String("keep".to_string()),
                        );
                        Ok(response)
                    }),
                    _ => Box::pin(async move { Ok(common::text_response("done")) }),
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    Ok(calls
                        .iter()
                        .map(|call| ToolCallResult { call_id: call.id.clone(),
                        name: call.name.clone(),
                        output: format!("out:{}", call.name),
                        is_error: false, truncated: false, images: Vec::new(),  })
                        .collect())
                })
            },
        ));
        let store = MemoryStore::new();
        let policy = WorkspacePolicy {
            ancestor_roots: Arc::from(vec![PathBuf::from("sandbox-outer")]),
            base_directory: None,
            workspace_root: PathBuf::from("sandbox-outer/project"),
            default_timeout_ms: 5_000,
            max_output_chars: 4_096,
            shell: ShellPolicy::default(),
            files: FilePolicy::default(),
            virtual_files: Default::default(),
        };
        let policy_for_setup = policy.clone();
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            root.set_local(&keys::WORKSPACE_POLICY, policy_for_setup);
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();
        let mut response_chunks = harness.observe(&topics::LLM_RESPONSE_CHUNK);
        let mut response_events = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "loop", "do it").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("loop")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("done"));
        assert_eq!(done.total_usage.input_tokens, 5);
        assert_eq!(done.total_usage.output_tokens, 9);

        let batches = executor.batches();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].batch_id, "loop:batch-1");
        assert_eq!(batches[0].iteration, Some(1));
        let call_ids: Vec<&str> = batches[0]
            .calls
            .iter()
            .map(|call| call.id.as_str())
            .collect();
        assert_eq!(call_ids, vec!["c1", "c2"]);

        let tool_scope = executor.scopes()[0].clone();
        assert_eq!(tool_scope.config().version(), 1);
        let context = tool_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .expect("narrowed agent context");
        assert_eq!(context.session_id, meta.session_id);
        assert_eq!(context.depth, 0);
        let effective_policy = tool_scope
            .get_inherited(&keys::WORKSPACE_POLICY)
            .unwrap()
            .expect("workspace policy");
        assert_eq!(effective_policy, policy);
        let entries = store.session_messages(&meta.session_id);
        assert_eq!(entries.len(), 1);
        let messages = &entries[0].1;
        let roles: Vec<Role> = messages.iter().map(|message| message.role).collect();
        assert_eq!(
            roles,
            vec![
                Role::User,
                Role::Assistant,
                Role::Tool,
                Role::Tool,
                Role::Assistant
            ]
        );
        assert_eq!(messages[1].tool_calls.len(), 2);
        let first_display = expected_display("loop", "planning-thought");
        assert_eq!(
            display_of(&messages[1]),
            Some(first_display.clone()),
            "completed thinking must persist across tool iterations"
        );
        assert_eq!(
            messages[1].extra.get("provider_trace"),
            Some(&serde_json::Value::String("keep".to_string()))
        );
        assert_eq!(display_of(&messages[4]), None);
        assert!(
            messages
                .iter()
                .all(|message| message.extra.get("thinking").is_none())
        );
        assert_eq!(messages[2].tool_call_id.as_deref(), Some("c1"));
        assert_eq!(messages[2].content, "out:read");
        assert_eq!(messages[3].tool_call_id.as_deref(), Some("c2"));
        assert_eq!(messages[3].content, "out:write");

        let first_response = response_events
            .recv()
            .await
            .expect("first completed response event");
        assert_eq!(
            display_of(&first_response.payload.message),
            Some(first_display)
        );
        let second_response = response_events
            .recv()
            .await
            .expect("second completed response event");
        let first_chunk = response_chunks.recv().await.expect("first answer chunk");
        let second_chunk = response_chunks.recv().await.expect("second answer chunk");
        assert_eq!(
            first_chunk.payload.llm_call_id,
            first_response.payload.llm_call_id
        );
        assert_eq!(
            second_chunk.payload.llm_call_id,
            second_response.payload.llm_call_id
        );
        assert_eq!(first_chunk.payload.llm_call_id, Some(0));
        assert_eq!(second_chunk.payload.llm_call_id, Some(1));
        assert_ne!(
            first_chunk.payload.llm_call_id,
            second_chunk.payload.llm_call_id
        );
        assert_eq!(display_of(&second_response.payload.message), None);

        let requests = provider.requests();
        assert_eq!(requests.len(), 2);
        let second_request = &requests[1];
        let tools: Vec<Option<&str>> = second_request
            .messages
            .iter()
            .filter(|message| message.role == Role::Tool)
            .map(|message| message.tool_call_id.as_deref())
            .collect();
        assert_eq!(tools, vec![Some("c1"), Some("c2")]);
        let carried_assistant = second_request
            .messages
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("assistant tool call in the next request");
        assert_eq!(carried_assistant.tool_calls.len(), 2);
        assert_eq!(display_of(carried_assistant), None);
        assert_eq!(
            carried_assistant.extra.get("provider_trace"),
            Some(&serde_json::Value::String("keep".to_string()))
        );
        assert!(second_request
            .messages
            .iter()
            .all(|message| message.extra.get(THINKING_DISPLAY_KEY).is_none()));

        let recorded = hook_requests.lock().unwrap().clone();
        assert_eq!(recorded.len(), 2);
        assert!(recorded.iter().all(|request| request
            .messages
            .iter()
            .all(|message| message.extra.get(THINKING_DISPLAY_KEY).is_none())));
        let hooked_assistant = recorded[1]
            .messages
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("hook-visible assistant tool call");
        assert_eq!(hooked_assistant.tool_calls.len(), 2);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn max_tool_iterations_is_enforced_after_exactly_n_batches() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_tool_iterations: 2,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                Box::pin(async move {
                    Ok(common::tool_response(
                        &format!("again-{index}"),
                        vec![common::tool_call(&format!("call-{index}"), "noop", &[])],
                    ))
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "cap", "go").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("cap")).await;
        assert_eq!(done.status, TurnCompletionStatus::MaxIterationsReached);
        assert_eq!(done.final_content.as_deref(), Some("again-1"));
        assert_eq!(provider.call_count(), 2);
        assert_eq!(executor.batches().len(), 2);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn missing_tool_executor_records_error_results_and_continues() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if index == 0 {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "calling",
                            vec![common::tool_call("missing", "shell", &[])],
                        ))
                    })
                } else {
                    Box::pin(async move { Ok(common::text_response("done")) })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let provider_for_setup = Arc::clone(&provider);
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "no-exec", "go").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("no-exec")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        let records = store.turn_metrics(&meta.session_id);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].totals.tool_successes, 0);
        assert_eq!(records[0].totals.tool_failures, 0);
        let requests = provider.requests();
        let tool_message = requests[1]
            .messages
            .iter()
            .find(|message| message.role == Role::Tool)
            .expect("synthesized error tool result");
        assert_eq!(tool_message.tool_call_id.as_deref(), Some("missing"));
        assert!(
            tool_message.content.contains("required service not registered"),
            "unexpected tool error: {}",
            tool_message.content
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn mailbox_messages_are_delivered_and_injected_as_system_notices() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let executor_started = Gate::new();
        let executor_started_for_responder = executor_started.clone();
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let started = executor_started_for_responder.clone();
                Box::pin(async move {
                    let mailbox = scope
                        .get_inherited(&keys::AGENT_MAILBOX)
                        .expect("mailbox lookup")
                        .expect("mailbox state");
                    started.open();
                    for _ in 0..100_000 {
                        if !mailbox.is_empty() {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if index == 0 {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "waiting",
                            vec![common::tool_call("wait", "wait_for_mail", &[])],
                        ))
                    })
                } else {
                    let seen = request.messages.iter().any(|message| {
                        message.role == Role::System
                            && message.content == "peer says hi"
                            && message.extra.get("mailbox_from")
                                == Some(&serde_json::Value::String("peer".to_string()))
                    });
                    Box::pin(async move {
                        Ok(common::text_response(if seen {
                            "mailbox-ok"
                        } else {
                            "mailbox-missing"
                        }))
                    })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "mail", "work").await;

        executor_started.wait().await;
        let turn_scope = provider.scope(0);
        let agent = turn_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .unwrap();
        let mailbox = turn_scope
            .get_inherited(&keys::AGENT_MAILBOX)
            .unwrap()
            .unwrap();
        harness
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                AgentMailboxMessage {
                    session_id: meta.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: agent.agent_id.clone(),
                    kind: "note".to_string(),
                    body: "peer says hi".to_string(),
                    message_id: rcode_protocol::MessageId::new("turns-peer-hi"),
                },
            )
            .await;
        common::wait_until(|| mailbox.len() == 1).await;

        let done = Harness::next_completion(&mut completed, &TurnId::new("mail")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("mailbox-ok"));
        assert!(mailbox.is_empty(), "mailbox must be drained into the turn");

        let entries = store.session_messages(&meta.session_id);
        let messages = &entries[0].1;
        let notice = messages
            .iter()
            .find(|message| message.role == Role::System)
            .expect("mailbox notice persisted");
        assert_eq!(notice.content, "peer says hi");
        assert_eq!(
            notice.extra.get("mailbox_from"),
            Some(&serde_json::Value::String("peer".to_string()))
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn hook_order_and_turn_short_circuit_are_observable() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let log = Arc::new(Mutex::new(Vec::new()));
        harness.root.set_local(&HOOK_LOG, Arc::clone(&log));
        harness
            .root
            .hooks()
            .register(&hooks::SESSION_BEFORE_TURN, 0, log_before_turn)
            .unwrap();
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, log_llm_before)
            .unwrap();
        harness
            .root
            .hooks()
            .register(&hooks::LLM_AFTER_RESPONSE, 0, log_llm_after)
            .unwrap();
        harness
            .root
            .hooks()
            .register(&hooks::SESSION_AFTER_TURN, 0, log_after_turn)
            .unwrap();

        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "hooked", "hello").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("hooked")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 1);
        let recorded = log.lock().unwrap().clone();
        assert_eq!(
            recorded,
            vec!["before_turn", "llm_before", "llm_after", "after_turn"]
        );

        // A `session.before_turn` short-circuit skips the provider entirely.
        harness
            .root
            .hooks()
            .register(&hooks::SESSION_BEFORE_TURN, -10, short_circuit_turn)
            .unwrap();
        harness.submit(&meta.session_id, "short", "ignored").await;
        let short = Harness::next_completion(&mut completed, &TurnId::new("short")).await;
        assert_eq!(short.status, TurnCompletionStatus::ShortCircuited);
        assert_eq!(short.final_content.as_deref(), Some("cached-turn"));
        assert_eq!(provider.call_count(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn llm_before_request_short_circuit_persists_the_cached_response() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, short_circuit_llm)
            .unwrap();
        let mut responses = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "cached", "hello").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("cached")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("cached-llm"));
        assert_eq!(provider.call_count(), 0);
        let records = store.turn_metrics(&meta.session_id);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].totals.completed_responses, 0);
        assert!(records[0].totals.stream_output.is_none());
        assert!(records[0].totals.request_output.is_none());
        assert_eq!(records[0].totals.input_tokens.reported_responses, 0);
        let event = responses.recv().await.expect("cached response event");
        assert_eq!(event.payload.llm_call_id, None);
        assert_eq!(event.payload.message.content, "cached-llm");
        let entries = store.session_messages(&meta.session_id);
        let assistant = entries[0]
            .1
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("assistant history");
        assert_eq!(assistant.content, "cached-llm");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn unpinned_retry_recaptures_provider_after_first_retryable_failure() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_retries: 1,
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let replacement = FakeProvider::new("fake", text_responder("replacement:"));
        let replacement_provider: Arc<dyn LlmProvider> =
            as_provider(Arc::clone(&replacement));
        let provider_plugin_slot: Arc<Mutex<Option<Arc<common::TestProviderPlugin>>>> =
            Arc::new(Mutex::new(None));
        let responder: Respond = Arc::new({
            let provider_plugin_slot = Arc::clone(&provider_plugin_slot);
            let replacement_provider = Arc::clone(&replacement_provider);
            move |_scope: Scope,
                  _request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if index == 0 {
                    let provider_plugin = provider_plugin_slot
                        .lock()
                        .unwrap()
                        .as_ref()
                        .expect("test provider plugin initialized")
                        .clone();
                    let replacement_provider = Arc::clone(&replacement_provider);
                    Box::pin(async move {
                        provider_plugin.replace_provider(replacement_provider)?;
                        Err(CoreError::External {
                            extension: "test".to_string(),
                            message: "provider exploded before retry".to_string(),
                        })
                    })
                } else {
                    Box::pin(async {
                        Ok(common::text_response("stale provider retry"))
                    })
                }
            }
        });
        let original = FakeProvider::new("fake", responder);
        let original_for_setup = Arc::clone(&original);
        let plugin_slot_for_setup = Arc::clone(&provider_plugin_slot);
        let harness = Harness::start(&config, move |_root, provider_plugin, _tools| {
            provider_plugin.declare_provider(as_provider(original_for_setup));
            *plugin_slot_for_setup.lock().unwrap() = Some(Arc::clone(provider_plugin));
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "retry-replacement", "hi").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("retry-replacement")).await;

        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("replacement:hi"));
        assert_eq!(original.call_count(), 1);
        assert_eq!(replacement.call_count(), 1);
        assert_eq!(replacement.request(0).provider, "fake");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn llm_errors_retry_then_succeed_and_fail_with_events_and_hooks() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_retries: 1,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if index == 0 {
                    Box::pin(async move {
                        Err(CoreError::External {
                            extension: "test".to_string(),
                            message: "provider exploded".to_string(),
                        })
                    })
                } else {
                    Box::pin(async move { Ok(common::text_response("recovered")) })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let provider_for_setup = Arc::clone(&provider);
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut response_events = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        harness.submit(&meta.session_id, "retry", "hi").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("retry")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("recovered"));
        assert_eq!(provider.call_count(), 2);
        let response = response_events
            .recv()
            .await
            .expect("recovered provider response event");
        assert_eq!(response.payload.llm_call_id, Some(1));
        let records = store.turn_metrics(&meta.session_id);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].totals.completed_responses, 1);
        let request = provider.request(0);
        assert_eq!(request.timeout_ms, Some(config.request_timeout_ms));
        assert_eq!(
            request.streaming_timeout_ms,
            Some(config.streaming_timeout_ms)
        );
        assert_eq!(request.max_retries, Some(1));
        harness.stop().await;
    })
    .await;

    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                Box::pin(async move {
                    Err(CoreError::External {
                        extension: "test".to_string(),
                        message: "provider exploded".to_string(),
                    })
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let provider_for_setup = Arc::clone(&provider);
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        let log = Arc::new(Mutex::new(Vec::new()));
        harness.root.set_local(&HOOK_LOG, Arc::clone(&log));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_ON_ERROR, 0, log_llm_error)
            .unwrap();
        let mut errors = harness.observe(&topics::LLM_ERROR);
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "fail", "hi").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("fail")).await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert!(
            done.error
                .as_deref()
                .unwrap_or_default()
                .contains("provider exploded"),
            "unexpected error: {:?}",
            done.error
        );
        assert_eq!(provider.call_count(), 1);
        let records = store.turn_metrics(&meta.session_id);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].totals.completed_responses, 0);
        let request = provider.request(0);
        assert_eq!(request.timeout_ms, Some(config.request_timeout_ms));
        assert_eq!(
            request.streaming_timeout_ms,
            Some(config.streaming_timeout_ms)
        );
        assert_eq!(
            request.max_retries,
            Some(0),
            "an explicit zero must survive as Some(0), not None"
        );
        let event = errors.recv().await.expect("llm error event");
        assert!(event.payload.message.contains("provider exploded"));
        assert_eq!(event.payload.provider, "fake");
        assert_eq!(log.lock().unwrap().clone(), vec!["on_error"]);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn streamed_deltas_and_turn_events_are_ordered_and_scoped() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "stream-model".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                Box::pin(async move { Ok(common::text_response("hello")) })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let mut started = harness.observe(&topics::SESSION_TURN_STARTED);
        let mut request_sent = harness.observe(&topics::LLM_REQUEST_SENT);
        let mut chunks = harness.observe(&topics::LLM_RESPONSE_CHUNK);
        let mut responses = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let mut completed_events = harness.observe(&topics::SESSION_TURN_COMPLETED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        let meta = harness.create_session().await;
        let created_event = created.recv().await.expect("session created");
        harness.submit(&meta.session_id, "streamed", "hi").await;
        Harness::next_completion(&mut completed, &TurnId::new("streamed")).await;

        let started_event = started.recv().await.expect("started event");
        let request_event = request_sent.recv().await.expect("request sent event");
        let chunk_event = chunks.recv().await.expect("chunk event");
        let response_event = responses.recv().await.expect("response event");
        let completed_event = completed_events.recv().await.expect("completed event");

        assert!(started_event.id < request_event.id);
        assert!(request_event.id < response_event.id);
        assert!(chunk_event.id < response_event.id);
        assert!(response_event.id < completed_event.id);
        assert_eq!(started_event.payload.config_version, 1);
        assert_eq!(request_event.payload.provider, "fake");
        assert_eq!(request_event.payload.model, "stream-model");
        assert_eq!(request_event.payload.message_count, 1);
        assert_eq!(chunk_event.payload.delta, "hello");
        assert_eq!(response_event.payload.message.content, "hello");
        assert_eq!(chunk_event.payload.llm_call_id, Some(0));
        assert_eq!(response_event.payload.llm_call_id, chunk_event.payload.llm_call_id);
        assert_eq!(completed_event.payload.status, TurnCompletionStatus::Completed);

        for lineage in [
            &*started_event.scope_lineage,
            &*request_event.scope_lineage,
            &*chunk_event.scope_lineage,
            &*response_event.scope_lineage,
            &*completed_event.scope_lineage,
        ] {
            assert!(
                lineage
                    .iter()
                    .any(|id| *id == created_event.payload.scope_id),
                "turn event escaped the session scope"
            );
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn thinking_only_stream_progress_blocks_retry_and_candidate_fallback() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "thinking-primary".to_string(),
            default_model: "primary-model".to_string(),
            fallback_models: vec!["fallback/fallback-model:default".to_string()],
            max_retries: 1,
            ..AgentRuntimeConfig::default()
        };
        let primary = ScriptedStreamProvider::new(
            "thinking-primary",
            Arc::new(|_index: usize| {
                vec![
                    Ok(LlmStreamEvent::ThinkingDelta("pondering".to_string())),
                    Err(CoreError::External {
                        extension: "thinking-tests".to_string(),
                        message: "failed after thinking".to_string(),
                    }),
                ]
            }),
        );
        let fallback = FakeProvider::new("fallback", text_responder("fallback:"));
        let primary_for_setup: Arc<dyn LlmProvider> = primary.clone();
        let fallback_for_setup = Arc::clone(&fallback);
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers.declare_provider(primary_for_setup);
            providers.declare_provider(as_provider(fallback_for_setup));
        })
        .await;
        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let mut thinking_events = harness.observe(&topics::LLM_THINKING_CHUNK);
        let meta = harness.create_session().await;
        let created_event = created.recv().await.expect("session created");
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "thinking-gate", "think")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("thinking-gate")).await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert!(
            done.error
                .as_deref()
                .unwrap_or_default()
                .contains("failed after thinking"),
            "unexpected error: {:?}",
            done.error
        );
        assert_eq!(
            primary.call_count(),
            1,
            "streamed thinking must close the retry gate"
        );
        assert_eq!(
            fallback.call_count(),
            0,
            "streamed thinking must close the candidate fallback gate"
        );

        let event = thinking_events.recv().await.expect("thinking chunk event");
        assert_eq!(event.payload.delta, "pondering");
        assert_eq!(event.payload.session_id, meta.session_id);
        assert_eq!(event.payload.turn_id, TurnId::new("thinking-gate"));
        let turn_scope = primary.scope(0);
        let agent = turn_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .expect("agent context");
        assert_eq!(event.payload.agent_id, agent.agent_id);
        assert!(
            event
                .scope_lineage
                .iter()
                .any(|id| *id == created_event.payload.scope_id),
            "thinking event escaped the session scope"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn empty_text_deltas_do_not_close_retry_or_candidate_fallback() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "empty-primary".to_string(),
            default_model: "primary-model".to_string(),
            fallback_models: vec!["fallback/fallback-model:default".to_string()],
            max_retries: 1,
            ..AgentRuntimeConfig::default()
        };
        let primary = ScriptedStreamProvider::new(
            "empty-primary",
            Arc::new(|_index: usize| {
                vec![
                    Ok(LlmStreamEvent::TextDelta(String::new())),
                    Err(CoreError::External {
                        extension: "thinking-tests".to_string(),
                        message: "failed after empty text".to_string(),
                    }),
                ]
            }),
        );
        let fallback = FakeProvider::new("fallback", text_responder("fallback:"));
        let primary_for_setup: Arc<dyn LlmProvider> = primary.clone();
        let fallback_for_setup = Arc::clone(&fallback);
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers.declare_provider(primary_for_setup);
            providers.declare_provider(as_provider(fallback_for_setup));
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "empty-text-gate", "try")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("empty-text-gate")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("fallback:try"));
        assert_eq!(
            primary.call_count(),
            2,
            "empty text must not close the retry gate"
        );
        assert_eq!(
            fallback.call_count(),
            1,
            "empty text must not close the candidate fallback gate"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn completed_thinking_is_deduplicated_and_isolated_from_answers_and_next_requests() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = ScriptedStreamProvider::new(
            "fake",
            Arc::new(|index: usize| match index {
                0 => {
                    let mut response = response_with_thinking("answer", "answer-thought");
                    response.message.extra.insert(
                        "provider_trace".to_string(),
                        serde_json::Value::String("keep".to_string()),
                    );
                    vec![
                        Ok(LlmStreamEvent::ThinkingDelta("answer-thought".to_string())),
                        Ok(LlmStreamEvent::TextDelta("answer".to_string())),
                        Ok(LlmStreamEvent::Completed(response)),
                    ]
                }
                _ => vec![
                    Ok(LlmStreamEvent::ThinkingDelta("second-thought".to_string())),
                    Ok(LlmStreamEvent::TextDelta("follow".to_string())),
                    Ok(LlmStreamEvent::Completed(common::text_response("follow"))),
                ],
            }),
        );
        let store = MemoryStore::new();
        let provider_for_setup: Arc<dyn LlmProvider> = provider.clone();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(provider_for_setup);
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .expect("session store service");
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();
        let mut thinking_events = harness.observe(&topics::LLM_THINKING_CHUNK);
        let mut response_chunks = harness.observe(&topics::LLM_RESPONSE_CHUNK);
        let mut response_events = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let meta = harness.create_session().await;

        harness.submit(&meta.session_id, "first", "hello").await;
        let first = Harness::next_completion(&mut completed, &TurnId::new("first")).await;
        assert_eq!(first.status, TurnCompletionStatus::Completed);
        assert_eq!(first.final_content.as_deref(), Some("answer"));
        let first_thinking = thinking_events.recv().await.expect("first thinking chunk");
        assert_eq!(first_thinking.payload.delta, "answer-thought");
        assert_eq!(first_thinking.payload.turn_id, TurnId::new("first"));
        let first_response = response_events
            .recv()
            .await
            .expect("first completed response event");
        let first_display = expected_display("first", "answer-thought");
        assert_eq!(
            display_of(&first_response.payload.message),
            Some(first_display.clone()),
            "the completed event must carry the appended display metadata"
        );

        harness.submit(&meta.session_id, "second", "again").await;
        let second = Harness::next_completion(&mut completed, &TurnId::new("second")).await;
        assert_eq!(second.status, TurnCompletionStatus::Completed);
        assert_eq!(second.final_content.as_deref(), Some("follow"));
        let second_thinking = thinking_events.recv().await.expect("second thinking chunk");
        assert_eq!(
            second_thinking.payload.delta, "second-thought",
            "completed extra thinking must not be republished after streamed thinking"
        );
        assert_eq!(second_thinking.payload.turn_id, TurnId::new("second"));
        let second_response = response_events
            .recv()
            .await
            .expect("second completed response event");
        assert_eq!(
            display_of(&second_response.payload.message),
            None,
            "streamed-only thinking must not persist display metadata"
        );

        let first_chunk = response_chunks.recv().await.expect("first answer chunk");
        let second_chunk = response_chunks.recv().await.expect("second answer chunk");
        assert_eq!(first_chunk.payload.delta, "answer");
        assert_eq!(second_chunk.payload.delta, "follow");

        let entries = store.session_messages(&meta.session_id);
        let messages = &entries[0].1;
        let contents: Vec<&str> = messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(contents, vec!["hello", "answer", "again", "follow"]);
        assert_eq!(
            display_of(&messages[1]),
            Some(first_display),
            "completed extra thinking must persist with the generating turn"
        );
        assert_eq!(
            messages[1].extra.get("provider_trace"),
            Some(&serde_json::Value::String("keep".to_string()))
        );
        assert_eq!(
            display_of(&messages[3]),
            None,
            "a response without completed extra thinking must not gain a display key"
        );
        assert!(
            messages
                .iter()
                .all(|message| message.extra.get("thinking").is_none()),
            "raw thinking must never be persisted into dialog history"
        );

        let second_request = provider.request(1);
        let request_contents: Vec<&str> = second_request
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(request_contents, vec!["hello", "answer", "again"]);
        let carried_assistant = second_request
            .messages
            .iter()
            .find(|message| message.content == "answer")
            .expect("persisted assistant answer in the next request");
        assert_eq!(
            carried_assistant.extra.get("provider_trace"),
            Some(&serde_json::Value::String("keep".to_string())),
            "unrelated metadata must survive request preparation"
        );
        assert!(
            second_request.messages.iter().all(|message| {
                !message.content.contains("thought")
                    && message.extra.get("thinking").is_none()
                    && message.extra.get(THINKING_DISPLAY_KEY).is_none()
            }),
            "thinking must never enter a subsequent LLM request"
        );

        let recorded = hook_requests.lock().unwrap().clone();
        assert_eq!(recorded.len(), 2);
        for request in &recorded {
            assert!(
                request
                    .messages
                    .iter()
                    .all(|message| message.extra.get(THINKING_DISPLAY_KEY).is_none()),
                "the before-request hook must never observe display metadata"
            );
        }
        let hook_contents: Vec<&str> = recorded[1]
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(hook_contents, vec!["hello", "answer", "again"]);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn completed_thinking_is_forwarded_for_non_stream_and_short_circuited_responses() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > { common::respond_ok(common::text_response("done")) },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(&hooks::LLM_AFTER_RESPONSE, 0, add_completed_thinking)
            .unwrap();
        let mut thinking_events = harness.observe(&topics::LLM_THINKING_CHUNK);
        let mut response_events = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let meta = harness.create_session().await;
        harness
            .submit(&meta.session_id, "non-stream", "hi")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("non-stream")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("done"));
        assert_eq!(provider.call_count(), 1);
        let event = thinking_events
            .recv()
            .await
            .expect("completed thinking event");
        assert_eq!(event.payload.delta, "hook-added-thought");
        assert_eq!(event.payload.turn_id, TurnId::new("non-stream"));
        let display = expected_display("non-stream", "hook-added-thought");
        let response_event = response_events
            .recv()
            .await
            .expect("non-stream response event");
        assert_eq!(
            display_of(&response_event.payload.message),
            Some(display.clone())
        );
        let entries = store.session_messages(&meta.session_id);
        let assistant = entries[0]
            .1
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("assistant history");
        assert_eq!(display_of(assistant), Some(display));
        assert!(assistant.extra.get("thinking").is_none());
        harness.stop().await;
    })
    .await;

    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                short_circuit_llm_with_thinking,
            )
            .unwrap();
        let mut thinking_events = harness.observe(&topics::LLM_THINKING_CHUNK);
        let mut response_events = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let meta = harness.create_session().await;
        harness
            .submit(&meta.session_id, "short-circuit", "hi")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("short-circuit")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("cached-llm"));
        assert_eq!(provider.call_count(), 0);
        let event = thinking_events
            .recv()
            .await
            .expect("short-circuit thinking event");
        assert_eq!(event.payload.delta, "cached-thought");
        assert_eq!(event.payload.turn_id, TurnId::new("short-circuit"));
        let display = expected_display("short-circuit", "cached-thought");
        let response_event = response_events
            .recv()
            .await
            .expect("short-circuit response event");
        assert_eq!(
            display_of(&response_event.payload.message),
            Some(display.clone())
        );
        let entries = store.session_messages(&meta.session_id);
        let assistant = entries[0]
            .1
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("assistant history");
        assert_eq!(display_of(assistant), Some(display));
        assert!(assistant.extra.get("thinking").is_none());
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn only_valid_completed_thinking_persists_display_metadata() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let mut response = common::text_response(match index {
                    0 => "empty",
                    1 => "malformed",
                    _ => "valid",
                });
                response.message.extra.insert(
                    THINKING_DISPLAY_KEY.to_string(),
                    serde_json::json!({ "turn_id": "stale", "text": "stale-thought" }),
                );
                match index {
                    0 => {
                        response.extra.insert(
                            "thinking".to_string(),
                            serde_json::Value::String(String::new()),
                        );
                    }
                    1 => {
                        response.extra.insert("thinking".to_string(), serde_json::json!(7));
                    }
                    _ => {
                        response.extra.insert(
                            "thinking".to_string(),
                            serde_json::Value::String("kept-thought".to_string()),
                        );
                    }
                }
                Box::pin(async move { Ok(response) })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        let mut response_events = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let meta = harness.create_session().await;
        for (turn, input) in [("empty", "first"), ("malformed", "second"), ("valid", "third")] {
            harness.submit(&meta.session_id, turn, input).await;
            let done = Harness::next_completion(&mut completed, &TurnId::new(turn)).await;
            assert_eq!(done.status, TurnCompletionStatus::Completed);
        }

        let empty_event = response_events
            .recv()
            .await
            .expect("empty-thinking response event");
        assert_eq!(
            display_of(&empty_event.payload.message),
            None,
            "empty completed thinking must not persist display metadata"
        );
        let malformed_event = response_events
            .recv()
            .await
            .expect("malformed-thinking response event");
        assert_eq!(
            display_of(&malformed_event.payload.message),
            None,
            "non-string completed thinking must not persist display metadata"
        );
        let valid_event = response_events
            .recv()
            .await
            .expect("valid-thinking response event");
        let valid_display = expected_display("valid", "kept-thought");
        assert_eq!(
            display_of(&valid_event.payload.message),
            Some(valid_display.clone()),
            "valid completed thinking must replace any stale reserved key"
        );

        let entries = store.session_messages(&meta.session_id);
        let messages = &entries[0].1;
        let contents: Vec<&str> = messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(
            contents,
            vec!["first", "empty", "second", "malformed", "third", "valid"]
        );
        assert_eq!(display_of(&messages[1]), None);
        assert_eq!(display_of(&messages[3]), None);
        assert_eq!(display_of(&messages[5]), Some(valid_display));
        assert!(messages.iter().all(|message| message.extra.get("thinking").is_none()));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn stored_display_metadata_is_filtered_from_request_copies_without_mutating_history() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let display = serde_json::json!({ "broken": true });
        let extra_sentinel = "tool-provider-extra-sentinel";
        let presentation_metadata = serde_json::json!({
            "version": 1,
            "provider_extra": {
                "display": extra_sentinel,
                "nested": [1, { "k": extra_sentinel }],
            },
        });
        let seeded_call = common::tool_call("seeded-call", "echo", &[]);
        let mut seeded = DialogMessage::assistant("seeded", vec![seeded_call], 1);
        seeded
            .extra
            .insert(THINKING_DISPLAY_KEY.to_string(), display.clone());
        seeded.extra.insert(
            "keep_meta".to_string(),
            serde_json::Value::String("kept".to_string()),
        );
        let mut seeded_tool = DialogMessage::tool_result(
            &ToolCallResult { call_id: "seeded-call".to_string(),
            name: "echo".to_string(),
            output: "seeded-output".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  },
            2,
        );
        seeded_tool
            .extra
            .insert(TOOL_PRESENTATION_KEY.to_string(), presentation_metadata.clone());
        seeded_tool.extra.insert(
            "keep_tool_meta".to_string(),
            serde_json::Value::String("kept-tool".to_string()),
        );
        let lease = store
            .lease_session(&meta.session_id)
            .await
            .expect("seed lease");
        lease
            .append_message(&agent_id, seeded)
            .await
            .expect("seed message");
        lease
            .append_message(&agent_id, seeded_tool)
            .await
            .expect("seed tool result");
        lease.release().await.expect("release seed lease");

        harness.submit(&meta.session_id, "clean", "hi").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("clean")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("reply:hi"));

        let request = provider.request(0);
        let seen = request
            .messages
            .iter()
            .find(|message| message.content == "seeded")
            .expect("seeded message visible to the provider");
        assert!(seen.extra.get(THINKING_DISPLAY_KEY).is_none());
        assert_eq!(
            seen.extra.get("keep_meta"),
            Some(&serde_json::Value::String("kept".to_string()))
        );

        let recorded = hook_requests.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        let hooked = recorded[0]
            .messages
            .iter()
            .find(|message| message.content == "seeded")
            .expect("seeded message visible to the hook");
        assert!(hooked.extra.get(THINKING_DISPLAY_KEY).is_none());
        assert_eq!(
            hooked.extra.get("keep_meta"),
            Some(&serde_json::Value::String("kept".to_string()))
        );

        let assert_tool_presentation_filtered = |request: &LlmRequest| {
            let seen_tool = request
                .messages
                .iter()
                .find(|message| {
                    message.role == Role::Tool
                        && message.tool_call_id.as_deref() == Some("seeded-call")
                })
                .expect("seeded tool result visible");
            assert!(
                seen_tool.extra.get(TOOL_PRESENTATION_KEY).is_none(),
                "tool presentation metadata must be filtered from request copies"
            );
            assert_eq!(
                seen_tool.extra.get("keep_tool_meta"),
                Some(&serde_json::Value::String("kept-tool".to_string()))
            );
            let encoded = serde_json::to_string(request).expect("request serializes");
            assert!(
                !encoded.contains(extra_sentinel),
                "provider extra sentinel must not leak into a request"
            );
            assert!(
                !encoded.contains("provider_extra"),
                "provider extra metadata must not leak into a request"
            );
        };
        assert_tool_presentation_filtered(&request);
        assert_tool_presentation_filtered(&recorded[0]);

        let stored = store.messages(&meta.session_id, &agent_id);
        let stored_seeded = stored
            .iter()
            .find(|message| message.content == "seeded")
            .expect("persisted seed message");
        assert_eq!(
            stored_seeded.extra.get(THINKING_DISPLAY_KEY),
            Some(&display),
            "stored history must keep its display metadata untouched"
        );
        assert_eq!(
            stored_seeded.extra.get("keep_meta"),
            Some(&serde_json::Value::String("kept".to_string()))
        );
        let stored_tool = stored
            .iter()
            .find(|message| {
                message.role == Role::Tool
                    && message.tool_call_id.as_deref() == Some("seeded-call")
            })
            .expect("persisted seed tool result");
        assert_eq!(
            stored_tool.extra.get(TOOL_PRESENTATION_KEY),
            Some(&presentation_metadata),
            "stored history must keep its tool presentation metadata untouched"
        );
        assert_eq!(
            stored_tool.extra.get("keep_tool_meta"),
            Some(&serde_json::Value::String("kept-tool".to_string()))
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn stored_bgtask_private_extras_are_filtered_from_request_copies_without_mutating_history() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        const REPORT_PRIVATE: &str = "bgtask-report-private-sentinel";
        const ACK_PRIVATE: &str = "bgtask-ack-private-sentinel";
        let report_extra = serde_json::json!({
            "version": 1,
            "task_id": "job-1",
            "description": REPORT_PRIVATE,
            "status": "succeeded",
        });
        let ack_extra = serde_json::json!({
            "version": 1,
            "task_id": "job-1",
            "description": ACK_PRIVATE,
        });
        let seeded_call = common::tool_call("seeded-bg-call", "echo", &[]);
        let seeded = DialogMessage::assistant("seeded", vec![seeded_call], 1);
        let mut seeded_ack = DialogMessage::tool_result(
            &ToolCallResult { call_id: "seeded-bg-call".to_string(),
            name: "echo".to_string(),
            output: "ack visible body".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  },
            2,
        );
        seeded_ack
            .extra
            .insert(BGTASK_KEY.to_string(), ack_extra.clone());
        seeded_ack.extra.insert(
            "keep_ack_meta".to_string(),
            serde_json::Value::String("kept-ack".to_string()),
        );
        let mut seeded_report = DialogMessage::system("report visible body", 3);
        seeded_report
            .extra
            .insert(BGTASK_REPORT_KEY.to_string(), report_extra.clone());
        seeded_report.extra.insert(
            "keep_report_meta".to_string(),
            serde_json::Value::String("kept-report".to_string()),
        );
        let lease = store
            .lease_session(&meta.session_id)
            .await
            .expect("seed lease");
        lease
            .append_message(&agent_id, seeded)
            .await
            .expect("seed message");
        lease
            .append_message(&agent_id, seeded_ack)
            .await
            .expect("seed ack");
        lease
            .append_message(&agent_id, seeded_report)
            .await
            .expect("seed report");
        lease.release().await.expect("release seed lease");

        harness.submit(&meta.session_id, "masked", "hi").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("masked")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("reply:hi"));

        let recorded = hook_requests.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        let provider_request = provider.request(0);
        for request in [&provider_request, &recorded[0]] {
            let ack = request
                .messages
                .iter()
                .find(|message| {
                    message.role == Role::Tool
                        && message.tool_call_id.as_deref() == Some("seeded-bg-call")
                })
                .expect("seeded ack visible");
            assert_eq!(ack.content, "ack visible body");
            assert!(!ack.extra.contains_key(BGTASK_KEY));
            assert_eq!(
                ack.extra.get("keep_ack_meta"),
                Some(&serde_json::Value::String("kept-ack".to_string()))
            );
            let report = request
                .messages
                .iter()
                .find(|message| message.content == "report visible body")
                .expect("seeded report visible");
            assert_eq!(report.role, Role::System);
            assert!(!report.extra.contains_key(BGTASK_REPORT_KEY));
            assert_eq!(
                report.extra.get("keep_report_meta"),
                Some(&serde_json::Value::String("kept-report".to_string()))
            );
            let encoded = serde_json::to_string(request).expect("request serializes");
            assert!(!encoded.contains(REPORT_PRIVATE));
            assert!(!encoded.contains(ACK_PRIVATE));
            assert!(!encoded.contains("\"bgtask\""));
            assert!(!encoded.contains("\"bgtask_report\""));
        }

        let stored = store.messages(&meta.session_id, &agent_id);
        let stored_ack = stored
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("seeded-bg-call"))
            .expect("persisted ack");
        assert_eq!(
            stored_ack.extra.get(BGTASK_KEY),
            Some(&ack_extra),
            "stored history must keep durable ack provenance untouched"
        );
        let stored_report = stored
            .iter()
            .find(|message| message.content == "report visible body")
            .expect("persisted report");
        assert_eq!(
            stored_report.extra.get(BGTASK_REPORT_KEY),
            Some(&report_extra),
            "stored history must keep durable report provenance untouched"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn final_reply_anchors_require_trusted_completion_and_valid_assistant_shape() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "anchor-test".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| {
                Box::pin(async move {
                    let response = match index {
                        0 => {
                            let mut response = common::text_response("filtered response");
                            response.finish_reason = FinishReason::Error;
                            response
                        }
                        1 => {
                            let mut response = common::text_response("incomplete response");
                            response.finish_reason = FinishReason::MaxTokens;
                            response
                        }
                        2 => common::text_response("hook tool id"),
                        3 => common::text_response("hook non-assistant"),
                        _ => common::text_response("eligible final"),
                    };
                    Ok(response)
                })
            },
        );
        let provider = FakeProvider::new("anchor-test", responder);
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_AFTER_RESPONSE,
                0,
                mutate_turn_anchor_test_response,
            )
            .unwrap();

        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut responses = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        for (turn_id, input, expected) in [
            ("provider-error", "error input", "filtered response"),
            ("provider-max-tokens", "incomplete input", "incomplete response"),
            ("hook-tool-id", "shape input", "hook tool id"),
            ("hook-wrong-role", "role input", "hook non-assistant"),
            ("eligible-final", "normal input", "eligible final"),
        ] {
            harness.submit(&meta.session_id, turn_id, input).await;
            let done =
                Harness::next_completion(&mut completed, &TurnId::new(turn_id)).await;
            assert_eq!(done.status, TurnCompletionStatus::Completed);
            assert_eq!(done.final_content.as_deref(), Some(expected));
            let response = responses
                .recv()
                .await
                .expect("llm response completed event");
            assert_eq!(response.payload.turn_id, TurnId::new(turn_id));
            assert_eq!(
                response.payload.llm_call_id,
                (turn_id != "provider-error").then_some(0),
                "trusted pre-hook finish acceptance controls the completion ID"
            );
        }

        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let messages = store.messages(&meta.session_id, &agent_id);
        let retained_error = messages
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "filtered response")
            .expect("error response remains in ordinary history");
        assert!(!retained_error.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY));

        let retained_incomplete = messages
            .iter()
            .find(|message| {
                message.role == Role::Assistant && message.content == "incomplete response"
            })
            .expect("incomplete response remains in ordinary history");
        let incomplete_anchor = turn_display_anchor(retained_incomplete);
        assert_eq!(incomplete_anchor.kind, TurnDisplayAnchorKind::FinalReply);
        assert_eq!(incomplete_anchor.interval_index, Some(0));

        let hook_forged_shape = messages
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "hook tool id")
            .expect("hook-shaped response remains in ordinary history");
        assert_eq!(hook_forged_shape.tool_call_id.as_deref(), Some("forged"));
        assert!(!hook_forged_shape
            .extra
            .contains_key(TURN_DISPLAY_ANCHOR_KEY));

        let hook_forged_role = messages
            .iter()
            .find(|message| {
                message.content == "hook non-assistant" && message.role == Role::User
            })
            .expect("hook role mutation remains in ordinary history");
        assert!(!hook_forged_role
            .extra
            .contains_key(TURN_DISPLAY_ANCHOR_KEY));

        let eligible = messages
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "eligible final")
            .expect("eligible final remains in ordinary history");
        assert_eq!(
            turn_display_anchor(eligible).kind,
            TurnDisplayAnchorKind::FinalReply
        );
        let records = store.turn_metrics(&meta.session_id);
        assert_eq!(records.len(), 5);
        let record_for = |turn: &str| {
            records
                .iter()
                .find(|record| record.turn_id.0.as_str() == turn)
                .expect("turn metrics record")
        };
        assert!(record_for("provider-error").intervals.is_empty());
        let truncated = record_for("provider-max-tokens");
        assert!(truncated.response_ledger);
        assert_eq!(truncated.intervals.len(), 1);
        assert_eq!(truncated.intervals[0].index, 0);
        assert_eq!(truncated.intervals[0].totals.completed_responses, 1);
        assert!(record_for("hook-tool-id").intervals.is_empty());
        assert!(record_for("hook-wrong-role").intervals.is_empty());
        let eligible_record = record_for("eligible-final");
        assert_eq!(eligible_record.intervals.len(), 1);
        assert_eq!(
            eligible_record.intervals[0].totals.completed_responses,
            1
        );
        assert_eq!(provider.call_count(), 5);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn native_continuation_is_masked_from_hooks_and_only_runtime_state_is_committed() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "account-a".to_string(),
        };
        let responder: Respond = Arc::new({
            let capability = capability.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let capability = capability.clone();
                Box::pin(async move {
                    let mut response = common::text_response("native-response");
                    response.message.extra.insert(
                        TURN_DISPLAY_ANCHOR_KEY.to_string(),
                        serde_json::json!({ "forged": true }),
                    );
                    response.message.extra.insert(
                        "provider_trace".to_string(),
                        serde_json::json!("provider-value"),
                    );
                    response.extra.insert(
                        TURN_DISPLAY_ANCHOR_KEY.to_string(),
                        serde_json::json!({ "forged": true }),
                    );
                    response.extra.insert(
                        "provider_response_meta".to_string(),
                        serde_json::json!("provider-response-value"),
                    );
                    Ok(response_with_native_continuation(
                        response,
                        &request,
                        &capability,
                    ))
                })
            }
        });
        let provider = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            responder,
        );
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        let hook_responses = Arc::new(Mutex::new(Vec::<LlmResponse>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .set_local(&HOOK_RESPONSES, Arc::clone(&hook_responses));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_and_forge_request)
            .unwrap();
        harness
            .root
            .hooks()
            .register(&hooks::LLM_AFTER_RESPONSE, 0, record_and_forge_response)
            .unwrap();

        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut responses = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        harness.submit(&meta.session_id, "native-first", "first").await;
        let first_done = Harness::next_completion(&mut completed, &TurnId::new("native-first")).await;
        assert_eq!(first_done.status, TurnCompletionStatus::Completed);
        let first_event = responses.recv().await.expect("first native response event");
        let first_continuation = first_event
            .payload
            .message
            .extra
            .get(PROVIDER_CONTINUATION_KEY)
            .expect("runtime restores provider continuation on committed history")
            .clone();
        assert_eq!(
            first_event.payload.message.extra.get("provider_trace"),
            Some(&serde_json::json!("provider-value"))
        );
        assert_eq!(
            first_event
                .payload
                .message
                .extra
                .get("response_hook_message_meta"),
            Some(&serde_json::json!("preserved"))
        );
        assert!(first_event
            .payload
            .message
            .extra
            .get(THINKING_DISPLAY_KEY)
            .is_none());

        harness.submit(&meta.session_id, "native-second", "second").await;
        let second_done =
            Harness::next_completion(&mut completed, &TurnId::new("native-second")).await;
        assert_eq!(second_done.status, TurnCompletionStatus::Completed);
        let second_event = responses.recv().await.expect("second native response event");
        assert!(second_event
            .payload
            .message
            .extra
            .contains_key(PROVIDER_CONTINUATION_KEY));

        let hooked_requests = hook_requests.lock().unwrap().clone();
        assert_eq!(hooked_requests.len(), 2);
        for request in &hooked_requests {
            assert!(request.messages.iter().all(|message| {
                !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
                    && !message.extra.contains_key(THINKING_DISPLAY_KEY)
                    && !message.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY)
                    && !message.extra.contains_key(BGTASK_KEY)
                    && !message.extra.contains_key(BGTASK_REPORT_KEY)
            }));
            assert!(!request.extra.contains_key(PROVIDER_CONTINUATION_KEY));
            assert!(!request.extra.contains_key(THINKING_DISPLAY_KEY));
            assert!(!request.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY));
            assert!(!request.extra.contains_key(BGTASK_KEY));
            assert!(!request.extra.contains_key(BGTASK_REPORT_KEY));
        }
        let provider_request = provider.request(1);
        assert!(!provider_request.extra.contains_key(PROVIDER_CONTINUATION_KEY));
        assert!(!provider_request.extra.contains_key(THINKING_DISPLAY_KEY));
        assert!(!provider_request.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY));
        assert!(!provider_request.extra.contains_key(BGTASK_KEY));
        assert!(!provider_request.extra.contains_key(BGTASK_REPORT_KEY));
        assert!(provider_request
            .messages
            .iter()
            .all(|message| !message.extra.contains_key(BGTASK_KEY)
                && !message.extra.contains_key(BGTASK_REPORT_KEY)));
        let prior_assistant = provider_request
            .messages
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("prior assistant in the provider request");
        assert_eq!(
            prior_assistant.extra.get(PROVIDER_CONTINUATION_KEY),
            Some(&first_continuation),
            "the runtime must discard hook forgery and reattach authoritative state"
        );
        assert!(prior_assistant.extra.get(THINKING_DISPLAY_KEY).is_none());
        assert!(prior_assistant.extra.get(TURN_DISPLAY_ANCHOR_KEY).is_none());
        assert_eq!(
            prior_assistant.extra.get("provider_trace"),
            Some(&serde_json::json!("provider-value"))
        );
        assert_eq!(
            provider_request
                .messages
                .iter()
                .filter(|message| message.extra.contains_key(PROVIDER_CONTINUATION_KEY))
                .count(),
            1
        );
        assert!(provider_request
            .messages
            .iter()
            .all(|message| !message.extra.contains_key(THINKING_DISPLAY_KEY)
                && !message.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY)));

        let hooked_responses = hook_responses.lock().unwrap().clone();
        assert_eq!(hooked_responses.len(), 2);
        for response in &hooked_responses {
            assert!(!response
                .message
                .extra
                .contains_key(PROVIDER_CONTINUATION_KEY));
            assert!(!response.message.extra.contains_key(THINKING_DISPLAY_KEY));
            assert!(!response
                .message
                .extra
                .contains_key(TURN_DISPLAY_ANCHOR_KEY));
            assert!(!response.message.extra.contains_key(BGTASK_KEY));
            assert!(!response.message.extra.contains_key(BGTASK_REPORT_KEY));
            assert!(!response.extra.contains_key(PROVIDER_CONTINUATION_KEY));
            assert!(!response.extra.contains_key(THINKING_DISPLAY_KEY));
            assert!(!response.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY));
            assert!(!response.extra.contains_key(BGTASK_KEY));
            assert!(!response.extra.contains_key(BGTASK_REPORT_KEY));
        }
        assert_eq!(
            hooked_responses[0].extra.get("provider_response_meta"),
            Some(&serde_json::json!("provider-response-value"))
        );
        assert_eq!(provider.call_count(), 2);
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let stored = store.messages(&meta.session_id, &agent_id);
        let stored_continuations: Vec<_> = stored
            .iter()
            .filter_map(|message| message.extra.get(PROVIDER_CONTINUATION_KEY))
            .cloned()
            .collect();
        assert_eq!(stored_continuations.len(), 2);
        assert_eq!(stored_continuations[0], first_continuation);
        let root_record = store
            .turn_metrics(&meta.session_id)
            .into_iter()
            .find(|record| record.turn_id == TurnId::new("native-first"))
            .expect("root execution record");
        let first_input = stored
            .iter()
            .find(|message| message.role == Role::User && message.content == "first")
            .expect("first root input");
        let input_anchor = turn_display_anchor(first_input);
        assert_eq!(input_anchor.kind, TurnDisplayAnchorKind::ExecutionInput);
        assert_eq!(input_anchor.agent_id, agent_id);
        assert_eq!(input_anchor.turn_id, TurnId::new("native-first"));
        assert_eq!(input_anchor.record_id, root_record.record_id);
        assert_eq!(input_anchor.root_record_id, root_record.record_id);
        assert_eq!(input_anchor.parent_record_id, None);
        assert_eq!(input_anchor.parent_agent_id, None);
        assert_eq!(input_anchor.root_reply_ordinal, None);
        let first_reply = stored
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "native-response")
            .expect("first accepted root reply");
        let reply_anchor = turn_display_anchor(first_reply);
        assert_eq!(reply_anchor.kind, TurnDisplayAnchorKind::FinalReply);
        assert_eq!(reply_anchor.record_id, root_record.record_id);
        assert_eq!(reply_anchor.root_record_id, root_record.record_id);
        assert_eq!(reply_anchor.root_reply_ordinal, None);
        assert_eq!(first_event.payload.message, *first_reply);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn settled_native_retarget_uses_ordinary_history_without_mutating_store() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "origin".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "account-a".to_string(),
        };
        let origin = NativeTestProvider::new(
            "origin",
            capability.dialect,
            &capability.scope,
            native_text_responder(capability.clone(), "origin"),
        );
        let redirected = NativeTestProvider::new(
            "redirected",
            capability.dialect,
            &capability.scope,
            native_text_responder(capability.clone(), "redirected"),
        );
        let wrong_target = NativeTestProvider::new(
            "wrong-target",
            capability.dialect,
            &capability.scope,
            native_text_responder(capability.clone(), "wrong"),
        );
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&origin)));
            providers.declare_provider(as_native_provider(Arc::clone(&redirected)));
            providers.declare_provider(as_native_provider(Arc::clone(&wrong_target)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store_for_setup)))
                .unwrap();
        })
        .await;
        let target = Arc::new(Mutex::new(Some("redirected".to_string())));
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness.root.set_local(&HOOK_RETARGET, Arc::clone(&target));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 1, retarget_request)
            .unwrap();

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "retarget-first", "first").await;
        let first_done =
            Harness::next_completion(&mut completed, &TurnId::new("retarget-first")).await;
        assert_eq!(first_done.status, TurnCompletionStatus::Completed);
        assert_eq!(origin.call_count(), 0);
        assert_eq!(redirected.call_count(), 1);
        assert_eq!(redirected.request(0).provider, "redirected");
        let initial_history = store.messages(&meta.session_id, &agent_id);
        let original_reply = initial_history
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("first native reply");
        let original_continuation = original_reply
            .extra
            .get(PROVIDER_CONTINUATION_KEY)
            .expect("first native continuation")
            .clone();

        *target.lock().unwrap() = Some("wrong-target".to_string());
        harness.submit(&meta.session_id, "retarget-second", "second").await;
        let second_done =
            Harness::next_completion(&mut completed, &TurnId::new("retarget-second")).await;
        assert_eq!(second_done.status, TurnCompletionStatus::Completed);
        assert_eq!(second_done.final_content.as_deref(), Some("wrong"));
        assert_eq!(origin.call_count(), 0);
        assert_eq!(redirected.call_count(), 1);
        assert_eq!(wrong_target.call_count(), 1);
        let ordinary_request = wrong_target.request(0);
        let old_reply = ordinary_request
            .messages
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "redirected")
            .expect("settled assistant remains ordinary history");
        assert!(old_reply.extra.get(PROVIDER_CONTINUATION_KEY).is_none());
        let hooked_requests = hook_requests.lock().unwrap().clone();
        assert_eq!(hooked_requests.len(), 2);
        assert!(hooked_requests.iter().all(|request| {
            request.messages.iter().all(|message| {
                !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
            })
        }));
        let final_history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(
            &final_history[..initial_history.len()],
            initial_history.as_slice()
        );
        let stored_reply = final_history
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "redirected")
            .expect("original reply remains authoritative");
        assert_eq!(
            stored_reply.extra.get(PROVIDER_CONTINUATION_KEY),
            Some(&original_continuation)
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn active_hook_prefix_mutation_rejects_required_native_state_before_dispatch() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "account-a".to_string(),
        };
        let provider = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            native_tool_then_text_responder(
                capability.clone(),
                "active-call",
                "must not dispatch",
            ),
        );
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let provider_for_setup = Arc::clone(&provider);
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(provider_for_setup));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
            root.register_service::<dyn ToolExecutor>(as_executor(executor_for_setup))
                .unwrap();
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        // The second iteration still has an active assistant tool batch; drifting its request
        // prefix must fail before the provider dispatch.
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                mutate_native_prefix_after_tool_result,
            )
            .unwrap();
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 1, record_llm_request)
            .unwrap();

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "active-prefix-drift", "run tool")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("active-prefix-drift")).await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert_eq!(provider.call_count(), 1);
        let batches = executor.batches();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].calls.len(), 1);
        assert_eq!(batches[0].calls[0].id, "active-call");
        let hooked_requests = hook_requests.lock().unwrap().clone();
        assert_eq!(hooked_requests.len(), 2);
        assert!(hooked_requests[0]
            .messages
            .iter()
            .all(|message| message.role != Role::Tool));
        assert_eq!(hooked_requests[0].messages[0].content, "run tool");
        assert_eq!(
            hooked_requests[1].messages[0].content,
            "run tool (hook mutation)"
        );
        assert!(hooked_requests[1]
            .messages
            .iter()
            .any(|message| message.role == Role::Tool));
        assert!(hooked_requests.iter().all(|request| {
            request.messages.iter().all(|message| {
                !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
            })
        }));
        let history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(history.len(), 3);
        assert_eq!(history[0].role, Role::User);
        assert_eq!(history[0].content, "run tool");
        assert_eq!(history[1].role, Role::Assistant);
        assert!(history[1]
            .tool_calls
            .iter()
            .any(|call| call.id == "active-call"));
        assert!(history[1].extra.contains_key(PROVIDER_CONTINUATION_KEY));
        assert_eq!(history[2].role, Role::Tool);
        assert_eq!(history[2].tool_call_id.as_deref(), Some("active-call"));
        assert_eq!(
            history[2]
                .extra
                .get(rcode_protocol::TOOL_RESULT_IS_ERROR_KEY),
            Some(&serde_json::json!(false))
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn settled_hook_prefix_mutation_uses_ordinary_history_without_mutating_store() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "account-a".to_string(),
        };
        let responder: Respond = Arc::new({
            let capability = capability.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let capability = capability.clone();
                Box::pin(async move {
                    let content = if index == 0 {
                        "initial native reply"
                    } else {
                        "post-drift native reply"
                    };
                    Ok(response_with_native_continuation(
                        common::text_response(content),
                        &request,
                        &capability,
                    ))
                })
            }
        });
        let provider = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            responder,
        );
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let provider_for_setup = Arc::clone(&provider);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(provider_for_setup));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 1, record_llm_request)
            .unwrap();

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "settled-hook-first", "initial input")
            .await;
        let first_done =
            Harness::next_completion(&mut completed, &TurnId::new("settled-hook-first")).await;
        assert_eq!(first_done.status, TurnCompletionStatus::Completed);
        assert_eq!(
            first_done.final_content.as_deref(),
            Some("initial native reply")
        );
        assert_eq!(provider.call_count(), 1);
        let initial_history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(initial_history.len(), 2);
        let original_reply = initial_history
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("initial native reply");
        let original_continuation_value = original_reply
            .extra
            .get(PROVIDER_CONTINUATION_KEY)
            .expect("initial native continuation")
            .clone();
        let original_continuation: ProviderContinuation =
            serde_json::from_value(original_continuation_value.clone())
                .expect("initial continuation parses");

        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, mutate_native_prefix)
            .unwrap();
        // The new user input settles the prior native reply, so hook prefix drift falls back
        // to ordinary history for that settled entry.
        harness
            .submit(&meta.session_id, "settled-hook-second", "second input")
            .await;
        let second_done =
            Harness::next_completion(&mut completed, &TurnId::new("settled-hook-second")).await;
        assert_eq!(second_done.status, TurnCompletionStatus::Completed);
        assert_eq!(
            second_done.final_content.as_deref(),
            Some("post-drift native reply")
        );
        assert_eq!(provider.call_count(), 2);
        let first_request = provider.request(0);
        let drifted_request = provider.request(1);
        assert_eq!(drifted_request.provider, first_request.provider);
        assert_eq!(drifted_request.model, first_request.model);
        assert_eq!(drifted_request.tools, first_request.tools);
        assert_eq!(
            drifted_request.messages[0].content,
            "initial input (hook mutation)"
        );
        assert!(drifted_request.messages.iter().all(|message| {
            !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
        }));
        let drifted_reply = drifted_request
            .messages
            .iter()
            .find(|message| {
                message.role == Role::Assistant && message.content == "initial native reply"
            })
            .expect("settled assistant remains ordinary history");
        assert!(drifted_reply
            .extra
            .get(PROVIDER_CONTINUATION_KEY)
            .is_none());
        let drifted_prefix = native_prefix_digest(&drifted_request, 1);
        assert_eq!(original_continuation.provider, drifted_request.provider);
        assert_eq!(original_continuation.model, drifted_request.model);
        assert_eq!(original_continuation.dialect, capability.dialect);
        assert_eq!(original_continuation.scope, capability.scope);
        assert_ne!(
            original_continuation.prefix, drifted_prefix,
            "the hook must drift the settled request-prefix fingerprint"
        );
        let hooked_requests = hook_requests.lock().unwrap().clone();
        assert_eq!(hooked_requests.len(), 2);
        assert_eq!(
            hooked_requests[1].messages[0].content,
            "initial input (hook mutation)"
        );
        assert!(hooked_requests.iter().all(|request| {
            request.messages.iter().all(|message| {
                !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
            })
        }));
        let final_history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(
            &final_history[..initial_history.len()],
            initial_history.as_slice()
        );
        assert_eq!(final_history.len(), initial_history.len() + 2);
        let stored_reply = final_history
            .iter()
            .find(|message| {
                message.role == Role::Assistant && message.content == "initial native reply"
            })
            .expect("original reply remains authoritative");
        assert_eq!(
            stored_reply.extra.get(PROVIDER_CONTINUATION_KEY),
            Some(&original_continuation_value)
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn settled_fallback_uses_ordinary_history_without_native_continuation() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            fallback_models: vec!["other/m:default".to_string()],
            max_retries: 0,
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let native_capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "account-a".to_string(),
        };
        let native_responder: Respond = Arc::new({
            let capability = native_capability.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let capability = capability.clone();
                Box::pin(async move {
                    if index == 0 {
                        Ok(response_with_native_continuation(
                            common::text_response("stored"),
                            &request,
                            &capability,
                        ))
                    } else {
                        Err(CoreError::External {
                            extension: "native-test".to_string(),
                            message: "fail before response".to_string(),
                        })
                    }
                })
            }
        });
        let native = NativeTestProvider::new(
            "native",
            native_capability.dialect,
            &native_capability.scope,
            native_responder,
        );
        let other_capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::DeepseekChat,
            scope: "account-b".to_string(),
        };
        let other = NativeTestProvider::new(
            "other",
            other_capability.dialect,
            &other_capability.scope,
            native_text_responder(other_capability.clone(), "wrong dialect"),
        );
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&native)));
            providers.declare_provider(as_native_provider(Arc::clone(&other)));
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "fallback-first", "first").await;
        let first_done =
            Harness::next_completion(&mut completed, &TurnId::new("fallback-first")).await;
        assert_eq!(first_done.status, TurnCompletionStatus::Completed);

        harness.submit(&meta.session_id, "fallback-second", "second").await;
        let second_done =
            Harness::next_completion(&mut completed, &TurnId::new("fallback-second")).await;
        assert_eq!(second_done.status, TurnCompletionStatus::Completed);
        assert_eq!(native.call_count(), 2);
        assert_eq!(other.call_count(), 1);
        let hooked = hook_requests.lock().unwrap().clone();
        let fallback = hooked
            .iter()
            .find(|request| request.provider == "other")
            .expect("fallback receives a fresh hook request");
        assert!(fallback
            .messages
            .iter()
            .all(|message| !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)));
        assert_eq!(second_done.final_content.as_deref(), Some("wrong dialect"));
        let provider_request = other.request(0);
        assert!(provider_request
            .messages
            .iter()
            .all(|message| !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn disabling_native_provider_aborts_continuation_without_fallback() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            fallback_models: vec!["other/m:default".to_string()],
            max_retries: 0,
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let native_capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "account-a".to_string(),
        };
        let native_responder: Respond = Arc::new({
            let capability = native_capability.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let capability = capability.clone();
                Box::pin(async move {
                    let response = if index == 0 {
                        common::tool_response(
                            "working",
                            vec![common::tool_call("native-call", "lookup", &[])],
                        )
                    } else {
                        common::text_response("unexpected native continuation")
                    };
                    Ok(response_with_native_continuation(
                        response,
                        &request,
                        &capability,
                    ))
                })
            }
        });
        let native = NativeTestProvider::new(
            "native",
            native_capability.dialect,
            &native_capability.scope,
            native_responder,
        );
        let other_capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::DeepseekChat,
            scope: "account-b".to_string(),
        };
        let other = NativeTestProvider::new(
            "other",
            other_capability.dialect,
            &other_capability.scope,
            native_text_responder(other_capability.clone(), "fallback"),
        );
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&native)));
            providers.declare_provider(as_native_provider(Arc::clone(&other)));
            let provider_plugin = Arc::clone(providers);
            let executor = FakeExecutor::new(Arc::new(
                move |_scope: Scope,
                      _batch_id: String,
                      calls: Vec<ToolCallRequest>|
                      -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                    let provider_plugin = Arc::clone(&provider_plugin);
                    Box::pin(async move {
                        provider_plugin.disable_provider("native")?;
                        Ok(common::ok_results(&calls))
                    })
                },
            ));
            root.register_service::<dyn ToolExecutor>(as_executor(executor))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut request_sent = harness.observe(&topics::LLM_REQUEST_SENT);
        harness.submit(&meta.session_id, "disabled-native", "run tool").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("disabled-native")).await;

        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert_eq!(native.call_count(), 1);
        let request_events = request_sent
            .drain_observer_snapshot()
            .expect("request-sent observer");
        assert_eq!(
            request_events.len(),
            1,
            "only the initial native provider dispatch emits a request event"
        );
        assert_eq!(request_events[0].payload.provider, "native");
        assert_eq!(other.call_count(), 0);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn native_tool_loop_pins_provider_arc_across_owner_replacement() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "account-a".to_string(),
        };
        let responder: Respond = Arc::new({
            let capability = capability.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let capability = capability.clone();
                Box::pin(async move {
                    let response = if index == 0 {
                        common::tool_response(
                            "working",
                            vec![common::tool_call("native-call", "lookup", &[])],
                        )
                    } else {
                        common::text_response("done")
                    };
                    Ok(response_with_native_continuation(
                        response,
                        &request,
                        &capability,
                    ))
                })
            }
        });
        let provider = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            responder,
        );
        let replacement_capability = NativeContinuationCapability {
            dialect: capability.dialect,
            scope: "account-b".to_string(),
        };
        let replacement = NativeTestProvider::new(
            "native",
            replacement_capability.dialect,
            &replacement_capability.scope,
            native_text_responder(replacement_capability.clone(), "replacement"),
        );

        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        let provider_plugin = Arc::clone(&harness.provider_plugin);
        let replacement_provider: Arc<dyn LlmProvider> = replacement.clone();
        let executor = FakeExecutor::new(Arc::new({
            let provider_plugin = Arc::clone(&provider_plugin);
            let replacement_provider = Arc::clone(&replacement_provider);
            move |_scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let provider_plugin = Arc::clone(&provider_plugin);
                let replacement_provider = Arc::clone(&replacement_provider);
                Box::pin(async move {
                    provider_plugin.replace_provider(replacement_provider)?;
                    common::respond_ok_results(calls).await
                })
            }
        }));
        harness
            .root
            .register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(Arc::clone(&executor)))
            .unwrap();

        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "native-loop", "run tool").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("native-loop")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("done"));
        assert_eq!(executor.batches().len(), 1);
        assert_eq!(provider.call_count(), 2);
        assert_eq!(replacement.call_count(), 0);
        let replacement_session = harness.create_session().await;
        harness
            .submit(
                &replacement_session.session_id,
                "replacement-dispatch",
                "dispatch replacement",
            )
            .await;
        let replacement_done = Harness::next_completion(
            &mut completed,
            &TurnId::new("replacement-dispatch"),
        )
        .await;
        assert_eq!(replacement_done.status, TurnCompletionStatus::Completed);
        assert_eq!(replacement_done.final_content.as_deref(), Some("replacement"));
        assert_eq!(provider.call_count(), 2);
        assert_eq!(replacement.call_count(), 1);


        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let history = store.messages(&meta.session_id, &agent_id);
        let committed = history
            .iter()
            .find(|message| message.role == Role::Assistant && !message.tool_calls.is_empty())
            .expect("native tool-call assistant committed to leased history");
        let second_request = provider.request(1);
        let replayed = second_request
            .messages
            .iter()
            .find(|message| message.role == Role::Assistant && !message.tool_calls.is_empty())
            .expect("native tool-call assistant replayed locally");
        assert_eq!(
            replayed.extra.get(PROVIDER_CONTINUATION_KEY),
            committed.extra.get(PROVIDER_CONTINUATION_KEY)
        );
        let tool_result = history
            .iter()
            .find(|message| message.role == Role::Tool)
            .expect("one tool result committed");
        assert_eq!(tool_result.tool_call_id.as_deref(), Some("native-call"));
        assert_eq!(
            tool_result.extra.get(rcode_protocol::TOOL_RESULT_IS_ERROR_KEY),
            Some(&serde_json::json!(false))
        );
        let root_input = history
            .iter()
            .find(|message| message.role == Role::User && message.content == "run tool")
            .expect("root input");
        let root_input_anchor = turn_display_anchor(root_input);
        assert_eq!(root_input_anchor.kind, TurnDisplayAnchorKind::ExecutionInput);
        assert!(committed.extra.get(TURN_DISPLAY_ANCHOR_KEY).is_none());
        let final_reply = history
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "done")
            .expect("accepted final reply");
        let final_anchor = turn_display_anchor(final_reply);
        let root_record = store
            .turn_metrics(&meta.session_id)
            .into_iter()
            .find(|record| record.turn_id == TurnId::new("native-loop"))
            .expect("root execution record");
        assert_eq!(final_anchor.kind, TurnDisplayAnchorKind::FinalReply);
        assert_eq!(final_anchor.record_id, root_record.record_id);
        assert_eq!(final_anchor.root_record_id, root_record.record_id);
        assert_eq!(final_anchor.root_reply_ordinal, None);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn settled_native_scope_change_a_to_b_to_a_preserves_history_and_results() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            max_tool_iterations: 1,
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability_a = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "credential-a".to_string(),
        };
        let capability_b = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "credential-b".to_string(),
        };
        let provider_a = NativeTestProvider::new(
            "native",
            capability_a.dialect,
            &capability_a.scope,
            Arc::new({
                let capability = capability_a.clone();
                move |_scope: Scope,
                      request: LlmRequest,
                      index: usize|
                      -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let capability = capability.clone();
                    Box::pin(async move {
                        let response = if index == 0 {
                            common::tool_response(
                                "working",
                                vec![common::tool_call("settled-call", "lookup", &[])],
                            )
                        } else {
                            common::text_response("A response")
                        };
                        Ok(response_with_native_continuation(
                            response,
                            &request,
                            &capability,
                        ))
                    })
                }
            }),
        );
        let provider_b = NativeTestProvider::new(
            "native",
            capability_b.dialect,
            &capability_b.scope,
            native_text_responder(capability_b.clone(), "B response"),
        );
        let store = MemoryStore::new();
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&provider_a)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.register_service::<dyn ToolExecutor>(as_executor(Arc::clone(&executor)))
                .unwrap();
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "scope-a-first", "run tool").await;
        let first_done =
            Harness::next_completion(&mut completed, &TurnId::new("scope-a-first")).await;
        assert_eq!(first_done.status, TurnCompletionStatus::MaxIterationsReached);
        assert_eq!(executor.batches().len(), 1);
        assert_eq!(provider_a.call_count(), 1);
        let initial_history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(initial_history.len(), 3);
        let original_continuation = initial_history[1]
            .extra
            .get(PROVIDER_CONTINUATION_KEY)
            .expect("A's native tool continuation")
            .clone();
        assert_eq!(initial_history[2].role, Role::Tool);
        assert_eq!(
            initial_history[2].tool_call_id.as_deref(),
            Some("settled-call")
        );

        let provider_b_dyn: Arc<dyn LlmProvider> = provider_b.clone();
        harness
            .provider_plugin
            .replace_provider(provider_b_dyn)
            .expect("replace A with B identity");
        harness.submit(&meta.session_id, "scope-b", "continue").await;
        let second_done =
            Harness::next_completion(&mut completed, &TurnId::new("scope-b")).await;
        assert_eq!(second_done.status, TurnCompletionStatus::Completed);
        assert_eq!(provider_b.call_count(), 1);
        let request_b = provider_b.request(0);
        let ordinary_call = request_b
            .messages
            .iter()
            .find(|message| {
                message.role == Role::Assistant
                    && message
                        .tool_calls
                        .iter()
                        .any(|call| call.id == "settled-call")
            })
            .expect("settled tool call remains in ordinary history");
        assert!(ordinary_call.extra.get(PROVIDER_CONTINUATION_KEY).is_none());
        let ordinary_result = request_b
            .messages
            .iter()
            .find(|message| {
                message.role == Role::Tool
                    && message.tool_call_id.as_deref() == Some("settled-call")
            })
            .expect("ordinary tool result remains in history");
        assert_eq!(
            ordinary_result
                .extra
                .get(rcode_protocol::TOOL_RESULT_IS_ERROR_KEY),
            Some(&serde_json::json!(false))
        );
        assert!(request_b.messages.iter().all(|message| {
            !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
                && !message.extra.contains_key(THINKING_DISPLAY_KEY)
                && !message.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY)
        }));

        let provider_a_dyn: Arc<dyn LlmProvider> = provider_a.clone();
        harness
            .provider_plugin
            .replace_provider(provider_a_dyn)
            .expect("restore A identity");
        harness.submit(&meta.session_id, "scope-a-again", "continue again").await;
        let third_done =
            Harness::next_completion(&mut completed, &TurnId::new("scope-a-again")).await;
        assert_eq!(third_done.status, TurnCompletionStatus::Completed);
        assert_eq!(provider_a.call_count(), 2);
        assert_eq!(provider_b.call_count(), 1);
        assert_eq!(executor.batches().len(), 1, "settled tool is never rerun");
        let request_a_again = provider_a.request(1);
        let replayed_a_call = request_a_again
            .messages
            .iter()
            .find(|message| {
                message.role == Role::Assistant
                    && message
                        .tool_calls
                        .iter()
                        .any(|call| call.id == "settled-call")
            })
            .expect("original tool call remains in A's replay");
        assert_eq!(
            replayed_a_call.extra.get(PROVIDER_CONTINUATION_KEY),
            Some(&original_continuation)
        );
        let b_reply = request_a_again
            .messages
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "B response")
            .expect("B's final assistant message remains in ordinary history");
        assert!(b_reply.extra.get(PROVIDER_CONTINUATION_KEY).is_none());
        assert_eq!(
            request_a_again
                .messages
                .iter()
                .filter(|message| message.extra.contains_key(PROVIDER_CONTINUATION_KEY))
                .count(),
            1
        );
        assert!(request_a_again.messages.iter().all(|message| {
            !message.extra.contains_key(THINKING_DISPLAY_KEY)
                && !message.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY)
        }));
        let hooked_requests = hook_requests.lock().unwrap().clone();
        assert_eq!(hooked_requests.len(), 3);
        assert!(hooked_requests.iter().all(|request| {
            !request.extra.contains_key(PROVIDER_CONTINUATION_KEY)
                && request.messages.iter().all(|message| {
                    !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
                        && !message.extra.contains_key(THINKING_DISPLAY_KEY)
                        && !message.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY)
                })
        }));
        let final_history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(&final_history[..initial_history.len()], initial_history.as_slice());
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn settled_native_history_uses_ordinary_replay_after_capability_loss() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "credential-a".to_string(),
        };
        let native = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            native_text_responder(capability.clone(), "native response"),
        );
        let ordinary = FakeProvider::new("native", text_responder("ordinary response"));
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&native)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "capability-present", "first").await;
        let first_done = Harness::next_completion(
            &mut completed,
            &TurnId::new("capability-present"),
        )
        .await;
        assert_eq!(first_done.status, TurnCompletionStatus::Completed);
        let initial_history = store.messages(&meta.session_id, &agent_id);
        let original_continuation = initial_history
            .iter()
            .find(|message| message.role == Role::Assistant)
            .and_then(|message| message.extra.get(PROVIDER_CONTINUATION_KEY))
            .expect("native response continuation")
            .clone();

        harness
            .provider_plugin
            .replace_provider(as_provider(Arc::clone(&ordinary)))
            .expect("replace native provider with one lacking native capability");
        harness.submit(&meta.session_id, "capability-absent", "second").await;
        let second_done = Harness::next_completion(
            &mut completed,
            &TurnId::new("capability-absent"),
        )
        .await;
        assert_eq!(second_done.status, TurnCompletionStatus::Completed);
        assert_eq!(ordinary.call_count(), 1);
        let request = ordinary.request(0);
        let old_reply = request
            .messages
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "native response")
            .expect("native reply remains ordinary history");
        assert!(old_reply.extra.get(PROVIDER_CONTINUATION_KEY).is_none());
        let hooked_requests = hook_requests.lock().unwrap().clone();
        assert_eq!(hooked_requests.len(), 2);
        assert!(hooked_requests.iter().all(|request| {
            request.messages.iter().all(|message| {
                !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
            })
        }));
        let final_history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(&final_history[..initial_history.len()], initial_history.as_slice());
        let stored_reply = final_history
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "native response")
            .expect("native reply remains authoritative");
        assert_eq!(
            stored_reply.extra.get(PROVIDER_CONTINUATION_KEY),
            Some(&original_continuation)
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn settled_history_removed_last_tool_uses_ordinary_history_without_readvertising_or_executing() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            max_tool_iterations: 1,
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "account-a".to_string(),
        };
        let provider = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            native_tool_then_text_responder(
                capability.clone(),
                "removed-tool-call",
                "post-removal reply",
            ),
        );
        let store = MemoryStore::new();
        let reservation_slot = Arc::new(Mutex::new(None::<ToolReservation>));
        let store_for_setup = Arc::clone(&store);
        let provider_for_setup = Arc::clone(&provider);
        let reservation_for_setup = Arc::clone(&reservation_slot);
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, |root, providers, tools| {
            providers.declare_provider(as_native_provider(provider_for_setup));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
            root.register_service::<dyn ToolExecutor>(as_executor(executor_for_setup))
                .unwrap();
            let reservation = tools.reserve("lookup").expect("reserve lookup tool");
            tools
                .register_reserved(
                    &reservation,
                    Arc::new(LookupTestTool),
                    ToolVisibility::Visible,
                )
                .expect("register lookup tool");
            *reservation_for_setup.lock().unwrap() = Some(reservation);
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "removed-tool-first", "run lookup")
            .await;
        let first_done =
            Harness::next_completion(&mut completed, &TurnId::new("removed-tool-first")).await;
        assert_eq!(first_done.status, TurnCompletionStatus::MaxIterationsReached);
        assert_eq!(provider.call_count(), 1);
        let batches = executor.batches();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].calls.len(), 1);
        assert_eq!(batches[0].calls[0].id, "removed-tool-call");
        assert_eq!(batches[0].calls[0].name, "lookup");
        let first_request = provider.request(0);
        assert_eq!(first_request.provider, "native");
        assert_eq!(first_request.model, "m");
        assert_eq!(first_request.tools.len(), 1);
        assert_eq!(first_request.tools[0].name, "lookup");
        let initial_history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(initial_history.len(), 3);
        assert_eq!(
            initial_history
                .iter()
                .map(|message| message.role)
                .collect::<Vec<_>>(),
            vec![Role::User, Role::Assistant, Role::Tool]
        );
        let original_reply = initial_history
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("native tool-call assistant");
        let original_continuation_value = original_reply
            .extra
            .get(PROVIDER_CONTINUATION_KEY)
            .expect("native tool continuation")
            .clone();
        let original_continuation: ProviderContinuation =
            serde_json::from_value(original_continuation_value.clone())
                .expect("native tool continuation parses");

        let reservation = reservation_slot
            .lock()
            .unwrap()
            .take()
            .expect("lookup tool reservation");
        harness
            .tools
            .set_visibility(&reservation, ToolVisibility::Hidden)
            .expect("hide lookup tool");
        assert!(harness.tools.get("lookup").is_none());
        assert!(harness.tools.list().is_empty());
        assert!(
            harness.tools.definitions(None).is_empty(),
            "the last tool definition is no longer advertised"
        );

        harness
            .submit(&meta.session_id, "removed-tool-second", "continue without tool")
            .await;
        let second_done =
            Harness::next_completion(&mut completed, &TurnId::new("removed-tool-second")).await;
        assert_eq!(second_done.status, TurnCompletionStatus::Completed);
        assert_eq!(
            second_done.final_content.as_deref(),
            Some("post-removal reply")
        );
        assert_eq!(provider.call_count(), 2);
        assert_eq!(executor.batches().len(), 1, "settled tool is never rerun");
        let second_request = provider.request(1);
        assert_eq!(second_request.provider, first_request.provider);
        assert_eq!(second_request.model, first_request.model);
        assert!(
            second_request.tools.is_empty(),
            "removed tool definition must not be re-advertised"
        );
        assert_eq!(second_request.messages[0].content, "run lookup");
        let ordinary_call = second_request
            .messages
            .iter()
            .find(|message| {
                message.role == Role::Assistant
                    && message
                        .tool_calls
                        .iter()
                        .any(|call| call.id == "removed-tool-call")
            })
            .expect("settled tool call remains ordinary history");
        assert_eq!(ordinary_call.tool_calls.len(), 1);
        assert_eq!(ordinary_call.tool_calls[0].name, "lookup");
        assert!(ordinary_call
            .extra
            .get(PROVIDER_CONTINUATION_KEY)
            .is_none());
        let ordinary_result = second_request
            .messages
            .iter()
            .find(|message| {
                message.role == Role::Tool
                    && message.tool_call_id.as_deref() == Some("removed-tool-call")
            })
            .expect("paired tool result remains ordinary history");
        assert_eq!(ordinary_result.content, "executed:lookup");
        assert_eq!(
            ordinary_result
                .extra
                .get(rcode_protocol::TOOL_RESULT_IS_ERROR_KEY),
            Some(&serde_json::json!(false))
        );
        assert!(second_request
            .messages
            .iter()
            .any(|message| {
                message.role == Role::User && message.content == "continue without tool"
            }));
        assert!(second_request.messages.iter().all(|message| {
            !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
        }));
        let current_prefix = native_prefix_digest(&second_request, 1);
        assert_eq!(original_continuation.provider, second_request.provider);
        assert_eq!(original_continuation.model, second_request.model);
        assert_eq!(original_continuation.dialect, capability.dialect);
        assert_eq!(original_continuation.scope, capability.scope);
        assert_eq!(original_continuation.provider, "native");
        assert_eq!(original_continuation.model, "m");
        assert_ne!(
            original_continuation.prefix, current_prefix,
            "removing the last tool changes the effective request-prefix fingerprint"
        );
        let hooked_requests = hook_requests.lock().unwrap().clone();
        assert_eq!(hooked_requests.len(), 2);
        assert!(hooked_requests[1].tools.is_empty());
        assert!(hooked_requests[1].messages.iter().any(|message| {
            message.role == Role::Tool
                && message.tool_call_id.as_deref() == Some("removed-tool-call")
        }));
        assert!(hooked_requests.iter().all(|request| {
            request.messages.iter().all(|message| {
                !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
            })
        }));
        let final_history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(
            &final_history[..initial_history.len()],
            initial_history.as_slice()
        );
        assert_eq!(final_history.len(), initial_history.len() + 2);
        assert_eq!(final_history[3].role, Role::User);
        assert_eq!(final_history[3].content, "continue without tool");
        assert_eq!(final_history[4].role, Role::Assistant);
        assert_eq!(final_history[4].content, "post-removal reply");
        let stored_reply = final_history
            .iter()
            .find(|message| {
                message.role == Role::Assistant
                    && message
                        .tool_calls
                        .iter()
                        .any(|call| call.id == "removed-tool-call")
            })
            .expect("original tool-call assistant remains authoritative");
        assert_eq!(
            stored_reply.extra.get(PROVIDER_CONTINUATION_KEY),
            Some(&original_continuation_value)
        );
        let stored_result = final_history
            .iter()
            .find(|message| message.role == Role::Tool)
            .expect("original paired tool result remains authoritative");
        assert_eq!(
            stored_result.tool_call_id.as_deref(),
            Some("removed-tool-call")
        );
        assert_eq!(stored_result.content, "executed:lookup");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn active_anthropic_tool_calls_require_native_state_but_settled_history_does_not() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "anthropic".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "account-a".to_string(),
        };
        let responder: Respond = Arc::new({
            let capability = capability.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let capability = capability.clone();
                Box::pin(async move {
                    if index == 0 {
                        Ok(common::tool_response(
                            "missing native state",
                            vec![common::tool_call("active-call", "lookup", &[])],
                        ))
                    } else {
                        Ok(response_with_native_continuation(
                            common::text_response("settled replay"),
                            &request,
                            &capability,
                        ))
                    }
                })
            }
        });
        let provider = NativeTestProvider::new(
            "anthropic",
            capability.dialect,
            &capability.scope,
            responder,
        );
        let store = MemoryStore::new();
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.register_service::<dyn ToolExecutor>(as_executor(Arc::clone(&executor)))
                .unwrap();
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let active = harness.create_session().await;
        harness.submit(&active.session_id, "active-anthropic", "run tool").await;
        let active_done =
            Harness::next_completion(&mut completed, &TurnId::new("active-anthropic")).await;
        assert_eq!(active_done.status, TurnCompletionStatus::Failed);
        assert_eq!(provider.call_count(), 1);
        assert!(executor.batches().is_empty());

        let settled = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", settled.session_id.0));
        let call = common::tool_call("settled-call", "lookup", &[]);
        let result = common::ok_results(std::slice::from_ref(&call))[0].clone();
        let settled_assistant = DialogMessage::assistant("legacy tool call", vec![call], 1);
        let settled_result = DialogMessage::tool_result(&result, 1);
        let lease = store
            .lease_session(&settled.session_id)
            .await
            .expect("seed settled Anthropic history");
        lease
            .append_message(&agent_id, settled_assistant.clone())
            .await
            .expect("seed settled assistant tool call");
        lease
            .append_message(&agent_id, settled_result.clone())
            .await
            .expect("seed matching tool result");
        lease.release().await.expect("release seeded history");

        harness
            .submit(&settled.session_id, "settled-anthropic", "next")
            .await;
        let settled_done =
            Harness::next_completion(&mut completed, &TurnId::new("settled-anthropic")).await;
        assert_eq!(settled_done.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 2);
        assert!(executor.batches().is_empty(), "settled tool result is not rerun");
        let request = provider.request(1);
        let ordinary_call = request
            .messages
            .iter()
            .find(|message| {
                message.role == Role::Assistant
                    && message
                        .tool_calls
                        .iter()
                        .any(|call| call.id == "settled-call")
            })
            .expect("settled Anthropic tool call remains in ordinary history");
        assert!(ordinary_call.extra.get(PROVIDER_CONTINUATION_KEY).is_none());
        assert!(request.messages.iter().any(|message| {
            message.role == Role::Tool
                && message.tool_call_id.as_deref() == Some("settled-call")
        }));
        let hook_requests = hook_requests.lock().unwrap().clone();
        assert_eq!(hook_requests.len(), 2);
        assert!(hook_requests.iter().all(|request| {
            request.messages.iter().all(|message| {
                !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
            })
        }));
        let history = store.messages(&settled.session_id, &agent_id);
        assert_eq!(&history[..2], &[settled_assistant, settled_result]);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn response_hook_tool_call_mutation_fails_before_tool_execution() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::DeepseekResponses,
            scope: "account-a".to_string(),
        };
        let responder: Respond = Arc::new({
            let capability = capability.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let capability = capability.clone();
                Box::pin(async move {
                    Ok(response_with_native_continuation(
                        common::tool_response(
                            "working",
                            vec![common::tool_call("native-call", "lookup", &[])],
                        ),
                        &request,
                        &capability,
                    ))
                })
            }
        });
        let provider = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            responder,
        );
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(Arc::clone(&executor)))
                .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(&hooks::LLM_AFTER_RESPONSE, 0, mutate_native_tool_calls)
            .unwrap();
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "mutated-native-tool", "run tool").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("mutated-native-tool"))
            .await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert_eq!(provider.call_count(), 1);
        assert!(executor.batches().is_empty());
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn native_chat_tool_max_tokens_rejects_even_when_hook_would_override_finish_reason() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::DeepseekChat,
            scope: "account-a".to_string(),
        };
        let responder: Respond = Arc::new({
            let capability = capability.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let capability = capability.clone();
                Box::pin(async move {
                    let mut response = common::tool_response(
                        "truncated tool response",
                        vec![common::tool_call("max-token-call", "lookup", &[])],
                    );
                    response.finish_reason = FinishReason::MaxTokens;
                    Ok(response_with_native_continuation(
                        response,
                        &request,
                        &capability,
                    ))
                })
            }
        });
        let provider = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            responder,
        );
        let store = MemoryStore::new();
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.register_service::<dyn ToolExecutor>(as_executor(Arc::clone(&executor)))
                .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_AFTER_RESPONSE,
                0,
                mutate_turn_anchor_test_response,
            )
            .unwrap();

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "provider-max-tokens", "run tool")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("provider-max-tokens")).await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert_eq!(provider.call_count(), 1);
        assert!(executor.batches().is_empty());
        let history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].role, Role::User);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn anthropic_pinned_continuation_rejects_tool_short_circuit() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "account-a".to_string(),
        };
        let provider = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            native_tool_then_text_responder(capability.clone(), "real-call", "done"),
        );
        let store = MemoryStore::new();
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.register_service::<dyn ToolExecutor>(as_executor(Arc::clone(&executor)))
                .unwrap();
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        let hook_responses = Arc::new(Mutex::new(Vec::<LlmResponse>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .set_local(&HOOK_SHORT_CIRCUIT_RESPONSES, Arc::clone(&hook_responses));
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                short_circuit_tool_batch_after_first_result,
            )
            .unwrap();

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "synthetic-tool-batch", "run tool")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("synthetic-tool-batch")).await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert_eq!(provider.call_count(), 1, "the hook short-circuits the second dispatch");
        let batches = executor.batches();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].calls.len(), 1);
        assert_eq!(batches[0].calls[0].id, "real-call");
        let hooked_requests = hook_requests.lock().unwrap().clone();
        assert_eq!(hooked_requests.len(), 1);
        assert!(hooked_requests[0]
            .messages
            .iter()
            .any(|message| message.role == Role::Tool));
        assert!(hooked_requests[0].messages.iter().all(|message| {
            !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
        }));
        let short_circuits = hook_responses.lock().unwrap().clone();
        assert_eq!(short_circuits.len(), 1);
        assert!(short_circuits[0]
            .message
            .tool_calls
            .iter()
            .any(|call| call.id == "hook-synthetic-call"));
        assert!(!short_circuits[0]
            .message
            .extra
            .contains_key(PROVIDER_CONTINUATION_KEY));
        let history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(history.len(), 3);
        assert!(history[1].extra.contains_key(PROVIDER_CONTINUATION_KEY));
        assert!(history
            .iter()
            .all(|message| !message.tool_calls.iter().any(|call| call.id == "hook-synthetic-call")));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn anthropic_pinned_continuation_allows_text_only_short_circuit() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "account-a".to_string(),
        };
        let provider = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            native_tool_then_text_responder(capability.clone(), "real-call", "done"),
        );
        let store = MemoryStore::new();
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.register_service::<dyn ToolExecutor>(as_executor(Arc::clone(&executor)))
                .unwrap();
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        let hook_responses = Arc::new(Mutex::new(Vec::<LlmResponse>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .set_local(&HOOK_SHORT_CIRCUIT_RESPONSES, Arc::clone(&hook_responses));
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                short_circuit_text_after_first_result,
            )
            .unwrap();

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "text-only-short-circuit", "run tool")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("text-only-short-circuit")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("hook short-circuit answer"));
        assert_eq!(provider.call_count(), 1);
        let batches = executor.batches();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].calls.len(), 1);
        assert_eq!(batches[0].calls[0].id, "real-call");
        let hooked_requests = hook_requests.lock().unwrap().clone();
        assert_eq!(hooked_requests.len(), 1);
        assert!(hooked_requests[0]
            .messages
            .iter()
            .any(|message| message.role == Role::Tool));
        assert!(hooked_requests[0].messages.iter().all(|message| {
            !message.extra.contains_key(PROVIDER_CONTINUATION_KEY)
        }));
        let short_circuits = hook_responses.lock().unwrap().clone();
        assert_eq!(short_circuits.len(), 1);
        assert_eq!(short_circuits[0].message.content, "hook short-circuit answer");
        assert!(short_circuits[0].message.tool_calls.is_empty());
        assert!(!short_circuits[0]
            .message
            .extra
            .contains_key(PROVIDER_CONTINUATION_KEY));
        let history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(history.len(), 4);
        assert_eq!(history[1].role, Role::Assistant);
        assert_eq!(history[2].role, Role::Tool);
        assert_eq!(history[3].role, Role::Assistant);
        assert_eq!(history[3].content, "hook short-circuit answer");
        assert!(history[1].extra.contains_key(PROVIDER_CONTINUATION_KEY));
        assert!(!history[3].extra.contains_key(PROVIDER_CONTINUATION_KEY));
        assert_eq!(
            history
                .iter()
                .filter(|message| message.extra.contains_key(PROVIDER_CONTINUATION_KEY))
                .count(),
            1
        );
        assert!(history.iter().all(|message| {
            !message.tool_calls.iter().any(|call| call.id == "hook-synthetic-call")
        }));
        harness.stop().await;
    })
    .await;
}


#[tokio::test]
async fn response_hook_tool_result_markers_cannot_be_persisted_on_assistant() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "account-a".to_string(),
        };
        let provider = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            native_tool_then_text_responder(capability.clone(), "reserved-marker-call", "done"),
        );
        let store = MemoryStore::new();
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.register_service::<dyn ToolExecutor>(as_executor(Arc::clone(&executor)))
                .unwrap();
        })
        .await;
        let hook_responses = Arc::new(Mutex::new(Vec::<LlmResponse>::new()));
        harness
            .root
            .set_local(&HOOK_RESPONSES, Arc::clone(&hook_responses));
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_AFTER_RESPONSE,
                0,
                add_reserved_tool_result_markers_to_assistant,
            )
            .unwrap();

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "reserved-assistant-markers", "run tool")
            .await;
        let done = Harness::next_completion(
            &mut completed,
            &TurnId::new("reserved-assistant-markers"),
        )
        .await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert_eq!(provider.call_count(), 1);
        assert!(executor.batches().is_empty());
        let hooked_responses = hook_responses.lock().unwrap().clone();
        assert_eq!(hooked_responses.len(), 1);
        assert_eq!(
            hooked_responses[0]
                .message
                .extra
                .get(rcode_protocol::TOOL_RESULT_IS_ERROR_KEY),
            Some(&serde_json::json!(true))
        );
        assert_eq!(
            hooked_responses[0]
                .message
                .extra
                .get(rcode_protocol::TOOL_RESULT_OUTCOME_KEY),
            Some(&serde_json::json!(rcode_protocol::TOOL_RESULT_OUTCOME_UNKNOWN))
        );
        let history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].role, Role::User);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn anthropic_preflight_rejects_hook_activated_settled_tool_pair() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "anthropic".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "account-a".to_string(),
        };
        let provider = NativeTestProvider::new(
            "anthropic",
            capability.dialect,
            &capability.scope,
            native_text_responder(capability.clone(), "must not dispatch"),
        );
        let store = MemoryStore::new();
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.register_service::<dyn ToolExecutor>(as_executor(Arc::clone(&executor)))
                .unwrap();
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                remove_latest_user_from_request,
            )
            .unwrap();

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let seeded_call = common::tool_call("settled-native-call", "lookup", &[]);
        let seeded_results = common::ok_results(std::slice::from_ref(&seeded_call));
        let seeded_history = vec![
            DialogMessage::user("start", 1),
            DialogMessage::assistant("settled call", vec![seeded_call], 2),
            DialogMessage::tool_result(&seeded_results[0], 3),
        ];
        let lease = store
            .lease_session(&meta.session_id)
            .await
            .expect("seed paired history");
        for message in &seeded_history {
            lease
                .append_message(&agent_id, message.clone())
                .await
                .expect("append seed history");
        }
        lease.release().await.expect("release seed lease");

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "post-hook-active", "next").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("post-hook-active")).await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert_eq!(provider.call_count(), 0);
        assert!(executor.batches().is_empty());
        let projected = hook_requests.lock().unwrap().clone();
        assert_eq!(projected.len(), 1);
        assert!(!projected[0]
            .messages
            .iter()
            .any(|message| message.role == Role::User && message.content == "next"));
        assert!(projected[0]
            .messages
            .iter()
            .any(|message| message.tool_calls.iter().any(|call| call.id == "settled-native-call")));
        assert!(projected[0].messages.iter().any(|message| {
            message.role == Role::Tool
                && message.tool_call_id.as_deref() == Some("settled-native-call")
        }));
        let history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(&history[..seeded_history.len()], seeded_history.as_slice());
        assert_eq!(history.len(), seeded_history.len() + 1);
        assert_eq!(history.last().unwrap().role, Role::User);
        assert_eq!(history.last().unwrap().content, "next");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn malformed_response_continuation_diagnostic_redacts_secret_tag() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "account-a".to_string(),
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, _index: usize| {
                Box::pin(async move {
                    let mut response = common::tool_response(
                        "malformed continuation",
                        vec![common::tool_call("malformed-call", "lookup", &[])],
                    );
                    response.message.extra.insert(
                        PROVIDER_CONTINUATION_KEY.to_string(),
                        serde_json::json!({
                            "version": "assistant_response_secret_sentinel"
                        }),
                    );
                    Ok(response)
                })
            },
        );
        let provider = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            responder,
        );
        let store = MemoryStore::new();
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.register_service::<dyn ToolExecutor>(as_executor(Arc::clone(&executor)))
                .unwrap();
        })
        .await;

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "malformed-response-continuation", "run tool")
            .await;
        let done = Harness::next_completion(
            &mut completed,
            &TurnId::new("malformed-response-continuation"),
        )
        .await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        let error = done.error.as_deref().unwrap_or_default();
        assert!(error.contains("malformed native continuation"));
        assert!(!error.contains("assistant_response_secret_sentinel"));
        assert_eq!(provider.call_count(), 1);
        assert!(executor.batches().is_empty());
        let history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].role, Role::User);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn incomplete_persisted_tool_pair_fails_before_provider_or_executor() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
            },
        ));
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
            root.register_service::<dyn rcode_protocol::ToolExecutor>(
                as_executor(executor_for_setup),
            )
            .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let lease = store
            .lease_session(&meta.session_id)
            .await
            .expect("seed history lease");
        let call = common::tool_call("missing-result", "lookup", &[]);
        lease
            .append_message(
                &agent_id,
                DialogMessage::assistant("pending", vec![call.clone()], 1),
            )
            .await
            .expect("seed incomplete assistant batch");
        lease.release().await.expect("release seed history lease");

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "incomplete-pair", "next").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("incomplete-pair")).await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert_eq!(provider.call_count(), 0);
        assert!(executor.batches().is_empty());
        let history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].tool_calls, vec![call]);
        assert_eq!(history[1].role, Role::User);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn incomplete_executor_results_fail_without_partial_append_or_tool_rerun() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             _request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async move {
                    Ok(common::tool_response(
                        "working",
                        vec![common::tool_call("result-missing", "lookup", &[])],
                    ))
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             _calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async { Ok(Vec::new()) })
            },
        ));
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
            root.register_service::<dyn rcode_protocol::ToolExecutor>(
                as_executor(executor_for_setup),
            )
            .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "partial-results", "run tool").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("partial-results")).await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert_eq!(provider.call_count(), 1);
        let records = store.turn_metrics(&meta.session_id);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].totals.completed_responses, 1);
        assert_eq!(records[0].totals.tool_successes, 0);
        assert_eq!(records[0].totals.tool_failures, 0);
        assert_eq!(executor.batches().len(), 1);
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let history = store.messages(&meta.session_id, &agent_id);
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].role, Role::User);
        assert_eq!(history[1].role, Role::Assistant);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn malformed_or_wrong_role_native_history_fails_before_provider_dispatch() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "account-a".to_string(),
        };
        let provider = NativeTestProvider::new(
            "native",
            capability.dialect,
            &capability.scope,
            native_text_responder(capability.clone(), "must not run"),
        );
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_native_provider(Arc::clone(&provider)));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;

        let unsupported = ProviderContinuation {
            version: 2,
            provider: "native".to_string(),
            model: "m".to_string(),
            dialect: capability.dialect,
            scope: capability.scope.clone(),
            payload: serde_json::json!({ "opaque": true }),
            prefix: "0".repeat(64),
        };
        let mut wrong_version = DialogMessage::assistant("version", Vec::new(), 1);
        wrong_version.extra.insert(
            PROVIDER_CONTINUATION_KEY.to_string(),
            serde_json::to_value(unsupported).expect("version fixture serializes"),
        );
        let mut malformed = DialogMessage::assistant("malformed", Vec::new(), 1);
        malformed.extra.insert(
            PROVIDER_CONTINUATION_KEY.to_string(),
            serde_json::json!({ "version": "provider_continuation_secret_sentinel" }),
        );
        let mut wrong_role = DialogMessage::user("wrong role", 1);
        wrong_role.extra.insert(
            PROVIDER_CONTINUATION_KEY.to_string(),
            serde_json::json!({ "forged": true }),
        );

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        for (turn, seeded) in [
            ("wrong-version", wrong_version),
            ("malformed-envelope", malformed),
            ("wrong-role", wrong_role),
        ] {
            let meta = harness.create_session().await;
            let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
            let lease = store
                .lease_session(&meta.session_id)
                .await
                .expect("seed invalid continuation lease");
            lease
                .append_message(&agent_id, seeded)
                .await
                .expect("seed invalid continuation history");
            lease.release().await.expect("release seed lease");

            harness.submit(&meta.session_id, turn, "next").await;
            let done = Harness::next_completion(&mut completed, &TurnId::new(turn)).await;
            assert_eq!(done.status, TurnCompletionStatus::Failed);
            if turn == "malformed-envelope" {
                let error = done.error.as_deref().unwrap_or_default();
                assert!(error.contains("malformed native continuation"));
                assert!(!error.contains("provider_continuation_secret_sentinel"));
            }
        }
        assert_eq!(provider.call_count(), 0);
        harness.stop().await;
    })
    .await;
}


#[tokio::test]
async fn malformed_hook_tool_history_skips_candidate_and_rebuilds_fallback_request() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "primary".to_string(),
            default_model: "primary-model".to_string(),
            fallback_models: vec!["fallback/fallback-model:default".to_string()],
            max_retries: 0,
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let primary = FakeProvider::new("primary", text_responder("primary:"));
        let fallback = FakeProvider::new("fallback", text_responder("fallback:"));
        let store = MemoryStore::new();
        let primary_for_setup = Arc::clone(&primary);
        let fallback_for_setup = Arc::clone(&fallback);
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(primary_for_setup));
            providers.declare_provider(as_provider(fallback_for_setup));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                remove_primary_tool_result,
            )
            .unwrap();

        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let lease = store
            .lease_session(&meta.session_id)
            .await
            .expect("seed valid tool history");
        let call = common::tool_call("persisted-call", "lookup", &[]);
        let results = common::ok_results(std::slice::from_ref(&call));
        lease
            .append_message(
                &agent_id,
                DialogMessage::assistant("legacy tool call", vec![call.clone()], 1),
            )
            .await
            .expect("seed assistant tool call");
        lease
            .append_message(&agent_id, DialogMessage::tool_result(&results[0], 1))
            .await
            .expect("seed matching tool result");
        lease.release().await.expect("release seeded history");

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut response_events = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        harness
            .submit(&meta.session_id, "candidate-local-history", "next")
            .await;
        let done = Harness::next_completion(
            &mut completed,
            &TurnId::new("candidate-local-history"),
        )
        .await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        let response = response_events
            .recv()
            .await
            .expect("fallback provider response event");
        assert_eq!(response.payload.llm_call_id, Some(0));
        assert_eq!(primary.call_count(), 0);
        assert_eq!(fallback.call_count(), 1);
        let fallback_request = fallback.request(0);
        assert_eq!(fallback_request.messages[0].tool_calls, vec![call]);
        assert_eq!(fallback_request.messages[1].role, Role::Tool);
        assert_eq!(
            fallback_request.messages[1].tool_call_id.as_deref(),
            Some("persisted-call")
        );
        harness.stop().await;
    })
    .await;
}
#[tokio::test]
async fn root_and_child_metrics_are_exclusive_and_summarized() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                Box::pin(async move {
                    let mut response = match index {
                        0 => common::tool_response(
                            "delegating",
                            vec![
                                common::tool_call("spawn-child", "spawn-child", &[]),
                                common::tool_call("reported-failure", "fake", &[]),
                            ],
                        ),
                        1 => common::text_response("child-result"),
                        _ => common::text_response("root-result"),
                    };
                    response.usage.measured = match index {
                        0 => TokenMeasurements {
                            input_tokens: Some(2),
                            output_tokens: Some(1),
                            cache_read_input_tokens: Some(3),
                            cache_write_input_tokens: None,
                        },
                        1 => TokenMeasurements {
                            input_tokens: Some(5),
                            output_tokens: Some(4),
                            cache_read_input_tokens: None,
                            cache_write_input_tokens: Some(2),
                        },
                        _ => TokenMeasurements {
                            input_tokens: None,
                            output_tokens: Some(6),
                            cache_read_input_tokens: Some(0),
                            cache_write_input_tokens: None,
                        },
                    };
                    Ok(response)
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new(
            |scope: Scope, _batch_id: String, calls: Vec<ToolCallRequest>| -> BoxFuture<
                'static,
                CoreResult<Vec<ToolCallResult>>,
            > {
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let result = spawner
                        .run_subagent(
                            &scope,
                            None,
                            common::subagent_spec("Metrics Child", "child-task", ContextMode::Isolated),
                        )
                        .await?;
                    assert_eq!(result.status, TurnCompletionStatus::Completed);
                    assert_eq!(result.output, "child-result");
                    let mut results = common::ok_results(&calls);
                    results[1].is_error = true;
                    Ok(results)
                })
            },
        ));
        let store = MemoryStore::new();
        let provider_for_setup = Arc::clone(&provider);
        let executor_for_setup = Arc::clone(&executor);
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.register_service::<dyn ToolExecutor>(as_executor(executor_for_setup))
                .expect("register executor");
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .expect("register store");
        })
        .await;

        let session = harness.create_session().await;
        let caller_turn_id = TurnId::new("reused-caller-id");
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(
                &session.session_id,
                &caller_turn_id.0,
                "root-task",
            )
            .await;
        let outcome = Harness::next_completion(&mut completed, &caller_turn_id).await;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(outcome.final_content.as_deref(), Some("root-result"));

        let records = store.turn_metrics(&session.session_id);
        assert_eq!(records.len(), 2);
        let root = records
            .iter()
            .find(|record| record.parent_record_id.is_none())
            .expect("root metrics record");
        let child = records
            .iter()
            .find(|record| record.parent_record_id.is_some())
            .expect("child metrics record");
        assert_ne!(root.record_id, child.record_id);
        assert_eq!(root.turn_id, caller_turn_id);
        assert_eq!(
            child.parent_record_id.as_deref(),
            Some(root.record_id.as_str())
        );
        assert_eq!(root.totals.completed_responses, 2);
        assert_eq!(root.totals.input_tokens.known_sum, 2);
        assert_eq!(root.totals.input_tokens.reported_responses, 1);
        assert_eq!(child.totals.completed_responses, 1);
        assert_eq!(child.totals.tool_successes, 0);
        assert_eq!(root.totals.tool_successes, 1);
        assert_eq!(root.totals.tool_failures, 1);

        harness
            .controller.close_session(common::operation_context(), &session.session_id, "settle metrics test".to_string())
            .await
            .expect("settle session");
        assert!(
            harness
                .controller
                .list_active_sessions()
                .await
                .expect("active sessions")
                .is_empty()
        );
        let summary = harness
            .controller
            .load_turn_metrics_summary(&session.session_id)
            .await
            .expect("standalone metrics summary")
            .expect("recorded summary");
        let subagent_totals = summary
            .subagent_totals
            .as_ref()
            .expect("recorded subagent totals");
        assert_eq!(subagent_totals.completed_responses, 1);
        assert_eq!(subagent_totals.input_tokens.known_sum, 5);
        assert_eq!(subagent_totals.input_tokens.reported_responses, 1);
        assert_eq!(subagent_totals.output_tokens.known_sum, 4);
        assert_eq!(subagent_totals.tool_successes, 0);
        assert_eq!(summary.root_turns, 1);
        assert_eq!(summary.subagent_turns, 1);
        assert_eq!(summary.totals.completed_responses, 3);
        assert_eq!(summary.totals.tool_successes, 1);
        assert_eq!(summary.totals.tool_failures, 1);
        assert_eq!(summary.totals.input_tokens.known_sum, 7);
        assert_eq!(summary.totals.input_tokens.reported_responses, 2);
        assert_eq!(summary.totals.output_tokens.known_sum, 11);
        assert_eq!(summary.totals.output_tokens.reported_responses, 3);
        assert_eq!(summary.totals.cache_read_input_tokens.known_sum, 3);
        assert_eq!(summary.totals.cache_read_input_tokens.reported_responses, 2);
        assert_eq!(summary.totals.cache_write_input_tokens.known_sum, 2);
        assert_eq!(summary.totals.cache_write_input_tokens.reported_responses, 1);
        assert_eq!(
            summary
                .last_root_turn
                .as_ref()
                .map(|record| record.record_id.as_str()),
            Some(root.record_id.as_str())
        );
        assert_eq!(store.active_lease_count(), 0);
        assert!(
            harness
                .controller
                .list_active_sessions()
                .await
                .expect("active sessions after summary")
                .is_empty(),
            "reading metrics must not attach the stored session"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn duplicate_caller_turn_ids_get_distinct_metric_records() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let store = MemoryStore::new();
        let provider_for_setup = Arc::clone(&provider);
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .expect("register store");
        })
        .await;
        let session = harness.create_session().await;
        let caller_turn_id = TurnId::new("reused-id");
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        for input in ["first", "second"] {
            harness
                .submit(&session.session_id, &caller_turn_id.0, input)
                .await;
            let outcome = Harness::next_completion(&mut completed, &caller_turn_id).await;
            assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        }
        let records = store.turn_metrics(&session.session_id);
        assert_eq!(records.len(), 2);
        assert!(records.iter().all(|record| record.turn_id == caller_turn_id));
        assert_ne!(records[0].record_id, records[1].record_id);
        let summary = harness
            .controller
            .load_turn_metrics_summary(&session.session_id)
            .await
            .expect("load summary")
            .expect("summary exists");
        assert_eq!(summary.root_turns, 2);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn metric_write_failure_and_unsupported_store_preserve_turn_outcomes() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let failed_store = MemoryStore::new();
        failed_store.fail_metric_records("metrics journal unavailable");
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let provider_for_setup = Arc::clone(&provider);
        let failed_store_for_setup = Arc::clone(&failed_store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.register_service::<dyn SessionStore>(as_store(failed_store_for_setup))
                .expect("register store");
            root.hooks()
                .register(&hooks::SESSION_AFTER_TURN, 0, forge_turn_metrics)
                .expect("register metrics forgery hook");
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "journal-failure", "input").await;
        let outcome =
            Harness::next_completion(&mut completed, &TurnId::new("journal-failure")).await;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(failed_store.turn_metrics(&session.session_id).len(), 0);
        let live_metrics = outcome
            .turn_metrics
            .as_ref()
            .expect("pre-hook metrics survive failed journal writes");
        assert_ne!(live_metrics.record.record_id, "hook-forged-record");
        assert_eq!(live_metrics.record.totals.completed_responses, 1);
        assert_eq!(live_metrics.total_tokens, None);
        let messages = failed_store.session_messages(&session.session_id);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].1.len(), 2);
        let summary = harness
            .controller
            .load_turn_metrics_summary(&session.session_id)
            .await
            .expect("read after failed append")
            .expect("supported store reports an empty summary");
        assert_eq!(summary.root_turns, 0);
        assert_eq!(summary.subagent_turns, 0);
        assert_eq!(summary.totals.completed_responses, 0);
        assert_eq!(
            summary.subagent_totals,
            Some(TurnMetricsTotals::default())
        );
        failed_store.fail_metric_summaries("metrics summary unavailable");
        assert!(
            harness
                .controller
                .load_turn_metrics_summary(&session.session_id)
                .await
                .is_err(),
            "summary read errors must be propagated"
        );
        failed_store
            .delete_session(&session.session_id)
            .await
            .expect("remove session before execution");
        harness
            .submit(&session.session_id, "lease-failure", "input")
            .await;
        let pre_execution =
            Harness::next_completion(&mut completed, &TurnId::new("lease-failure")).await;
        assert_eq!(pre_execution.status, TurnCompletionStatus::Failed);
        assert!(pre_execution.turn_metrics.is_none());
        harness.stop().await;

        let unsupported_store = MemoryStore::new();
        unsupported_store.set_metrics_unsupported(true);
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let provider_for_setup = Arc::clone(&provider);
        let store_for_setup = Arc::clone(&unsupported_store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .expect("register store");
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "unsupported-journal", "input")
            .await;
        let outcome =
            Harness::next_completion(&mut completed, &TurnId::new("unsupported-journal")).await;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(
            unsupported_store.session_messages(&session.session_id)[0]
                .1
                .len(),
            2
        );
        assert!(unsupported_store
            .turn_metrics(&session.session_id)
            .is_empty());
        harness
            .controller.close_session(common::operation_context(), &session.session_id, "settle unsupported metrics test".to_string())
            .await
            .expect("settle session");
        assert!(harness
            .controller
            .list_active_sessions()
            .await
            .expect("active sessions")
            .is_empty());
        let lease_calls = unsupported_store.lease_session_calls();
        assert_eq!(
            harness
                .controller
                .load_turn_metrics_summary(&session.session_id)
                .await
                .expect("unsupported summary read"),
            None
        );
        assert_eq!(unsupported_store.lease_session_calls(), lease_calls + 1);
        assert_eq!(unsupported_store.active_lease_count(), 0);
        let page_calls = unsupported_store.lease_session_calls();
        assert_eq!(
            harness
                .controller
                .load_turn_metrics_page(&session.session_id, None, 32)
                .await
                .expect("unsupported metrics page"),
            None
        );
        assert_eq!(unsupported_store.lease_session_calls(), page_calls + 1);
        assert_eq!(unsupported_store.active_lease_count(), 0);
        let wrong_session =
            SessionId::new(format!("{}-different", session.session_id.0));
        assert!(
            harness
                .controller
                .load_turn_metrics_page(&wrong_session, None, 32)
                .await
                .is_err(),
            "metrics pages must use the exact supplied session identity"
        );
        assert_eq!(unsupported_store.active_lease_count(), 0);

        assert!(harness
            .controller
            .list_active_sessions()
            .await
            .expect("active sessions after read")
            .is_empty());
        harness.stop().await;
    })
    .await;
}
fn prompt_cache_candidate(identity: &str) -> PromptCacheCandidate {
    let digest = Sha256::digest(identity.as_bytes());
    let mut digest_hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        write!(digest_hex, "{byte:02x}").expect("write test cache binding");
    }
    PromptCacheCandidate {
        version: 1,
        binding: PromptCacheBinding {
            version: 1,
            digest: digest_hex,
        },
        strategy: PromptCacheStrategy::Implicit,
    }
}

fn prompt_cache_response(content: &str, measured: TokenMeasurements) -> LlmResponse {
    let mut response = common::text_response(content);
    response.usage.measured = measured;
    response
}

fn prompt_cache_agent(store: &MemoryStore, session: &SessionId) -> AgentId {
    store
        .session_messages(session)
        .into_iter()
        .next()
        .expect("root agent history")
        .0
}

fn overwrite_response_usage<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmResponseHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.response.usage.measured = TokenMeasurements {
            input_tokens: Some(999),
            output_tokens: Some(999),
            cache_read_input_tokens: Some(999),
            cache_write_input_tokens: Some(999),
        };
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn prompt_cache_complete_candidate_reuses_after_session_restore() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "cache".to_string(),
            default_model: "model".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let candidate = prompt_cache_candidate("complete-candidate");
        let measured = TokenMeasurements {
            input_tokens: Some(31),
            output_tokens: Some(7),
            cache_read_input_tokens: Some(12),
            cache_write_input_tokens: Some(4),
        };
        let response = prompt_cache_response("first reply", measured);
        let first_responder: PromptCacheRespond = Arc::new({
            let candidate = candidate.clone();
            move |_scope, _invocation, _index| {
                let candidate = candidate.clone();
                let response = response.clone();
                Box::pin(async move {
                    Ok(PromptCacheOutcome::Complete {
                        response,
                        candidate: Some(candidate),
                    })
                })
            }
        });
        let first_provider = PromptCacheProvider::new("cache", first_responder);
        let first_provider_setup = Arc::clone(&first_provider);
        let store_setup = Arc::clone(&store);
        let first_harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_cache_provider(first_provider_setup));
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .expect("register session store");
        })
        .await;
        first_harness
            .root
            .hooks()
            .register(&hooks::LLM_AFTER_RESPONSE, 0, overwrite_response_usage)
            .expect("register usage mutation hook");
        let session = first_harness.create_session().await;
        let mut first_completed = first_harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        first_harness
            .submit(&session.session_id, "cache-first", "first")
            .await;
        let first = Harness::next_completion(&mut first_completed, &TurnId::new("cache-first")).await;
        assert_eq!(first.status, TurnCompletionStatus::Completed);
        assert_eq!(first.final_content.as_deref(), Some("first reply"));
        let agent = prompt_cache_agent(&store, &session.session_id);
        let stored = store.prompt_cache(&session.session_id, &agent);
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].binding, candidate.binding);
        assert_eq!(stored[0].usage, Some(measured));
        assert!(first_provider.invocations()[0].records.is_empty());
        first_harness.stop().await;

        let second_responder: PromptCacheRespond = Arc::new({
            let candidate = candidate.clone();
            move |_scope, _invocation, _index| {
                let candidate = candidate.clone();
                Box::pin(async move {
                    Ok(PromptCacheOutcome::Complete {
                        response: prompt_cache_response(
                            "restored reply",
                            TokenMeasurements {
                                cache_write_input_tokens: Some(1),
                                ..TokenMeasurements::default()
                            },
                        ),
                        candidate: Some(candidate),
                    })
                })
            }
        });
        let second_provider = PromptCacheProvider::new("cache", second_responder);
        let second_provider_setup = Arc::clone(&second_provider);
        let store_setup = Arc::clone(&store);
        let second_harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_cache_provider(second_provider_setup));
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .expect("register session store");
        })
        .await;
        second_harness
            .root
            .hooks()
            .register(&hooks::LLM_AFTER_RESPONSE, 0, overwrite_response_usage)
            .expect("register usage mutation hook");
        second_harness
            .controller.attach_session(common::operation_context(), &session.session_id).await.expect("restore session").outcome;
        let mut second_completed = second_harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        second_harness
            .submit(&session.session_id, "cache-restored", "second")
            .await;
        let second =
            Harness::next_completion(&mut second_completed, &TurnId::new("cache-restored")).await;
        assert_eq!(second.status, TurnCompletionStatus::Completed);
        assert_eq!(second.final_content.as_deref(), Some("restored reply"));
        let invocations = second_provider.invocations();
        assert_eq!(invocations.len(), 1);
        assert_eq!(invocations[0].records, stored);
        assert!(!invocations[0].streaming);
        assert_eq!(
            store
                .lease_ops()
                .iter()
                .filter(|op| op.agent_id == agent && op.operation == "load-prompt-cache")
                .count(),
            2
        );
        assert_eq!(
            store
                .lease_ops()
                .iter()
                .filter(|op| op.agent_id == agent && op.operation == "store-prompt-cache")
                .count(),
            2
        );

        let cache_ops: Vec<_> = store
            .lease_ops()
            .into_iter()
            .filter(|op| {
                op.agent_id == agent
                    && (op.operation == "load-prompt-cache"
                        || op.operation == "store-prompt-cache")
            })
            .collect();
        let load_leases: Vec<usize> = cache_ops
            .iter()
            .filter(|op| op.operation == "load-prompt-cache")
            .map(|op| op.lease_id)
            .collect();
        let store_leases: Vec<usize> = cache_ops
            .iter()
            .filter(|op| op.operation == "store-prompt-cache")
            .map(|op| op.lease_id)
            .collect();
        assert_eq!(load_leases, store_leases);
        second_harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn prompt_cache_stream_completion_accepts_candidate() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "cache-stream".to_string(),
            default_model: "model".to_string(),
            stream_responses: true,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let candidate = prompt_cache_candidate("stream-candidate");
        let measured = TokenMeasurements {
            input_tokens: Some(23),
            output_tokens: Some(5),
            cache_read_input_tokens: Some(9),
            cache_write_input_tokens: None,
        };
        let response = prompt_cache_response("stream reply", measured);
        let responder: PromptCacheRespond = Arc::new({
            let candidate = candidate.clone();
            move |_scope, _invocation, _index| {
                let candidate = candidate.clone();
                let response = response.clone();
                Box::pin(async move {
                    Ok(PromptCacheOutcome::Stream {
                        events: vec![
                            Ok(LlmStreamEvent::TextDelta("stream reply".to_string())),
                            Ok(LlmStreamEvent::Completed(response)),
                        ],
                        candidate: Some(candidate.into()),
                    })
                })
            }
        });
        let provider = PromptCacheProvider::new("cache-stream", responder);
        let provider_setup = Arc::clone(&provider);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_cache_provider(provider_setup));
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .expect("register session store");
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "cache-stream", "stream")
            .await;
        let outcome = Harness::next_completion(&mut completed, &TurnId::new("cache-stream")).await;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(outcome.final_content.as_deref(), Some("stream reply"));
        let invocation = provider.invocations().remove(0);
        assert!(invocation.streaming);
        assert!(invocation.records.is_empty());
        let agent = prompt_cache_agent(&store, &session.session_id);
        let stored = store.prompt_cache(&session.session_id, &agent);
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].binding, candidate.binding);
        assert_eq!(stored[0].usage, Some(measured));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn prompt_cache_records_candidates_between_tool_iterations_in_one_terminal_batch() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "cache-tools".to_string(),
            default_model: "model".to_string(),
            stream_responses: false,
            max_tool_iterations: 3,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let first_candidate = prompt_cache_candidate("tool-iteration-first");
        let second_candidate = prompt_cache_candidate("tool-iteration-second");
        let responder: PromptCacheRespond = Arc::new({
            let first_candidate = first_candidate.clone();
            let second_candidate = second_candidate.clone();
            move |_scope, _invocation, index| {
                let outcome = if index == 0 {
                    let mut response = common::tool_response(
                        "working",
                        vec![common::tool_call("lookup-1", "lookup", &[])],
                    );
                    response.usage.measured.cache_write_input_tokens = Some(1);
                    PromptCacheOutcome::Complete {
                        response,
                        candidate: Some(first_candidate.clone()),
                    }
                } else {
                    PromptCacheOutcome::Complete {
                        response: prompt_cache_response(
                            "tool loop complete",
                            TokenMeasurements {
                                cache_write_input_tokens: Some(1),
                                ..TokenMeasurements::default()
                            },
                        ),
                        candidate: Some(second_candidate.clone()),
                    }
                };
                Box::pin(async move { Ok(outcome) })
            }
        });
        let provider = PromptCacheProvider::new("cache-tools", responder);
        let provider_setup = Arc::clone(&provider);
        let store_setup = Arc::clone(&store);
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move { Ok(common::ok_results(&calls)) })
            },
        ));
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_cache_provider(provider_setup));
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .expect("register session store");
            root.register_service::<dyn ToolExecutor>(as_executor(executor_setup))
                .expect("register tool executor");
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "cache-tools", "run tool")
            .await;
        let outcome = Harness::next_completion(&mut completed, &TurnId::new("cache-tools")).await;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(outcome.final_content.as_deref(), Some("tool loop complete"));
        assert_eq!(provider.call_count(), 2);
        let invocations = provider.invocations();
        assert!(invocations[0].records.is_empty());
        assert_eq!(invocations[1].records.len(), 1);
        assert_eq!(
            invocations[1].records[0].binding,
            first_candidate.binding
        );
        assert_eq!(invocations[0].seed, invocations[1].seed);
        let agent = prompt_cache_agent(&store, &session.session_id);
        let stored = store.prompt_cache(&session.session_id, &agent);
        assert_eq!(stored.len(), 2);
        assert!(stored
            .iter()
            .any(|record| record.binding == first_candidate.binding));
        assert!(stored
            .iter()
            .any(|record| record.binding == second_candidate.binding));
        assert_eq!(
            store
                .lease_ops()
                .iter()
                .filter(|op| op.agent_id == agent && op.operation == "store-prompt-cache")
                .count(),
            1
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn prompt_cache_uses_post_hook_provider_for_candidate_acceptance() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "origin".to_string(),
            default_model: "model".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let origin_candidate = prompt_cache_candidate("origin-candidate");
        let origin_responder: PromptCacheRespond = Arc::new({
            let origin_candidate = origin_candidate.clone();
            move |_scope, _invocation, _index| {
                let candidate = origin_candidate.clone();
                Box::pin(async move {
                    Ok(PromptCacheOutcome::Complete {
                        response: prompt_cache_response(
                            "wrong provider",
                            TokenMeasurements {
                                cache_write_input_tokens: Some(1),
                                ..TokenMeasurements::default()
                            },
                        ),
                        candidate: Some(candidate),
                    })
                })
            }
        });
        let redirected_candidate = prompt_cache_candidate("redirected-candidate");
        let redirected_responder: PromptCacheRespond = Arc::new({
            let redirected_candidate = redirected_candidate.clone();
            move |_scope, _invocation, _index| {
                let candidate = redirected_candidate.clone();
                Box::pin(async move {
                    Ok(PromptCacheOutcome::Complete {
                        response: prompt_cache_response(
                            "redirected provider",
                            TokenMeasurements {
                                cache_write_input_tokens: Some(1),
                                ..TokenMeasurements::default()
                            },
                        ),
                        candidate: Some(candidate),
                    })
                })
            }
        });
        let origin = PromptCacheProvider::new("origin", origin_responder);
        let redirected = PromptCacheProvider::new("redirected", redirected_responder);
        let origin_setup = Arc::clone(&origin);
        let redirected_setup = Arc::clone(&redirected);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_cache_provider(origin_setup));
            providers.declare_provider(as_cache_provider(redirected_setup));
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .expect("register session store");
        })
        .await;
        harness.root.set_local(
            &HOOK_RETARGET,
            Arc::new(Mutex::new(Some("redirected".to_string()))),
        );
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, retarget_request)
            .expect("register provider reroute hook");
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "cache-reroute", "route")
            .await;
        let outcome = Harness::next_completion(&mut completed, &TurnId::new("cache-reroute")).await;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(outcome.final_content.as_deref(), Some("redirected provider"));
        assert_eq!(origin.call_count(), 0);
        let redirected_invocations = redirected.invocations();
        assert_eq!(redirected_invocations.len(), 1);
        assert_eq!(redirected_invocations[0].request.provider, "redirected");
        let agent = prompt_cache_agent(&store, &session.session_id);
        let stored = store.prompt_cache(&session.session_id, &agent);
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].binding, redirected_candidate.binding);
        assert_ne!(stored[0].binding, origin_candidate.binding);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn prompt_cache_ignores_llm_hook_synthetic_responses() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "cache-synthetic".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let candidate = prompt_cache_candidate("synthetic-candidate");
        let responder: PromptCacheRespond = Arc::new({
            let candidate = candidate.clone();
            move |_scope, _invocation, _index| {
                let candidate = candidate.clone();
                Box::pin(async move {
                    Ok(PromptCacheOutcome::Complete {
                        response: common::text_response("real provider response"),
                        candidate: Some(candidate),
                    })
                })
            }
        });
        let provider = PromptCacheProvider::new("cache-synthetic", responder);
        let provider_setup = Arc::clone(&provider);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_cache_provider(provider_setup));
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .expect("register session store");
        })
        .await;
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, short_circuit_llm)
            .expect("register synthetic response hook");
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "cache-synthetic", "synthetic")
            .await;
        let outcome =
            Harness::next_completion(&mut completed, &TurnId::new("cache-synthetic")).await;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(outcome.final_content.as_deref(), Some("cached-llm"));
        assert_eq!(provider.call_count(), 0);
        let agent = prompt_cache_agent(&store, &session.session_id);
        assert!(store.prompt_cache(&session.session_id, &agent).is_empty());
        assert_eq!(
            store
                .lease_ops()
                .iter()
                .filter(|op| op.agent_id == agent && op.operation == "store-prompt-cache")
                .count(),
            0
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn prompt_cache_rejects_partial_stream_and_invalid_candidates() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "cache-invalid".to_string(),
            stream_responses: true,
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let partial_candidate = prompt_cache_candidate("partial-candidate");
        let mut malformed_candidate = prompt_cache_candidate("malformed-candidate");
        malformed_candidate.version = 2;
        let deferred_candidate = prompt_cache_candidate("deferred-candidate");
        let valid_candidate = prompt_cache_candidate("valid-candidate");
        let valid_measured = TokenMeasurements {
            input_tokens: Some(31),
            output_tokens: Some(5),
            cache_write_input_tokens: Some(2),
            ..TokenMeasurements::default()
        };
        let responder: PromptCacheRespond = Arc::new({
            let partial_candidate = partial_candidate.clone();
            let malformed_candidate = malformed_candidate.clone();
            let deferred_candidate = deferred_candidate.clone();
            let valid_candidate = valid_candidate.clone();
            move |_scope, _invocation, index| {
                let outcome = match index {
                    0 => PromptCacheOutcome::Stream {
                        events: vec![
                            Ok(LlmStreamEvent::TextDelta("partial output".to_string())),
                            Err(CoreError::External {
                                extension: "prompt-cache-tests".to_string(),
                                message: "stream failed after partial output".to_string(),
                            }),
                        ],
                        candidate: Some(partial_candidate.clone().into()),
                    },
                    1 => PromptCacheOutcome::Stream {
                        events: vec![
                            Ok(LlmStreamEvent::TextDelta(
                                "malformed candidate response".to_string(),
                            )),
                            Ok(LlmStreamEvent::Completed(prompt_cache_response(
                                "malformed candidate response",
                                TokenMeasurements {
                                    cache_write_input_tokens: Some(1),
                                    ..TokenMeasurements::default()
                                },
                            ))),
                        ],
                        candidate: Some(malformed_candidate.clone().into()),
                    },
                    2 => {
                        let (candidate, _approval) =
                            PromptCacheStreamCandidate::deferred(deferred_candidate.clone());
                        PromptCacheOutcome::Stream {
                            events: vec![
                                Ok(LlmStreamEvent::TextDelta(
                                    "unapproved candidate response".to_string(),
                                )),
                                Ok(LlmStreamEvent::Completed(prompt_cache_response(
                                    "unapproved candidate response",
                                    TokenMeasurements {
                                        cache_write_input_tokens: Some(1),
                                        ..TokenMeasurements::default()
                                    },
                                ))),
                            ],
                            candidate: Some(candidate),
                        }
                    }
                    3 => PromptCacheOutcome::Stream {
                        events: vec![
                            Ok(LlmStreamEvent::TextDelta("valid response".to_string())),
                            Ok(LlmStreamEvent::Completed(prompt_cache_response(
                                "valid response",
                                valid_measured,
                            ))),
                        ],
                        candidate: Some(valid_candidate.clone().into()),
                    },
                    _ => panic!("unexpected prompt-cache stream call {index}"),
                };
                Box::pin(async move { Ok(outcome) })
            }
        });
        let provider = PromptCacheProvider::new("cache-invalid", responder);
        let provider_setup = Arc::clone(&provider);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_cache_provider(provider_setup));
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .expect("register session store");
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness
            .submit(&session.session_id, "cache-partial", "partial")
            .await;
        let partial =
            Harness::next_completion(&mut completed, &TurnId::new("cache-partial")).await;
        assert_eq!(partial.status, TurnCompletionStatus::Failed);
        let failed_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let failed_history = store.messages(&session.session_id, &failed_agent);
        let failed_input = failed_history
            .iter()
            .find(|message| message.role == Role::User && message.content == "partial")
            .expect("root input remains committed after an incomplete stream");
        let failed_input_anchor = turn_display_anchor(failed_input);
        assert_eq!(failed_input_anchor.kind, TurnDisplayAnchorKind::ExecutionInput);
        assert!(!failed_history
            .iter()
            .any(|message| message.role == Role::Assistant && !message.content.is_empty()));
        assert_eq!(
            failed_history
                .iter()
                .filter(|message| message.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY))
                .count(),
            1,
            "an incomplete stream must not commit a final-reply anchor"
        );

        harness
            .submit(&session.session_id, "cache-malformed", "malformed")
            .await;
        let malformed =
            Harness::next_completion(&mut completed, &TurnId::new("cache-malformed")).await;
        assert_eq!(malformed.status, TurnCompletionStatus::Completed);
        assert_eq!(
            malformed.final_content.as_deref(),
            Some("malformed candidate response")
        );

        harness
            .submit(&session.session_id, "cache-deferred", "deferred")
            .await;
        let deferred =
            Harness::next_completion(&mut completed, &TurnId::new("cache-deferred")).await;
        assert_eq!(deferred.status, TurnCompletionStatus::Completed);
        assert_eq!(
            deferred.final_content.as_deref(),
            Some("unapproved candidate response")
        );

        harness
            .submit(&session.session_id, "cache-valid", "valid")
            .await;
        let valid = Harness::next_completion(&mut completed, &TurnId::new("cache-valid")).await;
        assert_eq!(valid.status, TurnCompletionStatus::Completed);
        assert_eq!(valid.final_content.as_deref(), Some("valid response"));

        let invocations = provider.invocations();
        assert_eq!(invocations.len(), 4);
        assert!(invocations
            .iter()
            .all(|invocation| invocation.records.is_empty()));
        let agent = prompt_cache_agent(&store, &session.session_id);
        let stored = store.prompt_cache(&session.session_id, &agent);
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].binding, valid_candidate.binding);
        assert_eq!(stored[0].usage, Some(valid_measured));
        assert_eq!(
            store
                .lease_ops()
                .iter()
                .filter(|op| op.agent_id == agent && op.operation == "store-prompt-cache")
                .count(),
            1
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn prompt_cache_store_errors_do_not_change_successful_turn() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "cache-store-error".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        store.fail_prompt_cache_loads("cache read failed");
        store.fail_prompt_cache_stores("cache write failed");
        let candidate = prompt_cache_candidate("store-error-candidate");
        let responder: PromptCacheRespond = Arc::new({
            let candidate = candidate.clone();
            move |_scope, _invocation, _index| {
                let candidate = candidate.clone();
                Box::pin(async move {
                    Ok(PromptCacheOutcome::Complete {
                        response: prompt_cache_response(
                            "turn still succeeded",
                            TokenMeasurements {
                                cache_write_input_tokens: Some(1),
                                ..TokenMeasurements::default()
                            },
                        ),
                        candidate: Some(candidate),
                    })
                })
            }
        });
        let provider = PromptCacheProvider::new("cache-store-error", responder);
        let provider_setup = Arc::clone(&provider);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_cache_provider(provider_setup));
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .expect("register session store");
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "cache-store-error", "continue")
            .await;
        let outcome =
            Harness::next_completion(&mut completed, &TurnId::new("cache-store-error")).await;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(outcome.final_content.as_deref(), Some("turn still succeeded"));
        let agent = prompt_cache_agent(&store, &session.session_id);
        assert!(store.prompt_cache(&session.session_id, &agent).is_empty());
        let ops = store.lease_ops();
        assert_eq!(
            ops.iter()
                .filter(|op| op.agent_id == agent && op.operation == "load-prompt-cache")
                .count(),
            1
        );
        assert_eq!(
            ops.iter()
                .filter(|op| op.agent_id == agent && op.operation == "store-prompt-cache")
                .count(),
            1
        );
        assert_eq!(
            store.session_messages(&session.session_id)[0].1[1].content,
            "turn still succeeded"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn streamed_native_request_output_timing_is_persisted_before_response_hooks() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "m".to_string(),
            stream_responses: true,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                Box::pin(async move {
                    let mut response = common::text_response("native stream");
                    response.usage.measured = TokenMeasurements {
                        input_tokens: Some(3),
                        output_tokens: Some(9),
                        cache_read_input_tokens: None,
                        cache_write_input_tokens: None,
                    };
                    response.request_output_duration_ns = NonZeroU64::new(800_000_000);
                    Ok(response)
                })
            },
        );
        let provider = NativeTestProvider::new(
            "native",
            NativeContinuationDialect::OpenaiResponses,
            "stream-output-test",
            responder,
        );
        let store = MemoryStore::new();
        let provider_setup = Arc::clone(&provider);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_native_provider(provider_setup));
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .expect("register session store");
            root.hooks()
                .register(&hooks::LLM_AFTER_RESPONSE, 0, mutate_request_output_timing)
                .expect("register response mutation hook");
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "stream-output", "input")
            .await;
        let outcome =
            Harness::next_completion(&mut completed, &TurnId::new("stream-output")).await;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(outcome.final_content.as_deref(), Some("hook-mutated"));

        let records = store.turn_metrics(&session.session_id);
        assert_eq!(records.len(), 1);
        let record = &records[0];
        assert_eq!(record.totals.completed_responses, 1);
        let request_output = record
            .totals
            .request_output
            .as_ref()
            .expect("accepted request output measurement");
        assert_eq!(request_output.output_tokens, 9);
        assert_eq!(request_output.duration_ns, 800_000_000);
        assert_eq!(request_output.reported_responses, 1);
        assert!(!request_output.overflowed);
        assert!(record.totals.stream_output.is_none());
        assert_eq!(record.totals.input_tokens.known_sum, 3);
        assert_eq!(provider.call_count(), 1);
        harness.stop().await;
    })
    .await;
}


#[tokio::test]
async fn live_root_metrics_are_exclusive_and_hook_identity_safe() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                Box::pin(async move {
                    let mut response = common::text_response("measured response");
                    response.request_output_duration_ns = NonZeroU64::new(500_000_000);
                    response.usage.measured = match index {
                        0 => TokenMeasurements {
                            input_tokens: Some(4),
                            output_tokens: Some(5),
                            cache_read_input_tokens: Some(2),
                            cache_write_input_tokens: None,
                        },
                        1 => TokenMeasurements {
                            input_tokens: Some(8),
                            output_tokens: None,
                            cache_read_input_tokens: None,
                            cache_write_input_tokens: None,
                        },
                        2 => TokenMeasurements {
                            input_tokens: Some(0),
                            output_tokens: Some(0),
                            cache_read_input_tokens: Some(0),
                            cache_write_input_tokens: None,
                        },
                        _ => TokenMeasurements {
                            input_tokens: Some(1),
                            output_tokens: Some(2),
                            cache_read_input_tokens: None,
                            cache_write_input_tokens: None,
                        },
                    };
                    Ok(response)
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let provider_for_setup = Arc::clone(&provider);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.hooks()
                .register(&hooks::SESSION_AFTER_TURN, 0, forge_turn_metrics)
                .expect("register metrics forgery hook");
        })
        .await;
        let retarget = Arc::new(Mutex::new(false));
        harness
            .root
            .set_local(&HOOK_METRICS_RETARGET, Arc::clone(&retarget));
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness.submit(&session.session_id, "full-live", "input").await;
        let full = Harness::next_completion(&mut completed, &TurnId::new("full-live")).await;
        let full_metrics = full.turn_metrics.as_ref().expect("full live metrics");
        assert_eq!(full_metrics.record.turn_id, full.turn_id);
        assert_eq!(full_metrics.record.agent_id, full.agent_id);
        assert_ne!(full_metrics.record.record_id, "hook-forged-record");
        assert_eq!(full_metrics.record.totals.input_tokens.known_sum, 4);
        assert_eq!(full_metrics.record.totals.input_tokens.reported_responses, 1);
        assert_eq!(full_metrics.record.totals.output_tokens.known_sum, 5);
        assert_eq!(full_metrics.record.totals.output_tokens.reported_responses, 1);
        assert_eq!(full_metrics.record.totals.cache_read_input_tokens.known_sum, 2);
        assert!(full_metrics.record.totals.stream_output.is_none());
        assert!(full_metrics.record.totals.request_output.is_none());
        assert_eq!(full_metrics.total_tokens, Some(9));
        assert_eq!(full.total_usage.input_tokens, 3);
        assert_eq!(full.total_usage.output_tokens, 5);

        harness
            .submit(&session.session_id, "partial-live", "input")
            .await;
        let partial =
            Harness::next_completion(&mut completed, &TurnId::new("partial-live")).await;
        let partial_metrics = partial.turn_metrics.as_ref().expect("partial live metrics");
        assert_eq!(partial_metrics.record.totals.input_tokens.known_sum, 8);
        assert_eq!(partial_metrics.record.totals.input_tokens.reported_responses, 1);
        assert_eq!(partial_metrics.record.totals.output_tokens.reported_responses, 0);
        assert!(partial_metrics.record.totals.stream_output.is_none());
        assert!(partial_metrics.record.totals.request_output.is_none());
        assert_eq!(partial_metrics.total_tokens, None);
        assert_ne!(partial_metrics.record.record_id, "hook-forged-record");

        harness.submit(&session.session_id, "zero-live", "input").await;
        let zero = Harness::next_completion(&mut completed, &TurnId::new("zero-live")).await;
        let zero_metrics = zero.turn_metrics.as_ref().expect("measured zero metrics");
        assert_eq!(zero_metrics.record.totals.input_tokens.known_sum, 0);
        assert_eq!(zero_metrics.record.totals.output_tokens.known_sum, 0);
        assert_eq!(zero_metrics.record.totals.input_tokens.reported_responses, 1);
        assert_eq!(zero_metrics.total_tokens, Some(0));
        assert!(zero_metrics.record.totals.stream_output.is_none());
        assert!(zero_metrics.record.totals.request_output.is_none());
        assert_ne!(zero_metrics.record.record_id, "hook-forged-record");

        *retarget.lock().unwrap() = true;
        harness
            .submit(&session.session_id, "identity-mismatch", "input")
            .await;
        let mismatch = completed.recv().await.expect("completion after hook retarget");
        assert_eq!(mismatch.payload.turn_id, TurnId::new("hook-retargeted-turn"));
        assert!(mismatch.payload.turn_metrics.is_none());
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn turn_metrics_page_controller_reads_without_attaching_and_preserves_summary() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let provider_for_setup = Arc::clone(&provider);
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
        })
        .await;
        let session = harness.create_session().await;
        let empty_session = harness.create_session().await;
        let empty = harness
            .controller
            .load_turn_metrics_page(&session.session_id, None, 32)
            .await
            .expect("read supported empty page")
            .expect("fallback supports turn metrics");
        assert!(empty.records.is_empty());
        assert_eq!(empty.next_cursor, None);

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "page-record", "input")
            .await;
        let outcome =
            Harness::next_completion(&mut completed, &TurnId::new("page-record")).await;
        assert!(outcome.turn_metrics.is_some());
        harness
            .controller.close_session(common::operation_context(), &session.session_id, "settle metrics page test".to_string())
            .await
            .expect("close page session");

        let page = harness
            .controller
            .load_turn_metrics_page(&session.session_id, None, 32)
            .await
            .expect("read stored page")
            .expect("fallback supports turn metrics");
        assert_eq!(page.records.len(), 1);
        assert_eq!(page.records[0].record.turn_id, TurnId::new("page-record"));
        assert_eq!(page.next_cursor, None);
        let record_id = page.records[0].record.record_id.clone();
        let after_record = harness
            .controller
            .load_turn_metrics_page(&session.session_id, Some(&record_id), 32)
            .await
            .expect("read after exact record cursor")
            .expect("fallback supports turn metrics");
        assert!(after_record.records.is_empty());
        assert_eq!(after_record.next_cursor, None);
        assert!(
            harness
                .controller
                .load_turn_metrics_page(&session.session_id, Some("unknown-cursor"), 32)
                .await
                .is_err(),
            "unknown cursors must fail rather than restart"
        );
        let other = harness
            .controller
            .load_turn_metrics_page(&empty_session.session_id, None, 32)
            .await
            .expect("read other session page")
            .expect("fallback supports turn metrics");
        assert!(other.records.is_empty());
        let active = harness
            .controller
            .list_active_sessions()
            .await
            .expect("list active sessions");
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].session_id, empty_session.session_id);

        let summary = harness
            .controller
            .load_turn_metrics_summary(&session.session_id)
            .await
            .expect("read summary after page queries")
            .expect("fallback supports turn metrics");
        assert_eq!(summary.root_turns, 1);
        assert_eq!(
            summary.last_root_turn.as_ref().map(|record| record.record_id.as_str()),
            Some(record_id.as_str())
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn turn_metrics_page_controller_cancellation_drops_waiter() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let store = MemoryStore::new();
        let provider_for_setup = Arc::clone(&provider);
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .expect("register store");
        })
        .await;
        let session = harness.create_session().await;
        let holder = store
            .lease_session(&session.session_id)
            .await
            .expect("hold session lease");
        let calls_before_read = store.lease_session_calls();
        let controller = Arc::clone(&harness.controller);
        let session_id = session.session_id.clone();
        let read = tokio::spawn(async move {
            controller
                .load_turn_metrics_page(&session_id, None, 32)
                .await
        });
        wait_until(|| store.lease_session_calls() == calls_before_read + 1).await;
        harness.root.cancel();
        assert!(matches!(
            read.await.expect("page read task"),
            Err(CoreError::Cancelled)
        ));
        assert_eq!(
            store.active_lease_count(),
            1,
            "cancelling the waiter must not release the holder's lease"
        );
        holder.release().await.expect("release holder lease");
        assert_eq!(store.active_lease_count(), 0);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn turn_metrics_page_cancellation_releases_entered_read_lease() {
    within(async {
        let store = Arc::new(GatedMetricsPageStore::new());
        let store_for_setup: Arc<dyn SessionStore> = store.clone();
        let config = AgentRuntimeConfig::default();
        let harness = Harness::start(&config, move |root, _providers, _tools| {
            root.register_service::<dyn SessionStore>(store_for_setup)
                .expect("register gated metrics store");
        })
        .await;
        let session_id = SessionId::new("gated-metrics-page");
        let controller = Arc::clone(&harness.controller);
        let read = tokio::spawn(async move {
            controller
                .load_turn_metrics_page(&session_id, None, 32)
                .await
        });

        store.entered.wait().await;
        assert_eq!(store.active_leases.load(Ordering::SeqCst), 1);
        assert!(!store.unblock_read.is_open());
        harness.root.cancel();
        assert!(matches!(
            read.await.expect("page read task"),
            Err(CoreError::Cancelled)
        ));
        assert_eq!(store.release_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.active_leases.load(Ordering::SeqCst), 0);
        harness.stop().await;
    })
    .await;
}

struct GatedMetricsPageStore {
    entered: Gate,
    unblock_read: Gate,
    active_leases: Arc<AtomicUsize>,
    release_calls: Arc<AtomicUsize>,
}

impl GatedMetricsPageStore {
    fn new() -> Self {
        Self {
            entered: Gate::new(),
            unblock_read: Gate::new(),
            active_leases: Arc::new(AtomicUsize::new(0)),
            release_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

fn gated_page_unused_error() -> CoreError {
    CoreError::External {
        extension: "agent_runtime_test".to_string(),
        message: "operation is outside the gated page test".to_string(),
    }
}

#[async_trait::async_trait]
impl SessionStore for GatedMetricsPageStore {
    async fn create_session(&self, _meta: rcode_protocol::SessionMeta) -> CoreResult<()> {
        Err(gated_page_unused_error())
    }

    async fn list_sessions(&self) -> CoreResult<Vec<rcode_protocol::SessionMeta>> {
        Err(gated_page_unused_error())
    }

    async fn load_session(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<rcode_protocol::SessionMeta> {
        Err(gated_page_unused_error())
    }

    async fn patch_session_model(
        &self,
        _session_id: &SessionId,
        _patch: rcode_protocol::SessionModelPatch,
    ) -> CoreResult<rcode_protocol::StoreModelPatchOutcome> {
        Err(gated_page_unused_error())
    }

    async fn delete_session(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<rcode_protocol::StoreDeleteOutcome> {
        Err(gated_page_unused_error())
    }

    async fn lease_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Arc<dyn rcode_protocol::SessionLease>> {
        self.active_leases.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(GatedMetricsPageLease {
            session_id: session_id.clone(),
            entered: self.entered.clone(),
            unblock_read: self.unblock_read.clone(),
            active_leases: Arc::clone(&self.active_leases),
            release_calls: Arc::clone(&self.release_calls),
            released: AtomicUsize::new(0),
        }))
    }
}

struct GatedMetricsPageLease {
    session_id: SessionId,
    entered: Gate,
    unblock_read: Gate,
    active_leases: Arc<AtomicUsize>,
    release_calls: Arc<AtomicUsize>,
    released: AtomicUsize,
}

#[async_trait::async_trait]
impl rcode_protocol::SessionLease for GatedMetricsPageLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn append_message(
        &self,
        _agent_id: &AgentId,
        _message: DialogMessage,
    ) -> CoreResult<()> {
        Err(gated_page_unused_error())
    }

    async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        Err(gated_page_unused_error())
    }

    async fn fork_messages(
        &self,
        _source_agent: &AgentId,
        _target_agent: &AgentId,
    ) -> CoreResult<()> {
        Err(gated_page_unused_error())
    }

    async fn load_turn_metrics_page(
        &self,
        _after_record_id: Option<&str>,
        _limit: usize,
    ) -> CoreResult<Option<rcode_protocol::TurnMetricsPage>> {
        self.entered.open();
        self.unblock_read.wait().await;
        Ok(Some(rcode_protocol::TurnMetricsPage {
            records: Vec::new(),
            next_cursor: None,
        }))
    }

    async fn release(&self) -> CoreResult<()> {
        self.release_calls.fetch_add(1, Ordering::SeqCst);
        if self
            .released
            .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.active_leases.fetch_sub(1, Ordering::SeqCst);
        }
        Ok(())
    }
}
struct AdmissionImageManager(AtomicUsize);

#[async_trait::async_trait]
impl rcode_protocol::ContextManager for AdmissionImageManager {
    fn normalize_images(&self, images: &[rcode_protocol::ImageInput]) -> CoreResult<Vec<rcode_protocol::ImageAttachment>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(images.iter().map(|_| rcode_protocol::ImageAttachment {
            mime_type: "image/png".to_string(),
            data_base64: "aW1hZ2U=".to_string(),
        }).collect())
    }
    async fn status(&self, _: &dyn rcode_protocol::ContextExecution) -> CoreResult<rcode_protocol::ContextStatus> {
        Ok(rcode_protocol::ContextStatus::default())
    }
    async fn before_dispatch(&self, _: &dyn rcode_protocol::ContextExecution, request: &LlmRequest, _: &rcode_protocol::ModelSpec, _: Option<u64>) -> CoreResult<rcode_protocol::ContextProjection> {
        Ok(rcode_protocol::ContextProjection { messages: request.messages.clone(), native: None })
    }
    async fn after_response(&self, _: &dyn rcode_protocol::ContextExecution, _: &rcode_protocol::ModelSpec, _: Option<u64>, _: &LlmResponse) -> CoreResult<()> {
        Ok(())
    }
    async fn on_overflow(&self, _: &dyn rcode_protocol::ContextExecution, _: &LlmRequest, _: &rcode_protocol::ModelSpec, _: Option<u64>) -> CoreResult<Option<rcode_protocol::ContextProjection>> {
        Ok(None)
    }
}

// Spec: AGT-API-04, PROTO-API-01, PROTO-API-06
#[tokio::test]
async fn accepted_image_is_normalized_once_and_persisted() {
    struct Observer(AtomicUsize);
    impl rcode_protocol::TurnAdmissionObserver for Observer {
        fn accepted(&self, _: &SessionId, _: &TurnId) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    within(async {
        let config = AgentRuntimeConfig { default_provider: "fake".to_string(), ..AgentRuntimeConfig::default() };
        let provider = FakeProvider::new("fake", text_responder("direct:"));
        let manager = Arc::new(AdmissionImageManager(AtomicUsize::new(0)));
        let harness = Harness::start(&config, |root, providers, _tools| {
            root.register_service::<dyn rcode_protocol::ContextManager>(manager.clone()).unwrap();
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        }).await;
        let session = harness.create_session().await;
        let observer = Arc::new(Observer(AtomicUsize::new(0)));
        let result = harness.controller.submit_turn_and_wait(
            common::operation_context(), &session.session_id, TurnId::new("image-accepted"),
            "image".to_string(),
            vec![rcode_protocol::ImageInput::Bytes { mime_type: None, bytes: vec![1].into() }],
            "test".to_string(), Some(observer.clone()),
        ).await.unwrap();
        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Completed);
        assert_eq!(manager.0.load(Ordering::SeqCst), 1);
        assert_eq!(observer.0.load(Ordering::SeqCst), 1);
        let history = harness.controller.load_session_messages(&session.session_id).await.unwrap();
        let attachment: rcode_protocol::ImageAttachments = serde_json::from_value(
            history[0].extra[rcode_protocol::IMAGE_ATTACHMENTS_KEY].clone()
        ).unwrap();
        assert_eq!(attachment.version, 1);
        assert_eq!(attachment.images[0].data_base64, "aW1hZ2U=");
        harness.stop().await;
    }).await;
}

// Spec: AGT-API-04, PROTO-API-06, PROTO-API-14
#[tokio::test]
async fn image_submission_without_context_manager_is_not_admitted() {
    struct Observer(AtomicUsize);
    impl rcode_protocol::TurnAdmissionObserver for Observer {
        fn accepted(&self, _: &SessionId, _: &TurnId) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("direct:"));
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        }).await;
        let session = harness.create_session().await;
        let observer = Arc::new(Observer(AtomicUsize::new(0)));
        let result = harness.controller.submit_turn_and_wait(
            common::operation_context(),
            &session.session_id,
            TurnId::new("image-without-manager"),
            "image".to_string(),
            vec![rcode_protocol::ImageInput::Bytes { mime_type: None, bytes: vec![1].into() }],
            "test".to_string(),
            Some(observer.clone()),
        ).await;
        assert!(matches!(result, Err(CoreError::ServiceMissing("ContextManager"))));
        assert_eq!(observer.0.load(Ordering::SeqCst), 0);
        assert!(harness.controller.load_session_messages(&session.session_id).await.unwrap().is_empty());
        harness.stop().await;
    }).await;
}

// Spec: AGT-API-04, PROTO-API-06, PROTO-API-14, CTX-API-06, CTX-ACC-05
#[tokio::test]
async fn absent_context_manager_rejects_images_before_admission_but_admits_text() {
    struct Observer(AtomicUsize);
    impl rcode_protocol::TurnAdmissionObserver for Observer {
        fn accepted(&self, _: &SessionId, _: &TurnId) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("direct:"));
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, providers, _tools| {
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .expect("register session store");
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        }).await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let session = harness.create_session().await;

        // Text-only submission remains available without ContextManager.
        let text_only = harness.controller.submit_turn_and_wait(
            common::operation_context(),
            &session.session_id,
            TurnId::new("text-only-no-context-manager"),
            "plain text".to_string(),
            Vec::new(),
            "test".to_string(),
            None,
        ).await.expect("text-only turn succeeds without ContextManager");
        assert_eq!(text_only.outcome.turn.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 1);

        let baseline_history = harness.controller.load_session_messages(&session.session_id).await.unwrap();
        assert!(baseline_history.iter().any(|m| m.role == Role::User && m.content == "plain text"));
        assert!(baseline_history.iter().all(|m| !m.extra.contains_key(rcode_protocol::IMAGE_ATTACHMENTS_KEY)));
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let baseline_store_history = store.messages(&session.session_id, &root_agent);
        assert_eq!(baseline_store_history, baseline_history);

        // Both byte and inline image inputs fail with ServiceMissing before admission, LLM dispatch, or persistence.
        let image_batches = [
            vec![rcode_protocol::ImageInput::Bytes {
                mime_type: None,
                bytes: vec![1].into(),
            }],
            vec![rcode_protocol::ImageInput::Inline(rcode_protocol::ImageAttachment {
                mime_type: "image/png".to_string(),
                data_base64: "aW1hZ2U=".to_string(),
            })],
        ];
        for (index, images) in image_batches.into_iter().enumerate() {
            let observer = Arc::new(Observer(AtomicUsize::new(0)));
            let result = harness.controller.submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new(format!("image-no-context-manager-{index}")),
                format!("image {index}"),
                images,
                "test".to_string(),
                Some(observer.clone()),
            ).await;
            assert!(matches!(result, Err(CoreError::ServiceMissing("ContextManager"))));
            assert_eq!(observer.0.load(Ordering::SeqCst), 0);
            assert_eq!(provider.call_count(), 1);
            assert_eq!(
                harness.controller.load_session_messages(&session.session_id).await.unwrap(),
                baseline_history
            );
            assert_eq!(store.messages(&session.session_id, &root_agent), baseline_store_history);
        }

        // Bus TurnSubmittedEvent ingress also fails before admission and reports a Failed terminal without persisting input.
        let bus_turn_id = TurnId::new("bus-image-no-context-manager");
        harness.publish(
            &topics::SESSION_TURN_SUBMITTED,
            rcode_protocol::TurnSubmittedEvent {
                session_id: session.session_id.clone(),
                turn_id: bus_turn_id.clone(),
                input: "bus image".to_string(),
                images: vec![rcode_protocol::ImageInput::Bytes {
                    mime_type: Some("image/png".to_string()),
                    bytes: vec![1, 2, 3].into(),
                }],
                source_frontend: "test".to_string(),
                source: rcode_protocol::OperationSource::Internal,
                operation_id: None,
            },
        ).await;
        let terminal = Harness::next_completion(&mut completed, &bus_turn_id).await;
        assert_eq!(terminal.status, TurnCompletionStatus::Failed);
        assert!(terminal.error.as_deref().unwrap_or_default().contains("ContextManager"));
        assert_eq!(provider.call_count(), 1);

        let final_history = harness.controller.load_session_messages(&session.session_id).await.unwrap();
        assert_eq!(final_history.len(), baseline_history.len());
        assert_eq!(final_history, baseline_history);
        assert_eq!(store.messages(&session.session_id, &root_agent), baseline_store_history);
        harness.stop().await;
    }).await;
}

#[tokio::test]
async fn direct_turn_result_is_returned_without_an_event_receiver() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("direct:"));
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let session = harness.create_session().await;
        let (operation, operation_id) = common::operation_context_with_id();

        let result = harness
            .controller.submit_turn_and_wait(operation, &session.session_id, TurnId::new("direct-no-receiver"), "hello".to_string(), Vec::new(), "test".to_string(), None)
            .await
            .expect("direct turn result");
        assert_eq!(result.operation_id, operation_id);
        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Completed);
        assert_eq!(
            result.outcome.turn.final_content.as_deref(),
            Some("direct:hello")
        );
        assert_eq!(
            result.outcome.turn.operation_id,
            Some(operation_id)
        );
        assert_eq!(provider.call_count(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn direct_turn_rejections_and_queued_close_waiters_settle_once() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let entered = Gate::new();
        let release = Gate::new();
        let responder: Respond = Arc::new({
            let entered = entered.clone();
            let release = release.clone();
            move |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let entered = entered.clone();
                let release = release.clone();
                Box::pin(async move {
                    entered.open();
                    release.wait().await;
                    Ok(common::text_response("blocked"))
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut started = harness.subscribe(&topics::SESSION_TURN_STARTED);
        let mut activity = harness.subscribe(&topics::ACTIVITY_COMPLETED);
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);

        let missing_id = SessionId::new("rejected-direct-turn");
        let (rejected_operation, rejected_id) = common::operation_context_with_id();
        let rejected = harness
            .controller.submit_turn_and_wait(rejected_operation, &missing_id, TurnId::new("rejected"), "not admitted".to_string(), Vec::new(), "test".to_string(), None)
            .await;
        assert!(rejected.is_err());
        let rejected_activity = activity
            .recv()
            .await
            .expect("rejected worker action activity completion");
        assert_eq!(rejected_activity.payload.operation_id, rejected_id);
        assert_eq!(rejected_activity.payload.kind, "turn.submit");
        assert_eq!(rejected_activity.payload.status, ActivityStatus::Failed);
        tokio::select! {
            biased;
            _ = completed.recv() => panic!("rejected direct turn emitted a terminal event"),
            _ = started.recv() => panic!("rejected direct turn emitted a started event"),
            _ = activity.recv() => {
                panic!("rejected direct turn emitted a duplicate activity completion")
            }
            _ = tokio::task::yield_now() => {}
        }

        let session = harness.create_session().await;
        let _ = activity.recv().await.expect("session creation completion");
        let (active_operation, active_id) = common::operation_context_with_id();
        let active_controller = Arc::clone(&harness.controller);
        let active_session = session.session_id.clone();
        let active_task = tokio::spawn(async move {
            active_controller.submit_turn_and_wait(active_operation, &active_session, TurnId::new("active-direct"), "active".to_string(), Vec::new(), "test".to_string(), None)
                .await
        });
        entered.wait().await;
        let (queued_operation, queued_id) = common::operation_context_with_id();
        let queued_controller = Arc::clone(&harness.controller);
        let queued_session = session.session_id.clone();
        let mut queued = Box::pin(queued_controller.submit_turn_and_wait(queued_operation, &queued_session, TurnId::new("queued-direct"), "queued".to_string(), Vec::new(), "test".to_string(), None));
        tokio::select! {
            biased;
            _ = &mut queued => panic!("queued direct turn finished before close"),
            _ = tokio::task::yield_now() => {}
        }

        let (close_operation, close_operation_id) = common::operation_context_with_id();
        let close_controller = Arc::clone(&harness.controller);
        let close_session = session.session_id.clone();
        let close_task = tokio::spawn(async move {
            close_controller
                .close_session(close_operation, &close_session, "test close".to_string())
                .await
        });
        let close_event = closed.recv().await.expect("close transition");
        assert_eq!(close_event.payload.session_id, session.session_id);
        assert_eq!(
            close_event.payload.operation_id,
            Some(close_operation_id)
        );
        release.open();

        let active = active_task.await.expect("active turn task");
        let active = active.expect("active direct turn result");
        assert_eq!(active.operation_id, active_id);
        let queued = queued.await.expect("queued direct turn result");
        assert_eq!(queued.operation_id, queued_id);
        assert_eq!(queued.outcome.turn.status, TurnCompletionStatus::Cancelled);
        close_task
            .await
            .expect("close task")
            .expect("close session");

        let started_event = started.recv().await.expect("active turn started");
        assert_eq!(started_event.payload.operation_id, Some(active_id.clone()));
        tokio::select! {
            biased;
            _ = started.recv() => panic!("queued turn emitted session.turn.started"),
            _ = tokio::task::yield_now() => {}
        }
        let terminal_events = [
            (*completed.recv().await.expect("first terminal turn event").payload).clone(),
            (*completed.recv().await.expect("second terminal turn event").payload).clone(),
        ];
        let active_event = terminal_events
            .iter()
            .find(|event| &event.turn_id == &TurnId::new("active-direct"))
            .expect("active turn completion");
        let queued_event = terminal_events
            .iter()
            .find(|event| &event.turn_id == &TurnId::new("queued-direct"))
            .expect("queued turn completion");
        assert_eq!(active_event.operation_id, Some(active_id));
        assert_eq!(queued_event.operation_id, Some(queued_id));
        assert_eq!(queued_event.status, TurnCompletionStatus::Cancelled);
        assert_eq!(provider.call_count(), 1);
        harness.stop().await;
    })
    .await;
}

fn provider_that_panics_for_input(
    panic_input: &'static str,
) -> (Arc<FakeProvider>, Gate, Gate) {
    let entered = Gate::new();
    let release = Gate::new();
    let responder: Respond = Arc::new({
        let entered = entered.clone();
        let release = release.clone();
        move |_scope: Scope,
              request: LlmRequest,
              _index: usize|
              -> BoxFuture<'static, CoreResult<LlmResponse>> {
            let should_panic = request
                .messages
                .iter()
                .rev()
                .find(|message| message.role == Role::User)
                .is_some_and(|message| message.content == panic_input);
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                if should_panic {
                    entered.open();
                    release.wait().await;
                    panic!("controlled provider panic after accepted dispatch");
                }
                Ok(common::text_response("recovered"))
            })
        }
    });
    (FakeProvider::new("fake", responder), entered, release)
}

#[tokio::test]
async fn event_driven_provider_panic_publishes_one_failed_terminal_and_recovers() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let (provider, entered, release) = provider_that_panics_for_input("panic");
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut activity = harness.subscribe(&topics::ACTIVITY_COMPLETED);

        let failed_operation_id = common::operation_id();
        harness
            .submit_with_operation_id(
                &session.session_id,
                "bus-panic",
                "panic",
                Some(failed_operation_id.clone()),
            )
            .await;
        entered.wait().await;
        assert_eq!(provider.call_count(), 1);
        release.open();

        let failed_event =
            Harness::next_completion(&mut completed, &TurnId::new("bus-panic")).await;
        assert_eq!(failed_event.status, TurnCompletionStatus::Failed);
        assert_eq!(
            failed_event.operation_id,
            Some(failed_operation_id.clone())
        );
        let failed_activity = activity
            .recv()
            .await
            .expect("failed bus turn activity completion");
        assert_eq!(failed_activity.payload.operation_id, failed_operation_id);
        assert_eq!(failed_activity.payload.kind, "turn.submit");
        assert_eq!(failed_activity.payload.status, ActivityStatus::Failed);
        assert_eq!(
            failed_activity.payload.session_id,
            Some(session.session_id.clone())
        );
        tokio::select! {
            biased;
            _ = completed.recv() => panic!("failed bus turn emitted a duplicate terminal event"),
            _ = activity.recv() => panic!("failed bus turn emitted a duplicate activity completion"),
            _ = tokio::task::yield_now() => {}
        }

        let next_operation_id = common::operation_id();
        harness
            .submit_with_operation_id(
                &session.session_id,
                "bus-after-panic",
                "continue",
                Some(next_operation_id.clone()),
            )
            .await;
        let next_event =
            Harness::next_completion(&mut completed, &TurnId::new("bus-after-panic")).await;
        assert_eq!(next_event.status, TurnCompletionStatus::Completed);
        assert_eq!(next_event.operation_id, Some(next_operation_id.clone()));
        let next_activity = activity
            .recv()
            .await
            .expect("follow-up bus turn activity completion");
        assert_eq!(next_activity.payload.operation_id, next_operation_id);
        assert_eq!(next_activity.payload.kind, "turn.submit");
        assert_eq!(next_activity.payload.status, ActivityStatus::Succeeded);
        tokio::select! {
            biased;
            _ = completed.recv() => panic!("follow-up bus turn emitted a duplicate terminal event"),
            _ = activity.recv() => panic!("follow-up bus turn emitted a duplicate activity completion"),
            _ = tokio::task::yield_now() => {}
        }
        assert_eq!(provider.call_count(), 2);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn direct_provider_panic_returns_one_failed_terminal_and_recovers() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let (provider, entered, release) = provider_that_panics_for_input("panic");
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut activity = harness.subscribe(&topics::ACTIVITY_COMPLETED);

        let (operation, operation_id) = common::operation_context_with_id();
        let controller = Arc::clone(&harness.controller);
        let session_id = session.session_id.clone();
        let panic_turn = tokio::spawn(async move {
            controller.submit_turn_and_wait(operation, &session_id, TurnId::new("direct-panic"), "panic".to_string(), Vec::new(), "test".to_string(), None)
                .await
        });
        entered.wait().await;
        assert_eq!(provider.call_count(), 1);
        release.open();

        let direct_result = panic_turn
            .await
            .expect("direct waiter task")
            .expect("accepted direct turn returns its typed failed terminal");
        assert_eq!(direct_result.operation_id, operation_id);
        assert_eq!(
            direct_result.outcome.turn.turn_id,
            TurnId::new("direct-panic")
        );
        assert_eq!(
            direct_result.outcome.turn.status,
            TurnCompletionStatus::Failed
        );
        assert_eq!(
            direct_result.outcome.turn.operation_id,
            Some(operation_id.clone())
        );
        let failed_event =
            Harness::next_completion(&mut completed, &TurnId::new("direct-panic")).await;
        assert_eq!(failed_event.status, TurnCompletionStatus::Failed);
        assert_eq!(failed_event.operation_id, Some(operation_id.clone()));
        let failed_activity = activity
            .recv()
            .await
            .expect("failed direct turn activity completion");
        assert_eq!(failed_activity.payload.operation_id, operation_id);
        assert_eq!(failed_activity.payload.kind, "turn.submit");
        assert_eq!(failed_activity.payload.status, ActivityStatus::Failed);
        assert_eq!(
            failed_activity.payload.session_id,
            Some(session.session_id.clone())
        );
        tokio::select! {
            biased;
            _ = completed.recv() => panic!("failed direct turn emitted a duplicate terminal event"),
            _ = activity.recv() => panic!("failed direct turn emitted a duplicate activity completion"),
            _ = tokio::task::yield_now() => {}
        }

        let next_operation_id = common::operation_id();
        harness
            .submit_with_operation_id(
                &session.session_id,
                "direct-after-panic",
                "continue",
                Some(next_operation_id.clone()),
            )
            .await;
        let next_event =
            Harness::next_completion(&mut completed, &TurnId::new("direct-after-panic")).await;
        assert_eq!(next_event.status, TurnCompletionStatus::Completed);
        assert_eq!(next_event.operation_id, Some(next_operation_id.clone()));
        let next_activity = activity
            .recv()
            .await
            .expect("follow-up bus turn activity completion");
        assert_eq!(next_activity.payload.operation_id, next_operation_id);
        assert_eq!(next_activity.payload.kind, "turn.submit");
        assert_eq!(next_activity.payload.status, ActivityStatus::Succeeded);
        tokio::select! {
            biased;
            _ = completed.recv() => panic!("follow-up bus turn emitted a duplicate terminal event"),
            _ = activity.recv() => panic!("follow-up bus turn emitted a duplicate activity completion"),
            _ = tokio::task::yield_now() => {}
        }
        assert_eq!(provider.call_count(), 2);
        harness.stop().await;
    })
    .await;
}

// Spec: AGT-API-04, PROTO-API-05, PROTO-API-14: typed context-overflow recovery after stream
// progress, single-retry budget, ContextExecution projection validation, and stable IDs.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OverflowProgress {
    Text,
    Thinking,
    PartialToolFragment,
}

enum OverflowProviderCall {
    Respond(LlmResponse),
    Overflow(OverflowProgress),
}

struct OverflowStreamProvider {
    id: String,
    script: Arc<dyn Fn(usize) -> OverflowProviderCall + Send + Sync>,
    requests: Mutex<Vec<LlmRequest>>,
    partial_tool_fragments: AtomicUsize,
}

impl OverflowStreamProvider {
    fn new(
        id: &str,
        script: Arc<dyn Fn(usize) -> OverflowProviderCall + Send + Sync>,
    ) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_string(),
            script,
            requests: Mutex::new(Vec::new()),
            partial_tool_fragments: AtomicUsize::new(0),
        })
    }

    fn call_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn request(&self, index: usize) -> LlmRequest {
        self.requests.lock().unwrap()[index].clone()
    }
}

#[async_trait::async_trait]
impl LlmProvider for OverflowStreamProvider {
    fn id(&self) -> &str {
        &self.id
    }

    async fn complete(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::External {
            extension: "overflow-tests".to_string(),
            message: "overflow test provider only streams".to_string(),
        })
    }

    async fn stream(&self, scope: &Scope, request: &LlmRequest) -> CoreResult<LlmEventStream> {
        let index = {
            let mut requests = self.requests.lock().unwrap();
            let index = requests.len();
            requests.push(request.clone());
            index
        };
        let mut events = Vec::new();
        match (self.script)(index) {
            OverflowProviderCall::Respond(response) => {
                if !response.message.content.is_empty() {
                    events.push(Ok(LlmStreamEvent::TextDelta(
                        response.message.content.clone(),
                    )));
                }
                events.push(Ok(LlmStreamEvent::Completed(response)));
            }
            OverflowProviderCall::Overflow(progress) => {
                match progress {
                    OverflowProgress::Text => {
                        events.push(Ok(LlmStreamEvent::TextDelta(
                            "partial visible answer".to_string(),
                        )));
                    }
                    OverflowProgress::Thinking => {
                        events.push(Ok(LlmStreamEvent::ThinkingDelta(
                            "partial thinking trace".to_string(),
                        )));
                    }
                    // The adapter consumes a partial tool-call fragment internally before the
                    // overflow SSE error, without a runtime LlmStreamEvent delta of its own.
                    OverflowProgress::PartialToolFragment => {
                        self.partial_tool_fragments.fetch_add(1, Ordering::SeqCst);
                    }
                }
                scope
                    .require_service::<rcode_protocol::InvocationFailureFeedback>()?
                    .record(rcode_protocol::ProviderFailure::ContextOverflow);
                events.push(Err(CoreError::External {
                    extension: "overflow-tests".to_string(),
                    message: "simulated context overflow".to_string(),
                }));
            }
        }
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

#[derive(Clone, Copy)]
enum OverflowProjectionBehavior {
    Compacted,
    DuplicateMessageId,
    Unavailable,
    UnavailableOnce,
    Error,
    Cancelled,
}

struct OverflowRecoveryManager {
    behavior: OverflowProjectionBehavior,
    before_calls: AtomicUsize,
    overflow_calls: AtomicUsize,
    overflow_requests: Mutex<Vec<LlmRequest>>,
    overflow_history_lens: Mutex<Vec<usize>>,
}

#[async_trait::async_trait]
impl rcode_protocol::ContextManager for OverflowRecoveryManager {
    fn normalize_images(
        &self,
        _images: &[rcode_protocol::ImageInput],
    ) -> CoreResult<Vec<rcode_protocol::ImageAttachment>> {
        Ok(Vec::new())
    }

    async fn status(
        &self,
        _execution: &dyn rcode_protocol::ContextExecution,
    ) -> CoreResult<rcode_protocol::ContextStatus> {
        Ok(rcode_protocol::ContextStatus::default())
    }

    async fn before_dispatch(
        &self,
        _execution: &dyn rcode_protocol::ContextExecution,
        request: &LlmRequest,
        _target: &rcode_protocol::ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<rcode_protocol::ContextProjection> {
        self.before_calls.fetch_add(1, Ordering::SeqCst);
        Ok(rcode_protocol::ContextProjection {
            messages: request.messages.clone(),
            native: None,
        })
    }

    async fn after_response(
        &self,
        _execution: &dyn rcode_protocol::ContextExecution,
        _target: &rcode_protocol::ModelSpec,
        _effective_window: Option<u64>,
        _response: &LlmResponse,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn on_overflow(
        &self,
        execution: &dyn rcode_protocol::ContextExecution,
        request: &LlmRequest,
        _target: &rcode_protocol::ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<Option<rcode_protocol::ContextProjection>> {
        let call = self.overflow_calls.fetch_add(1, Ordering::SeqCst);
        self.overflow_requests.lock().unwrap().push(request.clone());
        match self.behavior {
            OverflowProjectionBehavior::Unavailable => return Ok(None),
            OverflowProjectionBehavior::UnavailableOnce if call == 0 => return Ok(None),
            OverflowProjectionBehavior::Error => {
                return Err(CoreError::External {
                    extension: "overflow-tests".to_string(),
                    message: "simulated overflow manager error".to_string(),
                })
            }
            OverflowProjectionBehavior::Cancelled => return Err(CoreError::Cancelled),
            _ => {}
        }
        let canonical = execution
            .lease()
            .load_messages(execution.agent_id())
            .await?;
        self.overflow_history_lens
            .lock()
            .unwrap()
            .push(canonical.len());
        let messages = match self.behavior {
            OverflowProjectionBehavior::Compacted | OverflowProjectionBehavior::UnavailableOnce => {
                vec![DialogMessage::user("compacted overflow context", 1)]
            }
            OverflowProjectionBehavior::DuplicateMessageId => {
                let mut messages = request.messages.clone();
                let mut duplicate = DialogMessage::user("duplicate id projection entry", 2);
                duplicate.id = messages.first().and_then(|m| m.id.clone());
                messages.push(duplicate);
                messages
            }
            OverflowProjectionBehavior::Unavailable
            | OverflowProjectionBehavior::Error
            | OverflowProjectionBehavior::Cancelled => unreachable!(),
        };
        Ok(Some(rcode_protocol::ContextProjection {
            messages,
            native: None,
        }))
    }
}

struct OverflowRecoveryFixture {
    provider: Arc<OverflowStreamProvider>,
    fallback: Arc<FakeProvider>,
    manager: Arc<OverflowRecoveryManager>,
    executor: Arc<FakeExecutor>,
}

fn overflow_fixture_with_script(
    behavior: OverflowProjectionBehavior,
    script: Arc<dyn Fn(usize) -> OverflowProviderCall + Send + Sync>,
) -> OverflowRecoveryFixture {
    let provider = OverflowStreamProvider::new("overflow-primary", script);
    let fallback = FakeProvider::new("overflow-fallback", text_responder("fallback:"));
    let manager = Arc::new(OverflowRecoveryManager {
        behavior,
        before_calls: AtomicUsize::new(0),
        overflow_calls: AtomicUsize::new(0),
        overflow_requests: Mutex::new(Vec::new()),
        overflow_history_lens: Mutex::new(Vec::new()),
    });
    let executor = FakeExecutor::new(Arc::new(
        |_scope: Scope,
         _batch_id: String,
         calls: Vec<ToolCallRequest>|
         -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
            Box::pin(async move { Ok(common::ok_results(&calls)) })
        },
    ));
    OverflowRecoveryFixture {
        provider,
        fallback,
        manager,
        executor,
    }
}

fn overflow_fixture(
    behavior: OverflowProjectionBehavior,
    second_attempt_overflows: bool,
    progress: OverflowProgress,
) -> OverflowRecoveryFixture {
    overflow_fixture_with_script(
        behavior,
        Arc::new(move |index| match index {
            0 => OverflowProviderCall::Respond(common::tool_response(
                "checking before overflow",
                vec![common::tool_call("overflow-tool-call", "lookup", &[])],
            )),
            1 => OverflowProviderCall::Overflow(progress),
            2 if second_attempt_overflows => {
                OverflowProviderCall::Overflow(OverflowProgress::Text)
            }
            2 => OverflowProviderCall::Respond(common::text_response("recovered answer")),
            _ => OverflowProviderCall::Respond(common::text_response("unexpected extra call")),
        }),
    )
}

async fn start_overflow_recovery_harness_with(
    fixture: &OverflowRecoveryFixture,
    max_retries: u32,
    register_manager: bool,
) -> Harness {
    let config = AgentRuntimeConfig {
        default_provider: "overflow-primary".to_string(),
        default_model: "model".to_string(),
        fallback_models: vec!["overflow-fallback/model:default".to_string()],
        max_retries,
        stream_responses: true,
        ..AgentRuntimeConfig::default()
    };
    let provider: Arc<dyn LlmProvider> = fixture.provider.clone();
    let fallback = fixture.fallback.clone();
    let manager: Arc<dyn rcode_protocol::ContextManager> = fixture.manager.clone();
    let executor = fixture.executor.clone();
    Harness::start(&config, move |root, providers, _tools| {
        providers.declare_provider(provider);
        providers.declare_provider(as_provider(fallback));
        if register_manager {
            root.register_service::<dyn rcode_protocol::ContextManager>(manager)
                .unwrap();
        }
        root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
            .unwrap();
    })
    .await
}

async fn start_overflow_recovery_harness(fixture: &OverflowRecoveryFixture) -> Harness {
    start_overflow_recovery_harness_with(fixture, 0, true).await
}

async fn assert_overflow_recovers_once(progress: OverflowProgress) {
    within(async {
        let fixture = overflow_fixture(OverflowProjectionBehavior::Compacted, false, progress);
        let harness = start_overflow_recovery_harness(&fixture).await;
        let mut text_chunks = harness.subscribe(&topics::LLM_RESPONSE_CHUNK);
        let mut thinking_chunks = harness.subscribe(&topics::LLM_THINKING_CHUNK);
        let session = harness.create_session().await;

        let result = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("overflow-recovery"),
                "run the lookup then answer".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("turn result");
        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Completed);
        assert_eq!(
            result.outcome.turn.final_content.as_deref(),
            Some("recovered answer")
        );

        match progress {
            OverflowProgress::Text => {
                let mut observed = None;
                for _ in 0..4 {
                    let chunk = text_chunks.recv().await.expect("streamed text chunk");
                    if chunk.payload.delta == "partial visible answer" {
                        observed = Some(chunk.payload.delta.clone());
                        break;
                    }
                }
                assert_eq!(observed.as_deref(), Some("partial visible answer"));
            }
            OverflowProgress::Thinking => {
                let chunk = thinking_chunks.recv().await.expect("streamed thinking chunk");
                assert_eq!(chunk.payload.delta, "partial thinking trace");
            }
            OverflowProgress::PartialToolFragment => {
                assert_eq!(
                    fixture.provider.partial_tool_fragments.load(Ordering::SeqCst),
                    1
                );
            }
        }

        assert_eq!(fixture.provider.call_count(), 3);
        assert_eq!(fixture.fallback.call_count(), 0);
        assert_eq!(fixture.manager.before_calls.load(Ordering::SeqCst), 2);
        assert_eq!(fixture.manager.overflow_calls.load(Ordering::SeqCst), 1);
        assert_eq!(&*fixture.manager.overflow_history_lens.lock().unwrap(), &[3]);

        let overflow_requests = fixture.manager.overflow_requests.lock().unwrap();
        let overflow_request = &overflow_requests[0];
        let failed_attempt_request = fixture.provider.request(1);
        assert_eq!(overflow_request.messages, failed_attempt_request.messages);
        assert_eq!(overflow_request.provider, failed_attempt_request.provider);
        assert_eq!(overflow_request.model, failed_attempt_request.model);
        assert_eq!(overflow_request.messages.len(), 3);
        drop(overflow_requests);

        let retry_request = fixture.provider.request(2);
        assert_eq!(retry_request.messages.len(), 1);
        assert_eq!(
            retry_request.messages[0].content,
            "compacted overflow context"
        );

        let batches = fixture.executor.batches();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0].calls,
            vec![common::tool_call("overflow-tool-call", "lookup", &[])]
        );

        let history = harness
            .controller
            .load_session_messages(&session.session_id)
            .await
            .unwrap();
        assert_eq!(history.len(), 4);
        assert!(history.iter().all(|message| {
            message.content != "partial visible answer"
                && message.content != "compacted overflow context"
        }));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn context_overflow_after_text_progress_recovers_once_with_validated_projection() {
    assert_overflow_recovers_once(OverflowProgress::Text).await;
}

#[tokio::test]
async fn context_overflow_after_thinking_progress_recovers_once_with_validated_projection() {
    assert_overflow_recovers_once(OverflowProgress::Thinking).await;
}

#[tokio::test]
async fn context_overflow_after_partial_tool_fragment_recovers_once_with_validated_projection() {
    assert_overflow_recovers_once(OverflowProgress::PartialToolFragment).await;
}

#[tokio::test]
async fn context_overflow_on_retry_does_not_loop_or_fallback() {
    within(async {
        let fixture = overflow_fixture(
            OverflowProjectionBehavior::Compacted,
            true,
            OverflowProgress::Text,
        );
        let harness = start_overflow_recovery_harness(&fixture).await;
        let session = harness.create_session().await;

        let result = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("overflow-twice"),
                "run the lookup then answer".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("turn result");

        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Failed);
        assert!(
            result
                .outcome
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("simulated context overflow"),
            "unexpected error: {:?}",
            result.outcome.turn.error
        );
        assert_eq!(fixture.provider.call_count(), 3);
        assert_eq!(fixture.manager.overflow_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.manager.before_calls.load(Ordering::SeqCst), 2);
        assert_eq!(fixture.fallback.call_count(), 0);
        assert_eq!(fixture.executor.batches().len(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn context_overflow_invalid_projection_is_rejected_before_retry() {
    within(async {
        let fixture = overflow_fixture(
            OverflowProjectionBehavior::DuplicateMessageId,
            false,
            OverflowProgress::Thinking,
        );
        let harness = start_overflow_recovery_harness(&fixture).await;
        let session = harness.create_session().await;

        let result = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("overflow-invalid-projection"),
                "run the lookup then answer".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("turn result");

        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Failed);
        assert!(
            result
                .outcome
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("duplicate message ID"),
            "unexpected error: {:?}",
            result.outcome.turn.error
        );
        assert_eq!(fixture.manager.overflow_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.provider.call_count(), 2);
        assert_eq!(fixture.fallback.call_count(), 0);
        assert_eq!(fixture.executor.batches().len(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn context_overflow_without_context_manager_preserves_bounded_fallback() {
    within(async {
        let fixture = overflow_fixture(
            OverflowProjectionBehavior::Compacted,
            false,
            OverflowProgress::PartialToolFragment,
        );
        let harness = start_overflow_recovery_harness_with(&fixture, 0, false).await;
        let session = harness.create_session().await;

        let result = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("overflow-absent-manager"),
                "run the lookup then answer".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("turn result");

        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Completed);
        assert_eq!(
            result.outcome.turn.final_content.as_deref(),
            Some("fallback:run the lookup then answer")
        );
        assert_eq!(fixture.provider.call_count(), 2);
        assert_eq!(fixture.fallback.call_count(), 1);
        assert_eq!(fixture.manager.overflow_calls.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.executor.batches().len(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn context_overflow_with_unavailable_projection_uses_bounded_retry_and_fallback() {
    within(async {
        let script: Arc<dyn Fn(usize) -> OverflowProviderCall + Send + Sync> =
            Arc::new(|index| match index {
                0 => OverflowProviderCall::Respond(common::tool_response(
                    "checking before overflow",
                    vec![common::tool_call("overflow-tool-call", "lookup", &[])],
                )),
                1 | 2 => OverflowProviderCall::Overflow(OverflowProgress::PartialToolFragment),
                _ => OverflowProviderCall::Respond(common::text_response("unexpected extra call")),
            });
        let fixture =
            overflow_fixture_with_script(OverflowProjectionBehavior::Unavailable, script);
        let harness = start_overflow_recovery_harness_with(&fixture, 1, true).await;
        let session = harness.create_session().await;

        let result = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("overflow-unavailable-projection"),
                "run the lookup then answer".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("turn result");

        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Completed);
        assert_eq!(
            result.outcome.turn.final_content.as_deref(),
            Some("fallback:run the lookup then answer")
        );
        // Initial attempt plus max_retries=1 on the primary, then one bounded fallback candidate.
        assert_eq!(fixture.provider.call_count(), 3);
        assert_eq!(fixture.fallback.call_count(), 1);
        assert_eq!(fixture.manager.overflow_calls.load(Ordering::SeqCst), 2);
        assert_eq!(fixture.executor.batches().len(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn context_overflow_with_unavailable_projection_preserves_progress_without_retry() {
    within(async {
        let fixture = overflow_fixture(
            OverflowProjectionBehavior::Unavailable,
            false,
            OverflowProgress::Text,
        );
        let harness = start_overflow_recovery_harness_with(&fixture, 1, true).await;
        let mut text_chunks = harness.subscribe(&topics::LLM_RESPONSE_CHUNK);
        let session = harness.create_session().await;

        let result = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("overflow-unavailable-progress"),
                "run the lookup then answer".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("turn result");

        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Failed);
        assert!(
            result
                .outcome
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("simulated context overflow"),
            "unexpected error: {:?}",
            result.outcome.turn.error
        );
        let mut observed = None;
        for _ in 0..4 {
            let chunk = text_chunks.recv().await.expect("streamed text chunk");
            if chunk.payload.delta == "partial visible answer" {
                observed = Some(chunk.payload.delta.clone());
                break;
            }
        }
        assert_eq!(observed.as_deref(), Some("partial visible answer"));
        assert_eq!(fixture.provider.call_count(), 2);
        assert_eq!(fixture.fallback.call_count(), 0);
        assert_eq!(fixture.manager.overflow_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.manager.before_calls.load(Ordering::SeqCst), 2);
        assert_eq!(fixture.executor.batches().len(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn context_overflow_ok_none_does_not_consume_recovery_budget() {
    within(async {
        let script: Arc<dyn Fn(usize) -> OverflowProviderCall + Send + Sync> =
            Arc::new(|index| match index {
                0 => OverflowProviderCall::Respond(common::tool_response(
                    "checking before overflow",
                    vec![common::tool_call("overflow-tool-call", "lookup", &[])],
                )),
                1 | 2 => OverflowProviderCall::Overflow(OverflowProgress::PartialToolFragment),
                3 => OverflowProviderCall::Respond(common::text_response("recovered answer")),
                _ => OverflowProviderCall::Respond(common::text_response("unexpected extra call")),
            });
        let fixture = overflow_fixture_with_script(
            OverflowProjectionBehavior::UnavailableOnce,
            script,
        );
        let harness = start_overflow_recovery_harness_with(&fixture, 1, true).await;
        let session = harness.create_session().await;

        let result = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("overflow-none-budget"),
                "run the lookup then answer".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("turn result");

        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Completed);
        assert_eq!(
            result.outcome.turn.final_content.as_deref(),
            Some("recovered answer")
        );
        assert_eq!(fixture.provider.call_count(), 4);
        assert_eq!(fixture.fallback.call_count(), 0);
        assert_eq!(fixture.manager.overflow_calls.load(Ordering::SeqCst), 2);
        assert_eq!(&*fixture.manager.overflow_history_lens.lock().unwrap(), &[3]);
        assert_eq!(fixture.executor.batches().len(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn context_overflow_recovery_budget_survives_prior_retry_without_tool_replay() {
    within(async {
        let script: Arc<dyn Fn(usize) -> OverflowProviderCall + Send + Sync> =
            Arc::new(|index| match index {
                0 => OverflowProviderCall::Respond(common::tool_response(
                    "checking before overflow",
                    vec![common::tool_call("overflow-tool-call", "lookup", &[])],
                )),
                _ => OverflowProviderCall::Overflow(OverflowProgress::PartialToolFragment),
            });
        let fixture =
            overflow_fixture_with_script(OverflowProjectionBehavior::UnavailableOnce, script);
        let harness = start_overflow_recovery_harness_with(&fixture, 1, true).await;
        let session = harness.create_session().await;

        let result = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("overflow-retry-budget"),
                "run the lookup then answer".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("turn result");

        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Failed);
        assert_eq!(fixture.provider.call_count(), 4);
        assert_eq!(fixture.fallback.call_count(), 0);
        assert_eq!(fixture.manager.overflow_calls.load(Ordering::SeqCst), 2);
        assert_eq!(&*fixture.manager.overflow_history_lens.lock().unwrap(), &[3]);
        assert_eq!(
            fixture.executor.batches()[0].calls,
            vec![common::tool_call("overflow-tool-call", "lookup", &[])]
        );
        assert_eq!(fixture.executor.batches().len(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn context_overflow_manager_error_is_terminal() {
    within(async {
        let fixture = overflow_fixture(
            OverflowProjectionBehavior::Error,
            false,
            OverflowProgress::PartialToolFragment,
        );
        let harness = start_overflow_recovery_harness_with(&fixture, 1, true).await;
        let session = harness.create_session().await;

        let result = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("overflow-manager-error"),
                "run the lookup then answer".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("turn result");

        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Failed);
        assert!(
            result
                .outcome
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("simulated overflow manager error"),
            "unexpected error: {:?}",
            result.outcome.turn.error
        );
        assert_eq!(fixture.provider.call_count(), 2);
        assert_eq!(fixture.fallback.call_count(), 0);
        assert_eq!(fixture.manager.overflow_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.executor.batches().len(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn context_overflow_manager_cancellation_is_terminal() {
    within(async {
        let fixture = overflow_fixture(
            OverflowProjectionBehavior::Cancelled,
            false,
            OverflowProgress::PartialToolFragment,
        );
        let harness = start_overflow_recovery_harness_with(&fixture, 1, true).await;
        let session = harness.create_session().await;

        let result = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("overflow-manager-cancelled"),
                "run the lookup then answer".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("turn result");

        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Cancelled);
        assert_eq!(fixture.provider.call_count(), 2);
        assert_eq!(fixture.fallback.call_count(), 0);
        assert_eq!(fixture.manager.overflow_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.executor.batches().len(), 1);
        harness.stop().await;
    })
    .await;
}

// Spec: PROTO-API-14, AGT-API-04: cancellation drops a stalled manager callback, awaits only
// its admitted save, preserves settlement failures, and never continues dispatch.

const SAVE_SETTLEMENT_NAMESPACE: &str = "settlement/test";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SaveCancelStage {
    BeforeDispatch,
    BeforeDispatchReturnCancelled,
    BeforeDispatchReject,
    BeforeDispatchInvalidProjection,
    AfterResponse,
    AfterResponseStatus,
    OnOverflow,
}

struct CallbackDropSignal(Gate);

impl Drop for CallbackDropSignal {
    fn drop(&mut self) {
        self.0.open();
    }
}

struct SaveCancelManager {
    stage: SaveCancelStage,
    save_once: bool,
    blob: rcode_protocol::AgentBlob,
    dropped: Gate,
    before_calls: AtomicUsize,
    after_calls: AtomicUsize,
    overflow_calls: AtomicUsize,
    status_calls: AtomicUsize,
}

impl SaveCancelManager {
    fn new(stage: SaveCancelStage) -> Self {
        Self {
            stage,
            save_once: false,
            blob: rcode_protocol::AgentBlob {
                version: 1,
                revision: 1,
                payload: b"save-settlement-state".to_vec(),
            },
            dropped: Gate::new(),
            before_calls: AtomicUsize::new(0),
            after_calls: AtomicUsize::new(0),
            overflow_calls: AtomicUsize::new(0),
            status_calls: AtomicUsize::new(0),
        }
    }

    fn save_once(mut self) -> Self {
        self.save_once = true;
        self
    }
}

#[async_trait::async_trait]
impl rcode_protocol::ContextManager for SaveCancelManager {
    fn normalize_images(
        &self,
        _images: &[rcode_protocol::ImageInput],
    ) -> CoreResult<Vec<rcode_protocol::ImageAttachment>> {
        Ok(Vec::new())
    }

    async fn status(
        &self,
        execution: &dyn rcode_protocol::ContextExecution,
    ) -> CoreResult<rcode_protocol::ContextStatus> {
        self.status_calls.fetch_add(1, Ordering::SeqCst);
        if self.stage == SaveCancelStage::AfterResponseStatus {
            let _drop = CallbackDropSignal(self.dropped.clone());
            execution
                .save_agent_blob(SAVE_SETTLEMENT_NAMESPACE, None, self.blob.clone())
                .await?;
        }
        Ok(rcode_protocol::ContextStatus::default())
    }

    async fn before_dispatch(
        &self,
        execution: &dyn rcode_protocol::ContextExecution,
        request: &LlmRequest,
        _target: &rcode_protocol::ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<rcode_protocol::ContextProjection> {
        let call = self.before_calls.fetch_add(1, Ordering::SeqCst);
        let projection = rcode_protocol::ContextProjection {
            messages: request.messages.clone(),
            native: None,
        };
        match self.stage {
            SaveCancelStage::BeforeDispatch if !self.save_once || call == 0 => {
                let _drop = CallbackDropSignal(self.dropped.clone());
                execution
                    .save_agent_blob(SAVE_SETTLEMENT_NAMESPACE, None, self.blob.clone())
                    .await?;
                Ok(projection)
            }
            SaveCancelStage::BeforeDispatchReturnCancelled => {
                let _drop = CallbackDropSignal(self.dropped.clone());
                tokio::select! {
                    biased;
                    _ = execution.save_agent_blob(SAVE_SETTLEMENT_NAMESPACE, None, self.blob.clone()) => {}
                    _ = tokio::task::yield_now() => {}
                }
                Err(CoreError::Cancelled)
            }
            SaveCancelStage::BeforeDispatchReject => Err(CoreError::Config(
                "simulated before_dispatch replay rejection".to_string(),
            )),
            SaveCancelStage::BeforeDispatchInvalidProjection => {
                let mut messages = request.messages.clone();
                let mut duplicate = DialogMessage::user("duplicate before-dispatch projection entry", 2);
                duplicate.id = messages.first().and_then(|message| message.id.clone());
                messages.push(duplicate);
                Ok(rcode_protocol::ContextProjection {
                    messages,
                    native: None,
                })
            }
            _ => Ok(projection),
        }
    }

    async fn after_response(
        &self,
        execution: &dyn rcode_protocol::ContextExecution,
        _target: &rcode_protocol::ModelSpec,
        _effective_window: Option<u64>,
        _response: &LlmResponse,
    ) -> CoreResult<()> {
        self.after_calls.fetch_add(1, Ordering::SeqCst);
        if self.stage == SaveCancelStage::AfterResponse {
            let _drop = CallbackDropSignal(self.dropped.clone());
            execution
                .save_agent_blob(SAVE_SETTLEMENT_NAMESPACE, None, self.blob.clone())
                .await?;
        }
        Ok(())
    }

    async fn on_overflow(
        &self,
        execution: &dyn rcode_protocol::ContextExecution,
        request: &LlmRequest,
        _target: &rcode_protocol::ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<Option<rcode_protocol::ContextProjection>> {
        self.overflow_calls.fetch_add(1, Ordering::SeqCst);
        if self.stage == SaveCancelStage::OnOverflow {
            let _drop = CallbackDropSignal(self.dropped.clone());
            execution
                .save_agent_blob(SAVE_SETTLEMENT_NAMESPACE, None, self.blob.clone())
                .await?;
            return Ok(Some(rcode_protocol::ContextProjection {
                messages: request.messages.clone(),
                native: None,
            }));
        }
        Ok(None)
    }
}

struct GatedBlobState {
    blobs: Mutex<std::collections::HashMap<(AgentId, String), rcode_protocol::AgentBlob>>,
    save_entered: Gate,
    save_release: Gate,
    save_error: Mutex<Option<String>>,
    save_calls: AtomicUsize,
}

struct GatedBlobStore {
    inner: Arc<MemoryStore>,
    state: Arc<GatedBlobState>,
}

impl GatedBlobStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryStore::new(),
            state: Arc::new(GatedBlobState {
                blobs: Mutex::new(std::collections::HashMap::new()),
                save_entered: Gate::new(),
                save_release: Gate::new(),
                save_error: Mutex::new(None),
                save_calls: AtomicUsize::new(0),
            }),
        })
    }

    fn save_entered(&self) -> Gate {
        self.state.save_entered.clone()
    }

    fn release_saves(&self) {
        self.state.save_release.open();
    }

    fn fail_saves(&self, message: &str) {
        *self.state.save_error.lock().unwrap() = Some(message.to_string());
    }

    fn blob(&self, agent_id: &AgentId, namespace: &str) -> Option<rcode_protocol::AgentBlob> {
        self.state
            .blobs
            .lock()
            .unwrap()
            .get(&(agent_id.clone(), namespace.to_string()))
            .cloned()
    }

    fn save_calls(&self) -> usize {
        self.state.save_calls.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl SessionStore for GatedBlobStore {
    async fn create_session(&self, meta: rcode_protocol::SessionMeta) -> CoreResult<()> {
        self.inner.create_session(meta).await
    }

    async fn list_sessions(&self) -> CoreResult<Vec<rcode_protocol::SessionMeta>> {
        self.inner.list_sessions().await
    }

    async fn load_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<rcode_protocol::SessionMeta> {
        self.inner.load_session(session_id).await
    }

    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: std::collections::BTreeMap<String, Option<String>>,
    ) -> CoreResult<rcode_protocol::SessionMeta> {
        self.inner.update_session_metadata(session_id, metadata).await
    }

    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: rcode_protocol::SessionModelPatch,
    ) -> CoreResult<rcode_protocol::StoreModelPatchOutcome> {
        self.inner.patch_session_model(session_id, patch).await
    }

    async fn initialize_session_settings(
        &self,
        session_id: &SessionId,
        initializer: &dyn rcode_protocol::SessionSettingsInitializer,
    ) -> CoreResult<rcode_protocol::StoreModelPatchOutcome> {
        self.inner
            .initialize_session_settings(session_id, initializer)
            .await
    }

    async fn delete_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<rcode_protocol::StoreDeleteOutcome> {
        self.inner.delete_session(session_id).await
    }

    async fn lease_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Arc<dyn rcode_protocol::SessionLease>> {
        let inner = self.inner.lease_session(session_id).await?;
        Ok(Arc::new(GatedBlobLease {
            inner,
            state: Arc::clone(&self.state),
        }))
    }
}

struct GatedBlobLease {
    inner: Arc<dyn rcode_protocol::SessionLease>,
    state: Arc<GatedBlobState>,
}

fn blob_store_error(message: String) -> CoreError {
    CoreError::External {
        extension: "blob-settlement-test".to_string(),
        message,
    }
}

#[async_trait::async_trait]
impl rcode_protocol::SessionLease for GatedBlobLease {
    fn session_id(&self) -> &SessionId {
        self.inner.session_id()
    }

    async fn load_agent_blob(
        &self,
        agent_id: &AgentId,
        namespace: &str,
    ) -> CoreResult<Option<rcode_protocol::AgentBlob>> {
        Ok(self
            .state
            .blobs
            .lock()
            .unwrap()
            .get(&(agent_id.clone(), namespace.to_string()))
            .cloned())
    }

    async fn save_agent_blob(
        &self,
        agent_id: &AgentId,
        namespace: &str,
        expected_revision: Option<u64>,
        blob: &rcode_protocol::AgentBlob,
    ) -> CoreResult<bool> {
        self.state.save_calls.fetch_add(1, Ordering::SeqCst);
        self.state.save_entered.open();
        self.state.save_release.wait().await;
        if let Some(message) = self.state.save_error.lock().unwrap().clone() {
            return Err(blob_store_error(message));
        }
        let mut blobs = self.state.blobs.lock().unwrap();
        let key = (agent_id.clone(), namespace.to_string());
        let current = blobs.get(&key);
        if current.map(|value| value.revision) != expected_revision {
            return Err(blob_store_error("agent blob revision conflict".to_string()));
        }
        let next = match expected_revision {
            None => 1,
            Some(revision) => revision
                .checked_add(1)
                .ok_or_else(|| blob_store_error("agent blob revision overflow".to_string()))?,
        };
        if blob.revision != next {
            return Err(blob_store_error("invalid agent blob revision".to_string()));
        }
        blobs.insert(key, blob.clone());
        Ok(true)
    }

    async fn data_get(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
        key: &str,
    ) -> CoreResult<Option<rcode_protocol::DataEntry>> {
        self.inner.data_get(owner, namespace, key).await
    }

    async fn data_contains(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
        key: &str,
    ) -> CoreResult<bool> {
        self.inner.data_contains(owner, namespace, key).await
    }

    async fn data_keys(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
    ) -> CoreResult<Vec<String>> {
        self.inner.data_keys(owner, namespace).await
    }

    async fn data_set(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
        key: &str,
        expectation: rcode_protocol::DataExpectation,
        value: serde_json::Value,
    ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        self.inner
            .data_set(owner, namespace, key, expectation, value)
            .await
    }

    async fn data_remove(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
        key: &str,
        expectation: rcode_protocol::DataExpectation,
    ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        self.inner
            .data_remove(owner, namespace, key, expectation)
            .await
    }

    async fn data_clear(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
    ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        self.inner.data_clear(owner, namespace).await
    }

    async fn route_metadata(&self) -> CoreResult<rcode_protocol::SessionMeta> {
        self.inner.route_metadata().await
    }

    async fn append_message(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<()> {
        self.inner.append_message(agent_id, message).await
    }

    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        self.inner.load_messages(agent_id).await
    }

    async fn fork_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()> {
        self.inner.fork_messages(source_agent, target_agent).await
    }

    async fn load_prompt_cache(
        &self,
        agent_id: &AgentId,
    ) -> CoreResult<Vec<rcode_protocol::SessionPromptCache>> {
        self.inner.load_prompt_cache(agent_id).await
    }

    async fn store_prompt_cache(
        &self,
        agent_id: &AgentId,
        records: &[rcode_protocol::SessionPromptCache],
    ) -> CoreResult<bool> {
        self.inner.store_prompt_cache(agent_id, records).await
    }

    async fn release(&self) -> CoreResult<()> {
        self.inner.release().await
    }
}

async fn run_save_settlement_cancellation(stage: SaveCancelStage, settlement_fails: bool) {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "settle-primary".to_string(),
            default_model: "model".to_string(),
            fallback_models: vec!["settle-fallback/model:default".to_string()],
            max_retries: 1,
            stream_responses: true,
            ..AgentRuntimeConfig::default()
        };
        let provider = OverflowStreamProvider::new(
            "settle-primary",
            Arc::new(move |index| match (stage, index) {
                (SaveCancelStage::OnOverflow, 0) => OverflowProviderCall::Overflow(
                    OverflowProgress::PartialToolFragment,
                ),
                (SaveCancelStage::AfterResponse | SaveCancelStage::AfterResponseStatus, 0) => {
                    OverflowProviderCall::Respond(common::tool_response(
                        "calling tool before callback",
                        vec![common::tool_call("settle-call", "lookup", &[])],
                    ))
                }
                _ => OverflowProviderCall::Respond(common::text_response(
                    "unexpected continued dispatch",
                )),
            }),
        );
        let fallback = FakeProvider::new("settle-fallback", text_responder("fallback:"));
        let manager = Arc::new(SaveCancelManager::new(stage));
        let store = GatedBlobStore::new();
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move { Ok(common::ok_results(&calls)) })
            },
        ));
        let provider_service: Arc<dyn LlmProvider> = provider.clone();
        let fallback_service = as_provider(fallback.clone());
        let manager_service: Arc<dyn rcode_protocol::ContextManager> = manager.clone();
        let store_service: Arc<dyn SessionStore> = store.clone();
        let executor_service = as_executor(executor.clone());
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(provider_service);
            providers.declare_provider(fallback_service);
            root.register_service::<dyn rcode_protocol::ContextManager>(manager_service)
                .unwrap();
            root.register_service::<dyn SessionStore>(store_service).unwrap();
            root.register_service::<dyn ToolExecutor>(executor_service).unwrap();
        })
        .await;
        let session = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let turn_id = TurnId::new(format!("save-cancel-{stage:?}"));
        let spawned_turn_id = turn_id.clone();
        let controller = Arc::clone(&harness.controller);
        let session_id = session.session_id.clone();
        let turn_task = tokio::spawn(async move {
            controller
                .submit_turn_and_wait(
                    common::operation_context(),
                    &session_id,
                    spawned_turn_id,
                    "settle admitted save on cancellation".to_string(),
                    Vec::new(),
                    "test".to_string(),
                    None,
                )
                .await
        });

        store.save_entered().wait().await;
        let scope_cancelled = stage != SaveCancelStage::BeforeDispatchReturnCancelled;
        if scope_cancelled {
            let accepted = harness
                .controller
                .cancel_turn(
                    common::operation_context(),
                    &session.session_id,
                    Some(&turn_id),
                )
                .await
                .expect("cancel turn")
                .outcome
                .accepted;
            assert!(accepted, "active turn cancellation must be accepted");
        }
        manager.dropped.wait().await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(
            !turn_task.is_finished(),
            "turn completed before the admitted save settled"
        );
        assert!(store.blob(&agent_id, SAVE_SETTLEMENT_NAMESPACE).is_none());
        assert_eq!(store.save_calls(), 1);

        if settlement_fails {
            store.fail_saves("simulated admitted save failure");
        }
        store.release_saves();
        let outcome = turn_task
            .await
            .expect("turn task")
            .expect("turn result")
            .outcome.turn;
        if settlement_fails {
            assert_eq!(
                outcome.status,
                TurnCompletionStatus::Failed,
                "settlement failure must be terminal: {:?}",
                outcome
            );
            assert!(
                outcome
                    .error
                    .as_deref()
                    .unwrap_or_default()
                    .contains("simulated admitted save failure"),
                "settlement error was not preserved: {:?}",
                outcome.error
            );
            assert!(store.blob(&agent_id, SAVE_SETTLEMENT_NAMESPACE).is_none());
        } else {
            assert_eq!(outcome.status, TurnCompletionStatus::Cancelled);
            assert_eq!(
                store.blob(&agent_id, SAVE_SETTLEMENT_NAMESPACE),
                Some(manager.blob.clone())
            );
        }

        let expected_provider_calls = match stage {
            SaveCancelStage::BeforeDispatch | SaveCancelStage::BeforeDispatchReturnCancelled => 0,
            _ => 1,
        };
        assert_eq!(provider.call_count(), expected_provider_calls);
        assert_eq!(fallback.call_count(), 0);
        assert!(executor.batches().is_empty());
        match stage {
            SaveCancelStage::BeforeDispatch
            | SaveCancelStage::BeforeDispatchReturnCancelled
            | SaveCancelStage::BeforeDispatchReject
            | SaveCancelStage::BeforeDispatchInvalidProjection => {
                assert_eq!(manager.before_calls.load(Ordering::SeqCst), 1);
                assert_eq!(manager.after_calls.load(Ordering::SeqCst), 0);
                assert_eq!(manager.overflow_calls.load(Ordering::SeqCst), 0);
                assert_eq!(manager.status_calls.load(Ordering::SeqCst), 0);
            }
            SaveCancelStage::OnOverflow => {
                assert_eq!(manager.before_calls.load(Ordering::SeqCst), 1);
                assert_eq!(manager.after_calls.load(Ordering::SeqCst), 0);
                assert_eq!(manager.overflow_calls.load(Ordering::SeqCst), 1);
                assert_eq!(manager.status_calls.load(Ordering::SeqCst), 0);
            }
            SaveCancelStage::AfterResponse => {
                assert_eq!(manager.before_calls.load(Ordering::SeqCst), 1);
                assert_eq!(manager.after_calls.load(Ordering::SeqCst), 1);
                assert_eq!(manager.overflow_calls.load(Ordering::SeqCst), 0);
                assert_eq!(manager.status_calls.load(Ordering::SeqCst), 0);
            }
            SaveCancelStage::AfterResponseStatus => {
                assert_eq!(manager.before_calls.load(Ordering::SeqCst), 1);
                assert_eq!(manager.after_calls.load(Ordering::SeqCst), 1);
                assert_eq!(manager.overflow_calls.load(Ordering::SeqCst), 0);
                assert_eq!(manager.status_calls.load(Ordering::SeqCst), 1);
            }
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn context_manager_before_dispatch_cancellation_settles_admitted_save() {
    run_save_settlement_cancellation(SaveCancelStage::BeforeDispatch, false).await;
}

#[tokio::test]
async fn context_manager_before_dispatch_settlement_failure_is_terminal() {
    run_save_settlement_cancellation(SaveCancelStage::BeforeDispatch, true).await;
}

#[tokio::test]
async fn context_manager_on_overflow_cancellation_settles_admitted_save() {
    run_save_settlement_cancellation(SaveCancelStage::OnOverflow, false).await;
}

#[tokio::test]
async fn context_manager_on_overflow_settlement_failure_is_terminal() {
    run_save_settlement_cancellation(SaveCancelStage::OnOverflow, true).await;
}

#[tokio::test]
async fn context_manager_after_response_cancellation_settles_admitted_save() {
    run_save_settlement_cancellation(SaveCancelStage::AfterResponse, false).await;
}

#[tokio::test]
async fn context_manager_after_response_settlement_failure_is_terminal() {
    run_save_settlement_cancellation(SaveCancelStage::AfterResponse, true).await;
}

#[tokio::test]
async fn context_manager_status_cancellation_settles_admitted_save() {
    run_save_settlement_cancellation(SaveCancelStage::AfterResponseStatus, false).await;
}

#[tokio::test]
async fn context_manager_returned_cancellation_settles_admitted_save() {
    run_save_settlement_cancellation(SaveCancelStage::BeforeDispatchReturnCancelled, false).await;
}

async fn run_before_dispatch_rejection(stage: SaveCancelStage, expected_error: &str) {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "settle-primary".to_string(),
            default_model: "model".to_string(),
            fallback_models: vec!["settle-fallback/model:default".to_string()],
            stream_responses: true,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             _request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async move { Ok(common::text_response("unexpected primary dispatch")) })
            },
        );
        let provider = FakeProvider::new("settle-primary", responder);
        let fallback = FakeProvider::new("settle-fallback", text_responder("fallback:"));
        let manager = Arc::new(SaveCancelManager::new(stage));
        let provider_service = as_provider(provider.clone());
        let fallback_service = as_provider(fallback.clone());
        let manager_service: Arc<dyn rcode_protocol::ContextManager> = manager.clone();
        let store_service = as_store(MemoryStore::new());
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(provider_service);
            providers.declare_provider(fallback_service);
            root.register_service::<dyn rcode_protocol::ContextManager>(manager_service)
                .unwrap();
            root.register_service::<dyn SessionStore>(store_service).unwrap();
        })
        .await;
        let session = harness.create_session().await;
        let outcome = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new(format!("before-dispatch-reject-{stage:?}")),
                "run rejected projection".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("turn result")
            .outcome.turn;
        assert_eq!(outcome.status, TurnCompletionStatus::Failed);
        assert!(
            outcome
                .error
                .as_deref()
                .unwrap_or_default()
                .contains(expected_error),
            "unexpected error: {:?}",
            outcome.error
        );
        assert_eq!(provider.call_count(), 0);
        assert_eq!(fallback.call_count(), 0);
        assert_eq!(manager.before_calls.load(Ordering::SeqCst), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn context_manager_before_dispatch_rejection_fails_terminal_without_fallback() {
    run_before_dispatch_rejection(
        SaveCancelStage::BeforeDispatchReject,
        "simulated before_dispatch replay rejection",
    )
    .await;
}

#[tokio::test]
async fn context_manager_before_dispatch_invalid_projection_fails_terminal_without_fallback() {
    run_before_dispatch_rejection(
        SaveCancelStage::BeforeDispatchInvalidProjection,
        "duplicate message ID",
    )
    .await;
}

#[tokio::test]
async fn context_manager_before_dispatch_injection_timeout_settles_admitted_save_before_continuing() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "settle-primary".to_string(),
            default_model: "model".to_string(),
            stream_responses: true,
            ..AgentRuntimeConfig::default()
        };
        let provider = OverflowStreamProvider::new(
            "settle-primary",
            Arc::new(|_index| {
                OverflowProviderCall::Respond(common::text_response("continued after settlement"))
            }),
        );
        let manager = Arc::new(
            SaveCancelManager::new(SaveCancelStage::BeforeDispatch).save_once(),
        );
        let store = GatedBlobStore::new();
        let provider_service: Arc<dyn LlmProvider> = provider.clone();
        let manager_service: Arc<dyn rcode_protocol::ContextManager> = manager.clone();
        let store_service: Arc<dyn SessionStore> = store.clone();
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(provider_service);
            root.register_service::<dyn rcode_protocol::ContextManager>(manager_service)
                .unwrap();
            root.register_service::<dyn SessionStore>(store_service).unwrap();
        })
        .await;
        let session = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let turn_id = TurnId::new("save-injection-timeout");
        let spawned_turn_id = turn_id.clone();
        let controller = Arc::clone(&harness.controller);
        let session_id = session.session_id.clone();
        let turn_task = tokio::spawn(async move {
            controller
                .submit_turn_and_wait(
                    common::operation_context(),
                    &session_id,
                    spawned_turn_id,
                    "hold admitted save across injection timeout".to_string(),
                    Vec::new(),
                    "test".to_string(),
                    None,
                )
                .await
        });

        store.save_entered().wait().await;
        let target = loop {
            let targets = harness
                .controller
                .list_injection_targets(&session.session_id)
                .await
                .expect("list injection targets");
            if let Some(target) = targets
                .into_iter()
                .find(|target| target.agent_id == agent_id)
            {
                break target;
            }
            tokio::task::yield_now().await;
        };
        harness
            .controller
            .enqueue_injection(
                common::operation_context(),
                &target,
                rcode_protocol::InjectionRequest {
                    role: rcode_protocol::InjectionRole::User,
                    content: "injected-after-settlement".to_string(),
                    timeout_ms: Some(0),
                },
            )
            .await
            .expect("enqueue immediate injection")
            .outcome;
        manager.dropped.wait().await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(
            !turn_task.is_finished(),
            "turn continued before the admitted save settled after injection timeout"
        );
        assert_eq!(provider.call_count(), 0);
        assert_eq!(store.save_calls(), 1);
        assert!(store.blob(&agent_id, SAVE_SETTLEMENT_NAMESPACE).is_none());

        store.release_saves();
        let outcome = turn_task
            .await
            .expect("turn task")
            .expect("turn result")
            .outcome.turn;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(
            outcome.final_content.as_deref(),
            Some("continued after settlement")
        );
        assert_eq!(provider.call_count(), 1);
        assert!(provider.request(0).messages.iter().any(|message| {
            message.content == "injected-after-settlement"
        }));
        assert_eq!(
            store.blob(&agent_id, SAVE_SETTLEMENT_NAMESPACE),
            Some(manager.blob.clone())
        );
        assert_eq!(manager.before_calls.load(Ordering::SeqCst), 2);
        assert_eq!(store.save_calls(), 1);
        harness.stop().await;
    })
    .await;
}

fn disk_store_error(message: String) -> CoreError {
    CoreError::External {
        extension: "disk-session-store".to_string(),
        message,
    }
}

fn persist_test_json<T: serde::Serialize>(path: &std::path::Path, value: &T) -> CoreResult<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| disk_store_error(error.to_string()))?;
    }
    let bytes =
        serde_json::to_vec(value).map_err(|error| disk_store_error(error.to_string()))?;
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, bytes).map_err(|error| disk_store_error(error.to_string()))?;
    std::fs::rename(&tmp, path).map_err(|error| disk_store_error(error.to_string()))
}

/// Local file-backed SessionStore wrapper over MemoryStore so accepted histories can be
/// persisted, closed, reopened from disk, and forked without adding dev-dependencies.
struct DiskSessionStore {
    inner: Arc<MemoryStore>,
    dir: PathBuf,
}

impl DiskSessionStore {
    fn session_dir(&self, session_id: &SessionId) -> PathBuf {
        self.dir.join(&session_id.0)
    }

    async fn persist_meta(&self, session_id: &SessionId) -> CoreResult<()> {
        let meta = self.inner.load_session(session_id).await?;
        persist_test_json(&self.session_dir(session_id).join("meta.json"), &meta)
    }

    async fn open(dir: PathBuf) -> CoreResult<Arc<Self>> {
        std::fs::create_dir_all(&dir).map_err(|error| disk_store_error(error.to_string()))?;
        let inner = MemoryStore::new();
        let entries =
            std::fs::read_dir(&dir).map_err(|error| disk_store_error(error.to_string()))?;
        for entry in entries {
            let session_dir = entry
                .map_err(|error| disk_store_error(error.to_string()))?
                .path();
            if !session_dir.is_dir() {
                continue;
            }
            let meta_bytes = std::fs::read(session_dir.join("meta.json"))
                .map_err(|error| disk_store_error(error.to_string()))?;
            let meta: rcode_protocol::SessionMeta = serde_json::from_slice(&meta_bytes)
                .map_err(|error| disk_store_error(error.to_string()))?;
            inner.create_session(meta.clone()).await?;
            let history_dir = session_dir.join("history");
            if !history_dir.is_dir() {
                continue;
            }
            let lease = inner.lease_session(&meta.session_id).await?;
            for file in std::fs::read_dir(&history_dir)
                .map_err(|error| disk_store_error(error.to_string()))?
            {
                let path = file
                    .map_err(|error| disk_store_error(error.to_string()))?
                    .path();
                if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                    continue;
                }
                let agent_id = AgentId::new(
                    path.file_stem()
                        .and_then(|stem| stem.to_str())
                        .unwrap_or_default()
                        .to_string(),
                );
                let bytes =
                    std::fs::read(&path).map_err(|error| disk_store_error(error.to_string()))?;
                let messages: Vec<DialogMessage> = serde_json::from_slice(&bytes)
                    .map_err(|error| disk_store_error(error.to_string()))?;
                for message in messages {
                    lease.append_message(&agent_id, message).await?;
                }
            }
            lease.release().await?;
        }
        Ok(Arc::new(Self { inner, dir }))
    }
}

#[async_trait::async_trait]
impl SessionStore for DiskSessionStore {
    async fn create_session(&self, meta: rcode_protocol::SessionMeta) -> CoreResult<()> {
        self.inner.create_session(meta.clone()).await?;
        self.persist_meta(&meta.session_id).await
    }

    async fn list_sessions(&self) -> CoreResult<Vec<rcode_protocol::SessionMeta>> {
        self.inner.list_sessions().await
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<rcode_protocol::SessionMeta> {
        self.inner.load_session(session_id).await
    }

    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: std::collections::BTreeMap<String, Option<String>>,
    ) -> CoreResult<rcode_protocol::SessionMeta> {
        let meta = self.inner.update_session_metadata(session_id, metadata).await?;
        self.persist_meta(session_id).await?;
        Ok(meta)
    }

    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: rcode_protocol::SessionModelPatch,
    ) -> CoreResult<rcode_protocol::StoreModelPatchOutcome> {
        let outcome = self.inner.patch_session_model(session_id, patch).await?;
        self.persist_meta(session_id).await?;
        Ok(outcome)
    }

    async fn initialize_session_settings(
        &self,
        session_id: &SessionId,
        initializer: &dyn rcode_protocol::SessionSettingsInitializer,
    ) -> CoreResult<rcode_protocol::StoreModelPatchOutcome> {
        let outcome = self
            .inner
            .initialize_session_settings(session_id, initializer)
            .await?;
        self.persist_meta(session_id).await?;
        Ok(outcome)
    }

    async fn delete_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<rcode_protocol::StoreDeleteOutcome> {
        let outcome = self.inner.delete_session(session_id).await?;
        let _ = std::fs::remove_dir_all(self.session_dir(session_id));
        Ok(outcome)
    }

    async fn lease_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Arc<dyn rcode_protocol::SessionLease>> {
        let inner = self.inner.lease_session(session_id).await?;
        Ok(Arc::new(DiskSessionLease {
            inner,
            session_id: session_id.clone(),
            session_dir: self.session_dir(session_id),
        }))
    }
}

struct DiskSessionLease {
    inner: Arc<dyn rcode_protocol::SessionLease>,
    session_id: SessionId,
    session_dir: PathBuf,
}

impl DiskSessionLease {
    async fn persist_agent(&self, agent_id: &AgentId) -> CoreResult<()> {
        let messages = self.inner.load_messages(agent_id).await?;
        persist_test_json(
            &self
                .session_dir
                .join("history")
                .join(format!("{}.json", agent_id.0)),
            &messages,
        )
    }
}

#[async_trait::async_trait]
impl rcode_protocol::SessionLease for DiskSessionLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn load_agent_blob(
        &self,
        agent_id: &AgentId,
        namespace: &str,
    ) -> CoreResult<Option<rcode_protocol::AgentBlob>> {
        self.inner.load_agent_blob(agent_id, namespace).await
    }

    async fn save_agent_blob(
        &self,
        agent_id: &AgentId,
        namespace: &str,
        expected_revision: Option<u64>,
        blob: &rcode_protocol::AgentBlob,
    ) -> CoreResult<bool> {
        self.inner
            .save_agent_blob(agent_id, namespace, expected_revision, blob)
            .await
    }

    async fn data_get(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
        key: &str,
    ) -> CoreResult<Option<rcode_protocol::DataEntry>> {
        self.inner.data_get(owner, namespace, key).await
    }

    async fn data_contains(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
        key: &str,
    ) -> CoreResult<bool> {
        self.inner.data_contains(owner, namespace, key).await
    }

    async fn data_keys(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
    ) -> CoreResult<Vec<String>> {
        self.inner.data_keys(owner, namespace).await
    }

    async fn data_set(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
        key: &str,
        expectation: rcode_protocol::DataExpectation,
        value: serde_json::Value,
    ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        self.inner
            .data_set(owner, namespace, key, expectation, value)
            .await
    }

    async fn data_remove(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
        key: &str,
        expectation: rcode_protocol::DataExpectation,
    ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        self.inner
            .data_remove(owner, namespace, key, expectation)
            .await
    }

    async fn data_clear(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
    ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        self.inner.data_clear(owner, namespace).await
    }

    async fn route_metadata(&self) -> CoreResult<rcode_protocol::SessionMeta> {
        self.inner.route_metadata().await
    }

    async fn append_message(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<()> {
        self.inner.append_message(agent_id, message).await?;
        self.persist_agent(agent_id).await
    }

    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        self.inner.load_messages(agent_id).await
    }

    async fn fork_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()> {
        self.inner.fork_messages(source_agent, target_agent).await?;
        self.persist_agent(target_agent).await
    }

    async fn load_prompt_cache(
        &self,
        agent_id: &AgentId,
    ) -> CoreResult<Vec<rcode_protocol::SessionPromptCache>> {
        self.inner.load_prompt_cache(agent_id).await
    }

    async fn store_prompt_cache(
        &self,
        agent_id: &AgentId,
        records: &[rcode_protocol::SessionPromptCache],
    ) -> CoreResult<bool> {
        self.inner.store_prompt_cache(agent_id, records).await
    }

    async fn release(&self) -> CoreResult<()> {
        self.inner.release().await
    }
}

fn message_ids(messages: &[DialogMessage]) -> Vec<String> {
    let ids: Vec<String> = messages
        .iter()
        .map(|message| {
            let id = message.id.as_ref().expect("root message has a MessageId");
            assert!(!id.as_str().is_empty(), "MessageId must be nonempty");
            id.as_str().to_string()
        })
        .collect();
    let unique: std::collections::HashSet<&String> = ids.iter().collect();
    assert_eq!(unique.len(), ids.len(), "MessageIds must be distinct");
    ids
}

#[tokio::test]
async fn accepted_root_message_ids_survive_persisted_reopen_and_fork() {
    within(async {
        let dir = std::env::temp_dir().join(format!(
            "rcode-turns-message-ids-{}",
            uuid::Uuid::new_v4()
        ));
        let config = AgentRuntimeConfig {
            default_provider: "id-primary".to_string(),
            default_model: "model".to_string(),
            stream_responses: true,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             _request: LlmRequest,
             index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async move {
                    if index == 0 {
                        Ok(common::tool_response(
                            "using lookup",
                            vec![common::tool_call("id-call-1", "lookup", &[])],
                        ))
                    } else {
                        Ok(common::text_response("lookup complete"))
                    }
                })
            },
        );
        let provider = FakeProvider::new("id-primary", responder);
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move { Ok(common::ok_results(&calls)) })
            },
        ));
        let store = DiskSessionStore::open(dir.clone()).await.unwrap();
        let store_for_setup = store.clone();
        let provider_for_setup = provider.clone();
        let executor_for_setup = executor.clone();
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.register_service::<dyn SessionStore>(store_for_setup)
                .unwrap();
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                executor_for_setup,
            ))
            .unwrap();
        })
        .await;
        let session = harness.create_session().await;
        let result = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("ids-persisted"),
                "find the answer".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(result.outcome.turn.status, TurnCompletionStatus::Completed);
        assert_eq!(executor.batches().len(), 1);

        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let live_history = harness
            .controller
            .load_session_messages(&session.session_id)
            .await
            .unwrap();
        assert_eq!(live_history.len(), 4);
        let live_ids = message_ids(&live_history);
        harness
            .controller
            .close_session(
                common::operation_context(),
                &session.session_id,
                "reopen persisted message IDs".to_string(),
            )
            .await
            .expect("close session before reopen");
        harness.stop().await;

        let reopened = DiskSessionStore::open(dir.clone()).await.unwrap();
        let lease = reopened.lease_session(&session.session_id).await.unwrap();
        let source_history = lease.load_messages(&root_agent).await.unwrap();
        assert_eq!(source_history.len(), 4);
        assert_eq!(message_ids(&source_history), live_ids);
        let fork_agent = AgentId::new(format!("{}.agent-fork", session.session_id.0));
        lease.fork_messages(&root_agent, &fork_agent).await.unwrap();
        lease.release().await.unwrap();
        drop(lease);

        let reopened_again = DiskSessionStore::open(dir.clone()).await.unwrap();
        let lease = reopened_again.lease_session(&session.session_id).await.unwrap();
        let forked_history = lease.load_messages(&fork_agent).await.unwrap();
        assert_eq!(forked_history, source_history);
        assert_eq!(message_ids(&forked_history), live_ids);
        lease.release().await.unwrap();

        let _ = std::fs::remove_dir_all(dir);
    })
    .await;
}

// Spec: PROTO-API-14, AGT-API-04, CTX-ACC-06: real-lease identity projection traces,
// per-attempt fallback attribution, measured usage distinctions, and rejected projections.

#[derive(Clone, Copy, PartialEq, Eq)]
enum IdentityProjectionMode {
    Identity,
    DropFirstToolResult,
}

struct IdentityContextManager {
    mode: IdentityProjectionMode,
    normalize_calls: AtomicUsize,
    before_requests: Mutex<Vec<LlmRequest>>,
    canonical: Mutex<Vec<Vec<DialogMessage>>>,
    prior_traces: Mutex<Vec<Option<Arc<ContextDispatchTrace>>>>,
    staged: Mutex<Vec<Vec<ContextDecision>>>,
}

impl IdentityContextManager {
    fn new(mode: IdentityProjectionMode) -> Arc<Self> {
        Arc::new(Self {
            mode,
            normalize_calls: AtomicUsize::new(0),
            before_requests: Mutex::new(Vec::new()),
            canonical: Mutex::new(Vec::new()),
            prior_traces: Mutex::new(Vec::new()),
            staged: Mutex::new(Vec::new()),
        })
    }

    fn last_staged(&self) -> Vec<ContextDecision> {
        self.staged
            .lock()
            .unwrap()
            .last()
            .cloned()
            .unwrap_or_default()
    }
}

#[async_trait::async_trait]
impl ContextManager for IdentityContextManager {
    fn normalize_images(
        &self,
        images: &[rcode_protocol::ImageInput],
    ) -> CoreResult<Vec<rcode_protocol::ImageAttachment>> {
        self.normalize_calls.fetch_add(1, Ordering::SeqCst);
        Ok(images
            .iter()
            .map(|_| rcode_protocol::ImageAttachment {
                mime_type: "image/png".to_string(),
                data_base64: "aW1hZ2U=".to_string(),
            })
            .collect())
    }

    async fn status(&self, _execution: &dyn ContextExecution) -> CoreResult<ContextStatus> {
        Ok(ContextStatus::default())
    }

    async fn before_dispatch(
        &self,
        execution: &dyn ContextExecution,
        request: &LlmRequest,
        _target: &rcode_protocol::ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<ContextProjection> {
        let canonical = execution
            .lease()
            .load_messages(execution.agent_id())
            .await?;
        let prior = execution.dispatch_trace();
        let decisions = canonical
            .iter()
            .map(|message| ContextDecision {
                refs: message
                    .id
                    .as_ref()
                    .map(|id| vec![format!("context://history/{}", id.as_str())])
                    .unwrap_or_default(),
                action: ContextDecisionAction::Included,
                reason: ContextDecisionReason::Retained,
                token_delta: None,
            })
            .collect::<Vec<_>>();
        execution.stage_decisions(decisions.clone());
        self.before_requests
            .lock()
            .unwrap()
            .push(request.clone());
        self.canonical.lock().unwrap().push(canonical);
        self.prior_traces.lock().unwrap().push(prior);
        self.staged.lock().unwrap().push(decisions);
        let mut messages = request.messages.clone();
        if self.mode == IdentityProjectionMode::DropFirstToolResult {
            if let Some(index) = messages.iter().position(|message| message.role == Role::Tool) {
                messages.remove(index);
            }
        }
        Ok(ContextProjection {
            messages,
            native: None,
        })
    }

    async fn after_response(
        &self,
        _execution: &dyn ContextExecution,
        _target: &rcode_protocol::ModelSpec,
        _effective_window: Option<u64>,
        _response: &LlmResponse,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn on_overflow(
        &self,
        _execution: &dyn ContextExecution,
        _request: &LlmRequest,
        _target: &rcode_protocol::ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<Option<ContextProjection>> {
        Ok(None)
    }
}

fn expected_request_counts(request: &LlmRequest) -> ContextRequestCounts {
    let mut counts = ContextRequestCounts {
        messages: request.messages.len() as u64,
        tools: request.tools.len() as u64,
        ..Default::default()
    };
    let mut text_chars = request.system_prompt.as_deref().map_or(0, |text| text.chars().count()) as u64;
    for message in &request.messages {
        text_chars += message.content.chars().count() as u64;
        let Some(images) = message
            .extra
            .get(rcode_protocol::IMAGE_ATTACHMENTS_KEY)
            .and_then(|envelope| envelope.get("images"))
            .and_then(serde_json::Value::as_array)
        else {
            continue;
        };
        for image in images {
            counts.images += 1;
            counts.image_bytes += image
                .get("data_base64")
                .and_then(serde_json::Value::as_str)
                .map_or(0, str::len) as u64;
        }
    }
    counts.text_chars = text_chars;
    counts.schema_chars = request
        .tools
        .iter()
        .map(|tool| serde_json::to_string(tool).unwrap().chars().count() as u64)
        .sum();
    counts
}

async fn open_trace(
    harness: &Harness,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> Option<Arc<ContextDispatchTrace>> {
    let runtime: Arc<dyn ContextRuntime> = harness
        .root
        .require_service::<dyn ContextRuntime>()
        .expect("context runtime service");
    let execution: Box<dyn ContextExecution> = runtime
        .open(&harness.root, session_id, agent_id)
        .await
        .expect("authorized context open");
    let trace = execution.dispatch_trace();
    execution.close().await.expect("close context execution");
    trace
}

async fn attach_seeded_root_session(
    harness: &Harness,
    store: &MemoryStore,
    session_id: &SessionId,
    seeded: Vec<DialogMessage>,
) -> AgentId {
    let meta = rcode_protocol::SessionMeta {
        session_id: session_id.clone(),
        title: None,
        directory: None,
        created_at_ms: 0,
        tags: Vec::new(),
        metadata: std::collections::BTreeMap::new(),
        extra: serde_json::Map::new(),
    };
    store.create_session(meta).await.expect("seed session");
    let agent_id = AgentId::new(format!("{}.agent-0", session_id.0));
    let lease = store
        .lease_session(session_id)
        .await
        .expect("seed history lease");
    for message in seeded {
        lease
            .append_message(&agent_id, message)
            .await
            .expect("append seeded history");
    }
    lease.release().await.expect("release seed history lease");
    harness
        .controller
        .attach_session(common::operation_context(), session_id)
        .await
        .expect("attach seeded session");
    agent_id
}

#[tokio::test]
async fn identity_projection_trace_counts_staged_decisions_and_measured_usage() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let measured = TokenMeasurements {
            input_tokens: Some(12),
            output_tokens: Some(4),
            cache_read_input_tokens: Some(3),
            cache_write_input_tokens: Some(2),
        };
        let responder: Respond = Arc::new(
            move |_scope: Scope,
                  _request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async move {
                    let mut response = common::text_response("counted");
                    response.usage.measured = measured;
                    Ok(response)
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let manager = IdentityContextManager::new(IdentityProjectionMode::Identity);
        let store = MemoryStore::new();
        let provider_setup = Arc::clone(&provider);
        let manager_setup = Arc::clone(&manager);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, tools| {
            providers.declare_provider(as_provider(provider_setup));
            root.register_service::<dyn ContextManager>(manager_setup).unwrap();
            root.register_service::<dyn SessionStore>(as_store(store_setup)).unwrap();
            tools.register(Arc::new(LookupTestTool) as Arc<dyn Tool>).unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, |_scope, payload| {
                if let Some(prompt) = payload.request.system_prompt.as_mut() {
                    prompt.push_str("\nHOOK-ADDED");
                } else {
                    payload.request.system_prompt = Some("HOOK-ADDED".to_string());
                }
                payload.request.tools.push(ToolDefinition {
                    name: "hooked".to_string(),
                    description: "hook-added tool".to_string(),
                    parameters: Vec::new(),
                    raw_json_schema: None,
                });
                Box::pin(async { Ok(HookOutcome::Continue) })
            })
            .unwrap();
        let session = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let outcome = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("ctx-counts"),
                "look".to_string(),
                vec![rcode_protocol::ImageInput::Bytes {
                    mime_type: None,
                    bytes: vec![1].into(),
                }],
                "test".to_string(),
                None,
            )
            .await
            .expect("counts turn result")
            .outcome.turn;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(manager.normalize_calls.load(Ordering::SeqCst), 1);
        assert_eq!(provider.call_count(), 1);
        let request = provider.request(0);
        let prompt = request.system_prompt.as_deref().expect("composed prompt");
        assert!(prompt.ends_with("HOOK-ADDED"));
        assert_eq!(request.tools.len(), 2);
        let expected = expected_request_counts(&request);
        assert_eq!(expected.messages, request.messages.len() as u64);
        assert_eq!(expected.tools, 2);
        assert_eq!(expected.images, 1);
        assert_eq!(expected.image_bytes, "aW1hZ2U=".len() as u64);
        assert!(expected.schema_chars > 0);
        assert_eq!(
            expected.text_chars,
            prompt.chars().count() as u64
                + request
                    .messages
                    .iter()
                    .map(|message| message.content.chars().count() as u64)
                    .sum::<u64>()
        );

        let trace = open_trace(&harness, &session.session_id, &agent_id)
            .await
            .expect("context manager publishes dispatch trace");
        assert_eq!(trace.counts, expected);
        assert_eq!(trace.decisions, manager.last_staged());
        assert!(!trace.decisions.is_empty());
        assert!(trace.decisions.iter().all(|decision| {
            decision.action == ContextDecisionAction::Included
                && decision.reason == ContextDecisionReason::Retained
                && decision.token_delta.is_none()
        }));
        assert_eq!(trace.measurements, Some(measured));
        let canonical = manager.canonical.lock().unwrap().clone();
        assert_eq!(canonical.len(), 1);
        assert_eq!(canonical[0].len(), 1);
        assert_eq!(canonical[0][0].content, "look");

        let wire = serde_json::to_string(&trace).unwrap();
        assert!(!wire.contains("look"));
        assert!(!wire.contains("HOOK-ADDED"));
        assert!(!wire.contains("aW1hZ2U="));
        assert!(!wire.contains("hook-added tool"));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn dispatch_trace_distinguishes_known_missing_measured_zero_and_cached_usage() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let missing = TokenMeasurements::default();
        let zero = TokenMeasurements {
            input_tokens: Some(0),
            output_tokens: Some(0),
            cache_read_input_tokens: Some(0),
            cache_write_input_tokens: Some(0),
        };
        let cached = TokenMeasurements {
            input_tokens: Some(11),
            output_tokens: Some(5),
            cache_read_input_tokens: Some(7),
            cache_write_input_tokens: Some(2),
        };
        let responder: Respond = Arc::new(
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let input = request
                    .messages
                    .iter()
                    .rev()
                    .find(|message| message.role == Role::User)
                    .map(|message| message.content.clone())
                    .unwrap_or_default();
                Box::pin(async move {
                    let measured = match input.as_str() {
                        "missing" => missing,
                        "zero" => zero,
                        "cached" => cached,
                        _ => missing,
                    };
                    let mut response = common::text_response(&format!("reply:{input}"));
                    response.usage.measured = measured;
                    if input == "zero" {
                        response.usage.input_tokens = 0;
                        response.usage.output_tokens = 0;
                    } else if input == "cached" {
                        response.usage.input_tokens = 11;
                        response.usage.output_tokens = 5;
                    }
                    Ok(response)
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let manager = IdentityContextManager::new(IdentityProjectionMode::Identity);
        let store = MemoryStore::new();
        let provider_setup = Arc::clone(&provider);
        let manager_setup = Arc::clone(&manager);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_setup));
            root.register_service::<dyn ContextManager>(manager_setup).unwrap();
            root.register_service::<dyn SessionStore>(as_store(store_setup)).unwrap();
        })
        .await;
        let session = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let mut responses = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let mut previous_generation = 0;
        for (turn, input, expected) in [
            ("missing-usage", "missing", missing),
            ("zero-usage", "zero", zero),
            ("cached-usage", "cached", cached),
        ] {
            let outcome = harness
                .controller
                .submit_turn_and_wait(
                    common::operation_context(),
                    &session.session_id,
                    TurnId::new(turn),
                    input.to_string(),
                    Vec::new(),
                    "test".to_string(),
                    None,
                )
                .await
                .expect("usage turn result")
                .outcome.turn;
            assert_eq!(outcome.status, TurnCompletionStatus::Completed);
            let event = responses.recv().await.expect("response completed event");
            assert_eq!(event.payload.usage.measured, expected);
            let trace = open_trace(&harness, &session.session_id, &agent_id)
                .await
                .expect("usage dispatch trace");
            assert_eq!(trace.measurements, Some(expected));
            assert!(trace.generation > previous_generation);
            previous_generation = trace.generation;
            if input == "missing" {
                let measured = trace.measurements.expect("accepted response attached");
                assert!(measured.input_tokens.is_none());
                assert!(measured.output_tokens.is_none());
                assert!(measured.cache_read_input_tokens.is_none());
                assert!(measured.cache_write_input_tokens.is_none());
            }
            if input == "zero" {
                let measured = trace.measurements.expect("accepted response attached");
                assert_eq!(measured.input_tokens, Some(0));
                assert_eq!(measured.cache_read_input_tokens, Some(0));
                assert_ne!(trace.measurements, Some(missing));
            }
        }
        harness.stop().await;
    })
    .await;
}

fn seeded_fallback_history() -> Vec<DialogMessage> {
    vec![
        {
            let mut message = DialogMessage::user("seed-question", 1);
            message.id = Some(rcode_protocol::MessageId::new("seed-u"));
            message.extra.insert(
                "seed_meta".to_string(),
                serde_json::json!("keep-user"),
            );
            message
        },
        {
            let mut message = DialogMessage::assistant("seed-answer", Vec::new(), 2);
            message.id = Some(rcode_protocol::MessageId::new("seed-a"));
            message.extra.insert(
                "seed_meta".to_string(),
                serde_json::json!("keep-assistant"),
            );
            message
        },
    ]
}

/// Normalizes only generated user-message identity/timing so baseline and identity runs can
/// compare the complete submitted request shape.
fn normalize_request_for_ab(request: &LlmRequest) -> serde_json::Value {
    let mut value = serde_json::to_value(request).unwrap();
    let messages = value
        .get_mut("messages")
        .and_then(serde_json::Value::as_array_mut)
        .expect("request messages serialize as an array");
    for message in messages {
        let seeded = message
            .get("id")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|id| id.starts_with("seed-"));
        if !seeded {
            let object = message
                .as_object_mut()
                .expect("message serializes as an object");
            object.remove("id");
            object.insert(
                "timestamp_ms".to_string(),
                serde_json::Value::from(0),
            );
        }
    }
    value
}

struct FallbackFixtureRun {
    outcome_status: TurnCompletionStatus,
    outcome_content: Option<String>,
    primary_calls: usize,
    fallback_one_calls: usize,
    fallback_two_calls: usize,
    primary_requests: Vec<LlmRequest>,
    fallback_one_requests: Vec<LlmRequest>,
    fallback_two_requests: Vec<LlmRequest>,
    manager_requests: Vec<LlmRequest>,
    manager_prior_traces: Vec<Option<Arc<ContextDispatchTrace>>>,
    manager_canonical: Vec<Vec<DialogMessage>>,
    manager_last_staged: Vec<ContextDecision>,
    trace: Option<Arc<ContextDispatchTrace>>,
    history: Vec<DialogMessage>,
    seeded: Vec<DialogMessage>,
    meta_before: rcode_protocol::SessionMeta,
    meta_after: rcode_protocol::SessionMeta,
}

async fn run_fallback_fixture(with_manager: bool) -> FallbackFixtureRun {
    let config = AgentRuntimeConfig {
        default_provider: "primary".to_string(),
        default_model: "m".to_string(),
        fallback_models: vec![
            "fallback-one/m:default".to_string(),
            "fallback-two/m:default".to_string(),
        ],
        stream_responses: false,
        max_retries: 0,
        auto_create_session: false,
        time_context: TimeContextMode::Off,
        ..AgentRuntimeConfig::default()
    };
    let primary = FakeProvider::new(
        "primary",
        Arc::new(
            |_scope: Scope,
             _request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async {
                    Err(CoreError::External {
                        extension: "ctx-tests".to_string(),
                        message: "primary failed".to_string(),
                    })
                })
            },
        ),
    );
    let fallback_one = FakeProvider::new(
        "fallback-one",
        Arc::new(
            |_scope: Scope,
             _request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async {
                    Err(CoreError::External {
                        extension: "ctx-tests".to_string(),
                        message: "fallback-one failed".to_string(),
                    })
                })
            },
        ),
    );
    let fallback_two_measured = TokenMeasurements {
        input_tokens: Some(5),
        output_tokens: Some(3),
        cache_read_input_tokens: Some(2),
        cache_write_input_tokens: None,
    };
    let fallback_two = FakeProvider::new(
        "fallback-two",
        Arc::new(
            move |_scope: Scope,
                  _request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async move {
                    let mut response = common::text_response("fallback two done");
                    response.usage.measured = fallback_two_measured;
                    Ok(response)
                })
            },
        ),
    );
    let manager = IdentityContextManager::new(IdentityProjectionMode::Identity);
    let store = MemoryStore::new();
    let primary_setup = Arc::clone(&primary);
    let fallback_one_setup = Arc::clone(&fallback_one);
    let fallback_two_setup = Arc::clone(&fallback_two);
    let manager_setup = Arc::clone(&manager);
    let store_setup = Arc::clone(&store);
    let harness = Harness::start(&config, move |root, providers, _tools| {
        providers.declare_provider(as_provider(primary_setup));
        providers.declare_provider(as_provider(fallback_one_setup));
        providers.declare_provider(as_provider(fallback_two_setup));
        if with_manager {
            root.register_service::<dyn ContextManager>(manager_setup).unwrap();
        }
        root.register_service::<dyn SessionStore>(as_store(store_setup)).unwrap();
    })
    .await;
    let session_id = SessionId::new("ctx-fallback-session");
    let seeded = seeded_fallback_history();
    let agent_id =
        attach_seeded_root_session(&harness, &store, &session_id, seeded.clone()).await;
    let meta_before = store
        .load_session(&session_id)
        .await
        .expect("load fallback metadata before turn");
    let outcome = harness
        .controller
        .submit_turn_and_wait(
            common::operation_context(),
            &session_id,
            TurnId::new("ctx-fallback"),
            "go".to_string(),
            Vec::new(),
            "test".to_string(),
            None,
        )
        .await
        .expect("fallback turn result")
        .outcome.turn;
    let meta_after = store
        .load_session(&session_id)
        .await
        .expect("load fallback metadata after turn");
    let history = harness
        .controller
        .load_session_messages(&session_id)
        .await
        .expect("load canonical history");
    let trace = open_trace(&harness, &session_id, &agent_id).await;
    let manager_requests = manager.before_requests.lock().unwrap().clone();
    let manager_prior_traces = manager.prior_traces.lock().unwrap().clone();
    let manager_canonical = manager.canonical.lock().unwrap().clone();
    let manager_last_staged = manager.last_staged();
    let primary_calls = primary.call_count();
    let fallback_one_calls = fallback_one.call_count();
    let fallback_two_calls = fallback_two.call_count();
    let primary_requests = primary.requests();
    let fallback_one_requests = fallback_one.requests();
    let fallback_two_requests = fallback_two.requests();
    harness.stop().await;
    FallbackFixtureRun {
        outcome_status: outcome.status,
        outcome_content: outcome.final_content,
        primary_calls,
        fallback_one_calls,
        fallback_two_calls,
        primary_requests,
        fallback_one_requests,
        fallback_two_requests,
        manager_requests,
        manager_prior_traces,
        manager_canonical,
        manager_last_staged,
        trace,
        history,
        seeded,
        meta_before,
        meta_after,
    }
}

struct RetryFixtureRun {
    outcome_status: TurnCompletionStatus,
    outcome_content: Option<String>,
    calls: usize,
    provider_requests: Vec<LlmRequest>,
    manager_requests: Vec<LlmRequest>,
    manager_prior_traces: Vec<Option<Arc<ContextDispatchTrace>>>,
    manager_canonical: Vec<Vec<DialogMessage>>,
    manager_last_staged: Vec<ContextDecision>,
    trace: Option<Arc<ContextDispatchTrace>>,
    history: Vec<DialogMessage>,
    seeded: Vec<DialogMessage>,
    meta_before: rcode_protocol::SessionMeta,
    meta_after: rcode_protocol::SessionMeta,
}

async fn run_retry_fixture(with_manager: bool) -> RetryFixtureRun {
    let config = AgentRuntimeConfig {
        default_provider: "retry-primary".to_string(),
        default_model: "m".to_string(),
        stream_responses: false,
        max_retries: 1,
        auto_create_session: false,
        time_context: TimeContextMode::Off,
        ..AgentRuntimeConfig::default()
    };
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_responder = Arc::clone(&attempts);
    let provider = FakeProvider::new(
        "retry-primary",
        Arc::new(
            move |_scope: Scope,
                  _request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let attempt = attempts_responder.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    if attempt == 0 {
                        return Err(CoreError::External {
                            extension: "ctx-tests".to_string(),
                            message: "transient retry failure".to_string(),
                        });
                    }
                    let mut response = common::text_response("retry done");
                    response.usage.measured = TokenMeasurements {
                        input_tokens: Some(4),
                        output_tokens: Some(2),
                        cache_read_input_tokens: Some(1),
                        cache_write_input_tokens: Some(0),
                    };
                    Ok(response)
                })
            },
        ),
    );
    let manager = IdentityContextManager::new(IdentityProjectionMode::Identity);
    let store = MemoryStore::new();
    let provider_setup = Arc::clone(&provider);
    let manager_setup = Arc::clone(&manager);
    let store_setup = Arc::clone(&store);
    let harness = Harness::start(&config, move |root, providers, _tools| {
        providers.declare_provider(as_provider(provider_setup));
        if with_manager {
            root.register_service::<dyn ContextManager>(manager_setup).unwrap();
        }
        root.register_service::<dyn SessionStore>(as_store(store_setup)).unwrap();
    })
    .await;
    let session_id = SessionId::new("ctx-retry-session");
    let seeded = seeded_fallback_history();
    let agent_id =
        attach_seeded_root_session(&harness, &store, &session_id, seeded.clone()).await;
    let meta_before = store
        .load_session(&session_id)
        .await
        .expect("load retry metadata before turn");
    let outcome = harness
        .controller
        .submit_turn_and_wait(
            common::operation_context(),
            &session_id,
            TurnId::new("ctx-retry"),
            "retry".to_string(),
            Vec::new(),
            "test".to_string(),
            None,
        )
        .await
        .expect("retry turn result")
        .outcome.turn;
    let meta_after = store
        .load_session(&session_id)
        .await
        .expect("load retry metadata after turn");
    let history = harness
        .controller
        .load_session_messages(&session_id)
        .await
        .expect("load retry history");
    let trace = open_trace(&harness, &session_id, &agent_id).await;
    let manager_requests = manager.before_requests.lock().unwrap().clone();
    let manager_prior_traces = manager.prior_traces.lock().unwrap().clone();
    let manager_canonical = manager.canonical.lock().unwrap().clone();
    let manager_last_staged = manager.last_staged();
    let calls = provider.call_count();
    let provider_requests = provider.requests();
    harness.stop().await;
    RetryFixtureRun {
        outcome_status: outcome.status,
        outcome_content: outcome.final_content,
        calls,
        provider_requests,
        manager_requests,
        manager_prior_traces,
        manager_canonical,
        manager_last_staged,
        trace,
        history,
        seeded,
        meta_before,
        meta_after,
    }
}

#[tokio::test]
async fn dispatch_trace_attributes_fallback_attempts_independently() {
    within(async {
        let identity = run_fallback_fixture(true).await;
        assert_eq!(identity.outcome_status, TurnCompletionStatus::Completed);
        assert_eq!(identity.outcome_content.as_deref(), Some("fallback two done"));
        assert_eq!(identity.primary_calls, 1);
        assert_eq!(identity.fallback_one_calls, 1);
        assert_eq!(identity.fallback_two_calls, 1);

        let seeded = identity.seeded.clone();
        let requests = identity.manager_requests.clone();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            serde_json::to_value(&requests[0]).unwrap(),
            serde_json::to_value(&identity.primary_requests[0]).unwrap()
        );
        assert_eq!(
            serde_json::to_value(&requests[1]).unwrap(),
            serde_json::to_value(&identity.fallback_one_requests[0]).unwrap()
        );
        assert_eq!(
            serde_json::to_value(&requests[2]).unwrap(),
            serde_json::to_value(&identity.fallback_two_requests[0]).unwrap()
        );
        let first_request = &identity.primary_requests[0];
        let second_request = &identity.fallback_one_requests[0];
        let final_request = &identity.fallback_two_requests[0];
        assert_eq!(first_request.provider, "primary");
        assert_eq!(second_request.provider, "fallback-one");
        assert_eq!(final_request.provider, "fallback-two");

        let prior = identity.manager_prior_traces.clone();
        assert_eq!(prior.len(), 3);
        assert!(prior[0].is_none());
        let first_trace = prior[1]
            .as_ref()
            .expect("primary attempt trace is visible before fallback-one");
        assert_eq!(first_trace.target.provider, "primary");
        assert_eq!(first_trace.target.model, "m");
        assert_eq!(first_trace.counts, expected_request_counts(first_request));
        assert_eq!(first_trace.measurements, None);
        let second_trace = prior[2]
            .as_ref()
            .expect("fallback-one attempt trace is visible before fallback-two");
        assert_eq!(second_trace.target.provider, "fallback-one");
        assert_eq!(second_trace.counts, expected_request_counts(second_request));
        assert_eq!(second_trace.measurements, None);

        let trace = identity
            .trace
            .as_ref()
            .expect("authorized open exposes final attempt trace");
        assert_eq!(trace.target.provider, "fallback-two");
        assert_eq!(trace.target.model, "m");
        assert_eq!(trace.call_id, 2);
        assert_eq!(trace.counts, expected_request_counts(final_request));
        assert_eq!(
            trace.measurements,
            Some(TokenMeasurements {
                input_tokens: Some(5),
                output_tokens: Some(3),
                cache_read_input_tokens: Some(2),
                cache_write_input_tokens: None,
            })
        );
        assert_eq!(trace.decisions, identity.manager_last_staged);
        assert!(!trace.decisions.is_empty());

        let canonical = identity.manager_canonical.clone();
        assert_eq!(canonical.len(), 3);
        for attempt in &canonical {
            assert_eq!(&attempt[..seeded.len()], &seeded[..]);
            assert_eq!(attempt.len(), seeded.len() + 1);
        }
        let history = identity.history.clone();
        assert_eq!(&history[..seeded.len()], &seeded[..]);
        assert_eq!(history.len(), seeded.len() + 2);
        assert_eq!(history[seeded.len()].content, "go");
        assert_eq!(history[seeded.len() + 1].content, "fallback two done");

        let baseline = run_fallback_fixture(false).await;
        assert_eq!(baseline.outcome_status, TurnCompletionStatus::Completed);
        assert_eq!(
            baseline.outcome_content.as_deref(),
            Some("fallback two done")
        );
        assert_eq!(baseline.primary_calls, 1);
        assert_eq!(baseline.fallback_one_calls, 1);
        assert_eq!(baseline.fallback_two_calls, 1);
        assert!(baseline.manager_requests.is_empty());
        assert!(baseline.manager_prior_traces.is_empty());
        assert!(baseline.manager_canonical.is_empty());
        assert!(baseline.manager_last_staged.is_empty());
        assert!(
            baseline.trace.is_none(),
            "extension-absence baseline publishes no dispatch trace"
        );
        for (baseline_request, identity_request) in [
            (&baseline.primary_requests[0], &identity.primary_requests[0]),
            (
                &baseline.fallback_one_requests[0],
                &identity.fallback_one_requests[0],
            ),
            (
                &baseline.fallback_two_requests[0],
                &identity.fallback_two_requests[0],
            ),
        ] {
            assert_eq!(
                normalize_request_for_ab(baseline_request),
                normalize_request_for_ab(identity_request)
            );
        }
        assert_eq!(baseline.seeded, seeded);
        assert_eq!(identity.seeded, seeded);
        for run in [&baseline, &identity] {
            assert_eq!(&run.history[..seeded.len()], &seeded[..]);
            assert_eq!(run.history.len(), seeded.len() + 2);
            assert_eq!(run.history[seeded.len()].content, "go");
            assert_eq!(run.history[seeded.len() + 1].content, "fallback two done");
            assert_eq!(
                serde_json::to_value(&run.meta_before).unwrap(),
                serde_json::to_value(&run.meta_after).unwrap()
            );
        }
        assert_eq!(
            serde_json::to_value(&baseline.meta_before).unwrap(),
            serde_json::to_value(&identity.meta_before).unwrap()
        );
        assert_eq!(
            serde_json::to_value(&baseline.meta_after).unwrap(),
            serde_json::to_value(&identity.meta_after).unwrap()
        );
    })
    .await;
}

#[tokio::test]
async fn dispatch_trace_retry_matches_baseline_requests_and_canonical_metadata() {
    within(async {
        let identity = run_retry_fixture(true).await;
        assert_eq!(identity.outcome_status, TurnCompletionStatus::Completed);
        assert_eq!(identity.outcome_content.as_deref(), Some("retry done"));
        assert_eq!(identity.calls, 2);
        assert_eq!(identity.provider_requests.len(), 2);
        assert_eq!(identity.manager_requests.len(), 2);
        for attempt in 0..2 {
            assert_eq!(
                serde_json::to_value(&identity.manager_requests[attempt]).unwrap(),
                serde_json::to_value(&identity.provider_requests[attempt]).unwrap()
            );
        }
        let prior = identity.manager_prior_traces.clone();
        assert_eq!(prior.len(), 2);
        assert!(prior[0].is_none());
        let first_trace = prior[1]
            .as_ref()
            .expect("first retry attempt trace is visible before retry");
        assert_eq!(first_trace.target.provider, "retry-primary");
        assert_eq!(first_trace.target.model, "m");
        assert_eq!(
            first_trace.counts,
            expected_request_counts(&identity.provider_requests[0])
        );
        assert_eq!(first_trace.measurements, None);

        let trace = identity
            .trace
            .as_ref()
            .expect("authorized open exposes retry attempt trace");
        assert_eq!(trace.target.provider, "retry-primary");
        assert_eq!(trace.target.model, "m");
        assert_eq!(trace.call_id, 1);
        assert_eq!(
            trace.counts,
            expected_request_counts(&identity.provider_requests[1])
        );
        assert_eq!(
            trace.measurements,
            Some(TokenMeasurements {
                input_tokens: Some(4),
                output_tokens: Some(2),
                cache_read_input_tokens: Some(1),
                cache_write_input_tokens: Some(0),
            })
        );
        assert_eq!(trace.decisions, identity.manager_last_staged);
        assert!(!trace.decisions.is_empty());

        let seeded = identity.seeded.clone();
        let canonical = identity.manager_canonical.clone();
        assert_eq!(canonical.len(), 2);
        for attempt in &canonical {
            assert_eq!(&attempt[..seeded.len()], &seeded[..]);
            assert_eq!(attempt.len(), seeded.len() + 1);
        }
        let history = identity.history.clone();
        assert_eq!(&history[..seeded.len()], &seeded[..]);
        assert_eq!(history.len(), seeded.len() + 2);
        assert_eq!(history[seeded.len()].content, "retry");
        assert_eq!(history[seeded.len() + 1].content, "retry done");

        let baseline = run_retry_fixture(false).await;
        assert_eq!(baseline.outcome_status, TurnCompletionStatus::Completed);
        assert_eq!(baseline.outcome_content.as_deref(), Some("retry done"));
        assert_eq!(baseline.calls, 2);
        assert_eq!(baseline.provider_requests.len(), 2);
        assert!(baseline.manager_requests.is_empty());
        assert!(baseline.manager_prior_traces.is_empty());
        assert!(baseline.manager_canonical.is_empty());
        assert!(baseline.manager_last_staged.is_empty());
        assert!(
            baseline.trace.is_none(),
            "extension-absence baseline publishes no dispatch trace"
        );
        assert_eq!(
            baseline
                .provider_requests
                .iter()
                .map(normalize_request_for_ab)
                .collect::<Vec<_>>(),
            identity
                .provider_requests
                .iter()
                .map(normalize_request_for_ab)
                .collect::<Vec<_>>()
        );
        assert_eq!(baseline.seeded, seeded);
        assert_eq!(identity.seeded, seeded);
        for run in [&baseline, &identity] {
            assert_eq!(&run.history[..seeded.len()], &seeded[..]);
            assert_eq!(run.history.len(), seeded.len() + 2);
            assert_eq!(run.history[seeded.len()].content, "retry");
            assert_eq!(run.history[seeded.len() + 1].content, "retry done");
            assert_eq!(
                serde_json::to_value(&run.meta_before).unwrap(),
                serde_json::to_value(&run.meta_after).unwrap()
            );
        }
        assert_eq!(
            serde_json::to_value(&baseline.meta_before).unwrap(),
            serde_json::to_value(&identity.meta_before).unwrap()
        );
        assert_eq!(
            serde_json::to_value(&baseline.meta_after).unwrap(),
            serde_json::to_value(&identity.meta_after).unwrap()
        );
    })
    .await;
}

#[tokio::test]
async fn dispatch_trace_ignores_synthetic_rejected_and_incomplete_attempts() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let rejected_measured = TokenMeasurements {
            input_tokens: Some(8),
            output_tokens: Some(8),
            cache_read_input_tokens: Some(1),
            cache_write_input_tokens: Some(1),
        };
        let incomplete_measured = TokenMeasurements {
            input_tokens: Some(6),
            output_tokens: Some(6),
            cache_read_input_tokens: None,
            cache_write_input_tokens: Some(0),
        };
        let responder: Respond = Arc::new(
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let input = request
                    .messages
                    .iter()
                    .rev()
                    .find(|message| message.role == Role::User)
                    .map(|message| message.content.clone())
                    .unwrap_or_default();
                Box::pin(async move {
                    match input.as_str() {
                        "rejected" => {
                            let mut response = common::text_response("rejected answer");
                            response.finish_reason = FinishReason::Error;
                            response.usage.measured = rejected_measured;
                            Ok(response)
                        }
                        "incomplete" => {
                            let mut response = common::tool_response(
                                "partial",
                                vec![common::tool_call("call-1", "lookup", &[])],
                            );
                            response.finish_reason = FinishReason::Error;
                            response.usage.measured = incomplete_measured;
                            Ok(response)
                        }
                        _ => Ok(common::text_response("unexpected")),
                    }
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let manager = IdentityContextManager::new(IdentityProjectionMode::Identity);
        let store = MemoryStore::new();
        let provider_setup = Arc::clone(&provider);
        let manager_setup = Arc::clone(&manager);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_setup));
            root.register_service::<dyn ContextManager>(manager_setup).unwrap();
            root.register_service::<dyn SessionStore>(as_store(store_setup)).unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, |_scope, payload| {
                let input = payload
                    .request
                    .messages
                    .iter()
                    .rev()
                    .find(|message| message.role == Role::User)
                    .map(|message| message.content.clone())
                    .unwrap_or_default();
                if input == "synthetic" {
                    let mut response = common::text_response("synthetic answer");
                    response.usage.measured = TokenMeasurements {
                        input_tokens: Some(9),
                        output_tokens: Some(9),
                        cache_read_input_tokens: None,
                        cache_write_input_tokens: None,
                    };
                    payload.short_circuit_response = Some(response);
                    return Box::pin(async { Ok(HookOutcome::ShortCircuit) });
                }
                Box::pin(async { Ok(HookOutcome::Continue) })
            })
            .unwrap();
        let session = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let mut responses = harness.observe(&topics::LLM_RESPONSE_COMPLETED);

        let synthetic = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("synthetic"),
                "synthetic".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("synthetic turn result")
            .outcome.turn;
        assert_eq!(synthetic.status, TurnCompletionStatus::Completed);
        assert_eq!(synthetic.final_content.as_deref(), Some("synthetic answer"));
        assert_eq!(provider.call_count(), 0);
        let synthetic_event = responses.recv().await.expect("synthetic response event");
        assert_eq!(synthetic_event.payload.llm_call_id, None);
        assert!(open_trace(&harness, &session.session_id, &agent_id)
            .await
            .is_none());

        let rejected = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("rejected"),
                "rejected".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("rejected turn result")
            .outcome.turn;
        assert_eq!(rejected.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 1);
        let rejected_event = responses.recv().await.expect("rejected response event");
        assert_eq!(rejected_event.payload.llm_call_id, None);
        assert_eq!(rejected_event.payload.usage.measured, rejected_measured);
        let rejected_trace = open_trace(&harness, &session.session_id, &agent_id)
            .await
            .expect("rejected completion still records dispatch counts");
        assert_eq!(
            rejected_trace.counts,
            expected_request_counts(&provider.request(0))
        );
        assert_eq!(rejected_trace.measurements, None);

        let incomplete = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("incomplete"),
                "incomplete".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("incomplete turn result")
            .outcome.turn;
        assert_eq!(incomplete.status, TurnCompletionStatus::Failed);
        assert!(incomplete
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("incomplete or failed finish reason"));
        assert_eq!(provider.call_count(), 2);
        let incomplete_trace = open_trace(&harness, &session.session_id, &agent_id)
            .await
            .expect("incomplete completion still records dispatch counts");
        assert_eq!(
            incomplete_trace.counts,
            expected_request_counts(&provider.request(1))
        );
        assert_eq!(incomplete_trace.measurements, None);
        assert!(incomplete_trace.generation > rejected_trace.generation);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn projection_splitting_complete_tool_group_fails_before_dispatch() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            max_retries: 0,
            auto_create_session: false,
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new(
            "fake",
            text_responder("must not dispatch"),
        );
        let manager = IdentityContextManager::new(IdentityProjectionMode::DropFirstToolResult);
        let store = MemoryStore::new();
        let provider_setup = Arc::clone(&provider);
        let manager_setup = Arc::clone(&manager);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_setup));
            root.register_service::<dyn ContextManager>(manager_setup).unwrap();
            root.register_service::<dyn SessionStore>(as_store(store_setup)).unwrap();
        })
        .await;
        let session_id = SessionId::new("ctx-rejected-projection");
        let seeded = vec![
            {
                let mut message = DialogMessage::user("seed", 1);
                message.id = Some(rcode_protocol::MessageId::new("reject-u"));
                message
            },
            {
                let mut message = DialogMessage::assistant(
                    "seed tool call",
                    vec![common::tool_call("seed-call", "lookup", &[])],
                    2,
                );
                message.id = Some(rcode_protocol::MessageId::new("reject-a"));
                message
            },
            {
                let mut message =
                    DialogMessage::tool_outcome_unknown("seed-call".to_string(), 3);
                message.id = Some(rcode_protocol::MessageId::new("reject-t"));
                message
            },
        ];
        let agent_id =
            attach_seeded_root_session(&harness, &store, &session_id, seeded.clone()).await;
        let outcome = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session_id,
                TurnId::new("ctx-rejected-projection"),
                "continue".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("rejected projection result")
            .outcome.turn;
        assert_eq!(outcome.status, TurnCompletionStatus::Failed);
        assert!(outcome
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("missing an ordered tool result"));
        assert_eq!(provider.call_count(), 0);
        assert_eq!(manager.before_requests.lock().unwrap().len(), 1);
        assert!(open_trace(&harness, &session_id, &agent_id)
            .await
            .is_none());
        let history = harness
            .controller
            .load_session_messages(&session_id)
            .await
            .expect("load canonical history");
        assert_eq!(&history[..seeded.len()], &seeded[..]);
        assert_eq!(history.len(), seeded.len() + 1);
        assert_eq!(history[seeded.len()].content, "continue");
        harness.stop().await;
    })
    .await;
}
