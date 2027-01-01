//! Native suffix routing regressions (`AGT-API-04`, `PROTO-API-05`).
mod common;

use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};
use common::{as_executor, within, FakeExecutor, Gate, Harness, TestProviderPlugin};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreError, CoreResult, HookOutcome, Scope};
use rcode_protocol::{hooks, LlmEventStream, LlmProvider, LlmRequest, LlmRequestHookPayload, LlmResponse, NativeContinuationCapability, NativeContinuationDialect, ProviderContinuation, Role, ToolCallRequest, ToolCallResult, ToolExecutor, TurnCompletionStatus, TurnId, PROVIDER_CONTINUATION_KEY};
use sha2::{Digest, Sha256};

fn capability() -> NativeContinuationCapability {
    NativeContinuationCapability { dialect: NativeContinuationDialect::AnthropicMessages, scope: "account".into() }
}

fn native_tool_response(request: &LlmRequest) -> LlmResponse {
    let bytes = rcode_protocol::native_continuation_prefix_bytes(request, request.messages.len()).unwrap();
    let prefix = Sha256::digest(bytes).iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    let continuation = ProviderContinuation {
        version: 1, provider: request.provider.clone(), model: request.model.clone(),
        dialect: capability().dialect, scope: capability().scope,
        payload: serde_json::json!({"wire": true}), prefix,
    };
    let mut response = common::tool_response("working", vec![common::tool_call("native-call", "lookup", &[])]);
    response.message.extra.insert(PROVIDER_CONTINUATION_KEY.into(), serde_json::to_value(continuation).unwrap());
    response
}

struct Replacement { calls: AtomicUsize }
#[async_trait::async_trait]
impl LlmProvider for Replacement {
    fn id(&self) -> &str { "native" }
    fn native_continuation(&self) -> Option<NativeContinuationCapability> { Some(capability()) }
    async fn complete(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmResponse> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(common::text_response("wrong replacement"))
    }
    async fn stream(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::Config("unexpected stream".into()))
    }
}

struct NativeProvider {
    calls: AtomicUsize,
    entered: Gate,
    plugin: Arc<Mutex<Option<Arc<TestProviderPlugin>>>>,
    replacement: Arc<Replacement>,
}
#[async_trait::async_trait]
impl LlmProvider for NativeProvider {
    fn id(&self) -> &str { "native" }
    fn native_continuation(&self) -> Option<NativeContinuationCapability> { Some(capability()) }
    async fn complete(&self, _scope: &Scope, request: &LlmRequest) -> CoreResult<LlmResponse> {
        match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(native_tool_response(request)),
            1 => {
                self.entered.open();
                std::future::pending::<()>().await;
                unreachable!()
            }
            2 => {
                let plugin = self.plugin.lock().unwrap().as_ref().unwrap().clone();
                let replacement: Arc<dyn LlmProvider> = self.replacement.clone();
                plugin.replace_provider(replacement)?;
                Err(CoreError::Config("retry after replacement".into()))
            }
            _ => Ok(common::text_response("original")),
        }
    }
    async fn stream(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::Config("unexpected stream".into()))
    }
}

fn short_circuit_after_tool<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.request.messages.iter().any(|message| message.role == Role::Tool) {
            payload.short_circuit_response = Some(common::text_response("must not accept"));
            Ok(HookOutcome::ShortCircuit)
        } else {
            Ok(HookOutcome::Continue)
        }
    })
}

#[tokio::test]
async fn resumed_native_suffix_keeps_original_activation_across_runtime_retry() {
    within(async {
        let config = AgentRuntimeConfig { default_provider: "native".into(), default_model: "m".into(), stream_responses: false, max_retries: 1, ..AgentRuntimeConfig::default() };
        let entered = Gate::new();
        let plugin = Arc::new(Mutex::new(None));
        let replacement = Arc::new(Replacement { calls: AtomicUsize::new(0) });
        let provider = Arc::new(NativeProvider { calls: AtomicUsize::new(0), entered: entered.clone(), plugin: plugin.clone(), replacement: replacement.clone() });
        let setup_provider = provider.clone();
        let setup_plugin = plugin.clone();
        let harness = Harness::start(&config, move |root, providers, _| {
            *setup_plugin.lock().unwrap() = Some(providers.clone());
            providers.declare_provider(setup_provider);
            let executor = FakeExecutor::new(Arc::new(|_scope: Scope, _batch: String, calls: Vec<ToolCallRequest>| -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move { Ok(common::ok_results(&calls)) })
            }));
            root.register_service::<dyn ToolExecutor>(as_executor(executor)).unwrap();
        }).await;
        let session = harness.create_session().await;
        let controller = harness.controller.clone();
        let session_id = session.session_id.clone();
        let first = tokio::spawn(async move {
            controller.submit_turn_and_wait(common::operation_context(), &session_id, TurnId::new("native-first"), "run".into(), Vec::new(), "test".into(), None).await
        });
        entered.wait().await;
        let cancelled = harness.controller.cancel_turn(common::operation_context(), &session.session_id, Some(&TurnId::new("native-first"))).await.unwrap();
        assert!(cancelled.outcome.accepted);
        assert_eq!(first.await.unwrap().unwrap().outcome.turn.status, TurnCompletionStatus::Cancelled);
        let retry = harness.controller.retry_turn(common::operation_context(), &session.session_id, TurnId::new("native-retry"), "test".into()).await.unwrap();
        assert_eq!(retry.outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(retry.outcome.final_content.as_deref(), Some("original"));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 4);
        assert_eq!(replacement.calls.load(Ordering::SeqCst), 0);
        harness.stop().await;
    }).await;
}

#[tokio::test]
async fn synthetic_response_rejects_disabled_pinned_native_provider() {
    within(async {
        let config = AgentRuntimeConfig { default_provider: "native".into(), default_model: "m".into(), stream_responses: false, max_retries: 0, ..AgentRuntimeConfig::default() };
        let provider = Arc::new(NativeProvider {
            calls: AtomicUsize::new(0), entered: Gate::new(), plugin: Arc::new(Mutex::new(None)),
            replacement: Arc::new(Replacement { calls: AtomicUsize::new(0) }),
        });
        let setup_provider = provider.clone();
        let harness = Harness::start(&config, move |root, providers, _| {
            providers.declare_provider(setup_provider);
            let plugin = providers.clone();
            let executor = FakeExecutor::new(Arc::new(move |_scope: Scope, _batch: String, calls: Vec<ToolCallRequest>| -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let plugin = plugin.clone();
                Box::pin(async move {
                    plugin.disable_provider("native")?;
                    Ok(common::ok_results(&calls))
                })
            }));
            root.register_service::<dyn ToolExecutor>(as_executor(executor)).unwrap();
        }).await;
        harness.root.hooks().register(&hooks::LLM_BEFORE_REQUEST, 0, short_circuit_after_tool).unwrap();
        let session = harness.create_session().await;
        let outcome = harness.controller.submit_turn_and_wait(common::operation_context(), &session.session_id, TurnId::new("synthetic"), "run".into(), Vec::new(), "test".into(), None).await.unwrap();
        assert_eq!(outcome.outcome.turn.status, TurnCompletionStatus::Failed);
        assert_ne!(outcome.outcome.turn.final_content.as_deref(), Some("must not accept"));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        harness.stop().await;
    }).await;
}
