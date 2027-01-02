//! End-to-end managed background tool scenarios over the real `agent_runtime`, `tool_runtime`,
//! `session_store`, and provider registry composition.
//!
//! Covers `PROTO-API-01`, `PROTO-API-04`, `PROTO-API-13`, `TOOL-API-02`, `TOOL-API-03`,
//! `TOOL-API-04`, and `AGT-API-04`: auto-threshold transfer, forced foreground execution,
//! durable acknowledgement/report records, provider-extra rendering on the report, idle root
//! continuation without synthetic user input, and wait-consumption wake suppression.
//!
//! CTR-INV-07: every scenario owns its private engine, temp directory, session, provider, and
//! tool; configuration uses short explicit timers and deterministic gates.

#[path = "common/provider_plugin.rs"]
mod provider_plugin;

use provider_plugin::ProviderPlugin;
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{
    BoxFuture, ConfigDocument, CoreResult, EngineBuilder, EventReceiver, Extension, Scope,
    ScopeFilter,
};
use rcode_protocol::{
    topics, AgentId, BgTaskId, BgTaskPolicy, BgTaskStatus, DialogMessage, FinishReason,
    LlmEventStream, LlmProvider, LlmRequest, LlmResponse, OperationContext, OperationIdIssuer,
    Role, SessionController, Tool, ToolCallRequest, ToolCallResult, ToolDefinition,
    ToolPresentationHandle, ToolPresentationHints, ToolPresentationMode, ToolPresentationStatus,
    ToolRegistry, ToolResultDisplay, TokenMeasurements, TokenUsage, TurnCompletedEvent,
    TurnCompletionStatus, TurnDisplayAnchorKind, TurnId, TurnMetricsTotals, WorkspacePolicy,
    BGTASK_KEY, BGTASK_REPORT_EXECUTION_PREFIX, BGTASK_REPORT_KEY, TOOL_PRESENTATION_KEY,
    TURN_DISPLAY_ANCHOR_KEY,
};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::num::NonZeroU16;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

const PROVIDER_ID: &str = "chatbot-background-scenario-provider";
const TOOL_NAME: &str = "managed_probe";
const TOOL_DISPLAY_ID: &str = "managed_probe.display";
const ROOT_SOURCE: &str = "chatbot-background-scenario";

/// One-shot, lost-wakeup-free gate built on `tokio::sync::watch`.
#[derive(Clone)]
struct Gate {
    sender: Arc<watch::Sender<bool>>,
    receiver: watch::Receiver<bool>,
}

impl Gate {
    fn new() -> Self {
        let (sender, receiver) = watch::channel(false);
        Self {
            sender: Arc::new(sender),
            receiver,
        }
    }

    fn open(&self) {
        self.sender.send_replace(true);
    }

    fn is_open(&self) -> bool {
        *self.receiver.borrow()
    }

    async fn wait(&self) {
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

#[derive(Clone)]
struct RenderCall {
    call_id: String,
    output: String,
    extra: Option<Map<String, Value>>,
}

/// Deterministic managed tool that stays pending on a gate, accepts provider display extra after
/// returning (including after a background transfer), and records every `render_result` callback.
struct ManagedTool {
    started: Gate,
    release: Gate,
    output: String,
    provider_extra: Map<String, Value>,
    render_calls: Mutex<Vec<RenderCall>>,
}

impl ManagedTool {
    fn new(output: impl Into<String>, provider_extra: Map<String, Value>) -> Self {
        Self {
            started: Gate::new(),
            release: Gate::new(),
            output: output.into(),
            provider_extra,
            render_calls: Mutex::new(Vec::new()),
        }
    }

    fn render_calls(&self) -> Vec<RenderCall> {
        self.render_calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Waits for the test-controlled release gate with a bounded, meaningful failure.
    async fn await_release(&self) -> CoreResult<()> {
        const GATE_TIMEOUT: Duration = Duration::from_secs(5);
        match tokio::time::timeout(GATE_TIMEOUT, self.release.wait()).await {
            Ok(()) => Ok(()),
            Err(_) => Err(rcode_core::CoreError::Timeout {
                operation: "managed tool release gate".to_string(),
                timeout_ms: u64::try_from(GATE_TIMEOUT.as_millis()).unwrap_or(u64::MAX),
            }),
        }
    }
}

impl Tool for ManagedTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: TOOL_NAME.to_string(),
            description: "Managed background probe".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn presentation(&self, _call: &ToolCallRequest) -> ToolPresentationHints {
        ToolPresentationHints {
            mode: ToolPresentationMode::Inline,
            title: Some("Managed Probe".to_string()),
            target: Some("managed target".to_string()),
            summary: Some("managed probe summary".to_string()),
        }
    }

    fn display_id(&self) -> Option<&str> {
        Some(TOOL_DISPLAY_ID)
    }

    fn render_result(
        &self,
        call: &ToolCallRequest,
        result: &ToolCallResult,
        extra: Option<&Map<String, Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        self.render_calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(RenderCall {
                call_id: call.id.clone(),
                output: result.output.clone(),
                extra: extra.cloned(),
            });
        let badge = extra
            .and_then(|extra| extra.get("badge"))
            .and_then(Value::as_str)
            .unwrap_or("no-extra");
        let display = ToolResultDisplay {
            segments: vec![rcode_protocol::ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: format!(
                    "RENDERED:{}:{badge}\nline-two\nline-three",
                    result.output
                ),
                max_lines: NonZeroU16::new(2),
            }],
            header_suffix: Some("rendered suffix".to_string()),
            failure_reason: None,
        };
        Some(display)
    }

    fn execute<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        _workspace_policy: &'life2 WorkspacePolicy,
        _args: Map<String, Value>,
    ) -> BoxFuture<'async_trait, CoreResult<String>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.started.open();
            self.await_release().await?;
            Ok(self.output.clone())
        })
    }

    fn execute_presented<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        _workspace_policy: &'life2 WorkspacePolicy,
        _args: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> BoxFuture<'async_trait, CoreResult<String>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.started.open();
            self.await_release().await?;
            // Provider extra is accepted at real execution return, including after a transfer.
            presentation.submit_extra(self.provider_extra.clone())?;
            Ok(self.output.clone())
        })
    }
}

struct ManagedToolPlugin {
    tool: Arc<ManagedTool>,
}

impl ManagedToolPlugin {
    fn new(tool: Arc<ManagedTool>) -> Self {
        Self { tool }
    }
}

impl Extension for ManagedToolPlugin {
    fn name(&self) -> &str {
        "chatbot_background_scenario_tool_plugin"
    }

    fn init<'life0, 'life1, 'async_trait>(
        &'life0 self,
        scope: &'life1 Scope,
    ) -> BoxFuture<'async_trait, CoreResult<()>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let tool: Arc<dyn Tool> = self.tool.clone();
        Box::pin(async move {
            let registry = scope
                .get_or_init_service::<ToolRegistry, _>(|| Arc::new(ToolRegistry::new()));
            registry.register(tool)
        })
    }
}

type Respond = Box<dyn Fn(&LlmRequest, usize) -> CoreResult<LlmResponse> + Send + Sync>;

/// Scripted provider recording every request and returning ordered deterministic responses.
///
/// Defaults to a non-positional provider so injected System reports arrive as labelled user
/// notices at the provider boundary; tests that want canonical System messages opt in.
struct ScriptedProvider {
    id: String,
    positional_system_injection: bool,
    requests: Mutex<Vec<LlmRequest>>,
    respond: Respond,
}

impl ScriptedProvider {
    fn new(id: impl Into<String>, respond: Respond) -> Self {
        Self {
            id: id.into(),
            positional_system_injection: false,
            requests: Mutex::new(Vec::new()),
            respond,
        }
    }

    fn with_positional_system_injection(mut self, positional: bool) -> Self {
        self.positional_system_injection = positional;
        self
    }

    fn requests(&self) -> Vec<LlmRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl LlmProvider for ScriptedProvider {
    fn id(&self) -> &str {
        &self.id
    }

    fn positional_system_injection(&self) -> bool {
        self.positional_system_injection
    }

    fn complete<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        request: &'life2 LlmRequest,
    ) -> BoxFuture<'async_trait, CoreResult<LlmResponse>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        let response = {
            let mut requests = self
                .requests
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let index = requests.len();
            requests.push(request.clone());
            drop(requests);
            (self.respond)(request, index)
        };
        Box::pin(async move { response })
    }

    fn stream<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        _request: &'life2 LlmRequest,
    ) -> BoxFuture<'async_trait, CoreResult<LlmEventStream>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            Err(rcode_core::CoreError::Config(
                "streaming is disabled for background scenario tests".to_string(),
            ))
        })
    }
}

struct Scenario {
    root: Scope,
    controller: Arc<dyn SessionController>,
    completed: EventReceiver<TurnCompletedEvent>,
    run_task: tokio::task::JoinHandle<CoreResult<()>>,
}

impl Scenario {
    async fn stop(self) {
        self.root.request_shutdown();
        let lifecycle = tokio::time::timeout(Duration::from_secs(5), self.run_task)
            .await
            .expect("engine shutdown deadline")
            .expect("engine task join");
        lifecycle.expect("engine run and shutdown succeed");
    }
}

fn scenario_config(data_dir: &Path, auto_after_ms: u64, wake_delay_ms: u64) -> ConfigDocument {
    let agent_runtime = AgentRuntimeConfig {
        default_provider: PROVIDER_ID.to_string(),
        default_model: "chatbot-background-scenario-model".to_string(),
        auto_create_session: true,
        stream_responses: false,
        max_retries: 0,
        ..AgentRuntimeConfig::default()
    };
    let mut config = ConfigDocument::new();
    config.insert(
        "agent_runtime".to_string(),
        serde_json::to_value(agent_runtime).expect("serialize agent_runtime config"),
    );
    config.insert(
        "session_store".to_string(),
        json!({
            "backend": "jsonl",
            "fsync_on_append": true,
            "data_dir": data_dir.to_string_lossy(),
        }),
    );
    config.insert(
        "tool_runtime".to_string(),
        json!({
            "workspace_root": data_dir.to_string_lossy(),
            "default_timeout_ms": 10_000,
            "bgtask_auto_after_ms": auto_after_ms,
            "bgtask_wake_delay_ms": wake_delay_ms,
            "max_output_chars": 4_096,
            "max_parallel_calls": 2,
            "enable_builtin_fs": false,
            "enable_builtin_subagent_tool": false,
            "enable_custom_subagent": false,
        }),
    );
    config.insert("shell".to_string(), json!({ "enabled": false }));
    config
}

async fn start_scenario(
    data_dir: &Path,
    auto_after_ms: u64,
    wake_delay_ms: u64,
    provider: Arc<ScriptedProvider>,
    tool: Arc<ManagedTool>,
) -> Scenario {
    let provider_service: Arc<dyn LlmProvider> = provider;
    let engine = EngineBuilder::new()
        .register_arc(rcode_agent_runtime::create_extension().expect("agent_runtime factory"))
        .expect("register agent_runtime")
        .register_arc(rcode_session_store::create_extension().expect("session_store factory"))
        .expect("register session_store")
        .register_arc(rcode_tool_runtime::create_extension().expect("tool_runtime factory"))
        .expect("register tool_runtime")
        .register(ProviderPlugin::new(provider_service))
        .expect("register provider plugin")
        .register(ManagedToolPlugin::new(Arc::clone(&tool)))
        .expect("register managed tool plugin")
        .with_initial_config(scenario_config(data_dir, auto_after_ms, wake_delay_ms))
        .with_drain_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build scenario engine");
    let root = engine.root_scope();
    let engine = Arc::new(engine);
    engine.init().await.expect("initialize scenario engine");
    let completed = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("subscribe to turn completions");
    let controller = root
        .require_service::<dyn SessionController>()
        .expect("session controller service");
    let run_engine = Arc::clone(&engine);
    let run_task = tokio::spawn(async move {
        let run_result = run_engine.run().await;
        let shutdown_result = run_engine.shutdown().await;
        run_result.and(shutdown_result)
    });
    Scenario {
        root,
        controller,
        completed,
        run_task,
    }
}

fn operation(scope: &Scope) -> OperationContext {
    let issuer = scope.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    OperationContext::new(issuer.issue().expect("issue operation id"))
}

async fn create_session(controller: &Arc<dyn SessionController>, root: &Scope) -> rcode_protocol::SessionId {
    controller
        .create_session(
            operation(root),
            Some("background-scenario".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("create session")
        .outcome
        .meta
        .session_id
}

fn tool_call(id: &str, name: &str, arguments: Value) -> ToolCallRequest {
    ToolCallRequest {
        id: id.to_string(),
        name: name.to_string(),
        arguments: arguments
            .as_object()
            .expect("tool call arguments must be a JSON object")
            .clone(),
    }
}

fn text_response(content: &str) -> LlmResponse {
    LlmResponse {
        message: DialogMessage::assistant(content, Vec::new(), 1),
        finish_reason: FinishReason::Stop,
        usage: TokenUsage::default(),
        request_output_duration_ns: None,
        extra: Map::new(),
    }
}

fn tool_call_response(content: &str, calls: Vec<ToolCallRequest>) -> LlmResponse {
    LlmResponse {
        message: DialogMessage::assistant(content, calls, 1),
        finish_reason: FinishReason::ToolCalls,
        usage: TokenUsage::default(),
        request_output_duration_ns: None,
        extra: Map::new(),
    }
}

fn measured_usage(input_tokens: u64, output_tokens: u64) -> TokenUsage {
    TokenUsage {
        input_tokens,
        output_tokens,
        measured: TokenMeasurements {
            input_tokens: Some(input_tokens),
            output_tokens: Some(output_tokens),
            cache_read_input_tokens: None,
            cache_write_input_tokens: None,
        },
    }
}

fn measured_text_response(content: &str, input_tokens: u64, output_tokens: u64) -> LlmResponse {
    let mut response = text_response(content);
    response.usage = measured_usage(input_tokens, output_tokens);
    response
}

fn measured_tool_call_response(
    content: &str,
    calls: Vec<ToolCallRequest>,
    input_tokens: u64,
    output_tokens: u64,
) -> LlmResponse {
    let mut response = tool_call_response(content, calls);
    response.usage = measured_usage(input_tokens, output_tokens);
    response
}

fn assert_response_totals(
    totals: &TurnMetricsTotals,
    completed_responses: u64,
    input_tokens: u64,
    output_tokens: u64,
) {
    assert_eq!(totals.completed_responses, completed_responses);
    assert_eq!(totals.input_tokens.known_sum, input_tokens);
    assert_eq!(
        totals.input_tokens.reported_responses,
        completed_responses
    );
    assert!(!totals.input_tokens.overflowed);
    assert_eq!(totals.output_tokens.known_sum, output_tokens);
    assert_eq!(
        totals.output_tokens.reported_responses,
        completed_responses
    );
    assert!(!totals.output_tokens.overflowed);
}

fn provider_extra(badge: &str) -> Map<String, Value> {
    let mut extra = Map::new();
    extra.insert("badge".to_string(), json!(badge));
    extra
}

fn assert_no_private_extras(message: &DialogMessage) {
    assert!(
        !message.extra.contains_key(BGTASK_KEY),
        "private background acknowledgement leaked into provider input"
    );
    assert!(
        !message.extra.contains_key(BGTASK_REPORT_KEY),
        "private background report leaked into provider input"
    );
    assert!(
        !message.extra.contains_key(TOOL_PRESENTATION_KEY),
        "display metadata leaked into provider input"
    );
}

async fn await_completion_excluding(
    completed: &mut EventReceiver<TurnCompletedEvent>,
    ignored: &[TurnId],
) -> TurnCompletedEvent {
    loop {
        let envelope = completed
            .recv()
            .await
            .expect("turn completion channel remains open");
        if ignored.iter().all(|turn| *turn != envelope.payload.turn_id) {
            return (*envelope.payload).clone();
        }
    }
}

/// `PROTO-API-01`, `PROTO-API-04`, `PROTO-API-05`, `PROTO-API-13`, `TOOL-API-02`,
/// `TOOL-API-03`, `AGT-API-04`: auto transfer at the configured threshold yields the original
/// acknowledgement row (no final body, no result callback), persists an independent System
/// report carrying the accepted provider extra, renders the report only through the provider
/// callback, and wakes an idle root agent for one fresh autonomous continuation. At the provider
/// boundary the non-positional provider receives the labelled user notice at the report's
/// position while durable history keeps the canonical `Role::System` row and only the original
/// user input.
#[tokio::test]
async fn auto_threshold_ack_report_rendering_and_idle_continuation() {
    const OUTPUT: &str = "final-bg-output";
    const BADGE: &str = "rendered-badge";
    const AUTO_AFTER_MS: u64 = 25;
    const WAKE_DELAY_MS: u64 = 60;
    const INITIAL_INPUT: &str = "start auto background work";
    const INITIAL_FINAL: &str = "initial-turn-final";
    const CONTINUATION_FINAL: &str = "continuation-final";

    let temporary = tempfile::tempdir().expect("create isolated data directory");
    let expected_extra = provider_extra(BADGE);
    let rendered = format!("RENDERED:{OUTPUT}:{BADGE}\nline-two\nline-three");
    let tool = Arc::new(ManagedTool::new(OUTPUT, expected_extra.clone()));
    let provider = Arc::new(ScriptedProvider::new(
        PROVIDER_ID,
        Box::new(|_request, index| match index {
            0 => Ok(tool_call_response(
                "calling managed tool",
                vec![tool_call(
                    "bg-call",
                    TOOL_NAME,
                    json!({
                        "description": "auto background job",
                        "bgtask": {
                            "mode": "auto",
                            "id": "auto-job",
                            "policy": "always",
                        }
                    }),
                )],
            )),
            1 => Ok(text_response(INITIAL_FINAL)),
            _ => Ok(text_response(CONTINUATION_FINAL)),
        }),
    ));
    let mut scenario = start_scenario(
        temporary.path(),
        AUTO_AFTER_MS,
        WAKE_DELAY_MS,
        Arc::clone(&provider),
        Arc::clone(&tool),
    )
    .await;
    let session_id = create_session(&scenario.controller, &scenario.root).await;
    let root_agent_id = AgentId::new(format!("{}.agent-0", session_id.0));
    let initial_turn = TurnId::new("auto-bg-initial");

    let initial = tokio::time::timeout(
        Duration::from_secs(5),
        scenario.controller.submit_turn_and_wait(
            operation(&scenario.root),
            &session_id,
            initial_turn.clone(),
            INITIAL_INPUT.to_string(),
            Vec::new(),
            ROOT_SOURCE.to_string(),
            None,
        ),
    )
    .await
    .expect("initial turn deadline")
    .expect("initial turn result");
    assert_eq!(initial.outcome.turn.status, TurnCompletionStatus::Completed);
    assert_eq!(initial.outcome.turn.final_content.as_deref(), Some(INITIAL_FINAL));
    assert!(
        tool.started.is_open(),
        "managed tool was started before the auto threshold transferred it"
    );
    assert!(
        !tool.release.is_open(),
        "the blocked tool must still be running after the acknowledgement"
    );
    assert_eq!(
        provider.requests().len(),
        2,
        "the initial turn completes on the acknowledgement instead of waiting for the tool"
    );

    tool.release.open();
    let continuation_ignored = [initial_turn.clone()];
    let continuation = tokio::time::timeout(Duration::from_secs(5), async {
        await_completion_excluding(&mut scenario.completed, &continuation_ignored).await
    })
    .await
    .expect("idle root continuation completes within the deadline");
    assert_eq!(continuation.status, TurnCompletionStatus::Completed);
    assert_eq!(continuation.agent_id, root_agent_id);
    assert_eq!(
        continuation.final_content.as_deref(),
        Some(CONTINUATION_FINAL)
    );
    assert_eq!(
        continuation.operation_id, None,
        "autonomous continuation carries no operation correlation"
    );

    let duplicate_ignored = [initial_turn.clone(), continuation.turn_id.clone()];
    let duplicate = tokio::time::timeout(Duration::from_millis(WAKE_DELAY_MS * 3), async {
        await_completion_excluding(&mut scenario.completed, &duplicate_ignored).await
    })
    .await;
    assert!(
        duplicate.is_err(),
        "one terminal report dispatches exactly one autonomous continuation"
    );

    let requests = provider.requests();
    assert_eq!(
        requests.len(),
        3,
        "provider calls are the initial tool iteration, its final reply, and one continuation"
    );
    assert_eq!(requests[0].messages.len(), 1);
    assert_eq!(requests[0].messages[0].role, Role::User);
    assert_eq!(requests[0].messages[0].content, INITIAL_INPUT);
    assert!(requests[0]
        .tools
        .iter()
        .any(|definition| definition.name == TOOL_NAME));
    assert!(requests[0]
        .tools
        .iter()
        .any(|definition| definition.name == "bgtask_wait"));

    let ack_request = &requests[1];
    assert_eq!(
        ack_request
            .messages
            .iter()
            .map(|message| message.role)
            .collect::<Vec<_>>(),
        vec![Role::User, Role::Assistant, Role::Tool]
    );
    let request_ack = ack_request
        .messages
        .iter()
        .find(|message| {
            message.role == Role::Tool && message.tool_call_id.as_deref() == Some("bg-call")
        })
        .expect("acknowledgement row in the second provider request");
    assert!(request_ack
        .content
        .contains("Background task `auto-job` moved to background after Auto timeout elapsed: auto background job"));
    assert!(!request_ack.content.contains(OUTPUT));
    assert_no_private_extras(request_ack);

    let continuation_request = &requests[2];
    assert_eq!(
        continuation_request
            .messages
            .iter()
            .map(|message| message.role)
            .collect::<Vec<_>>(),
        vec![
            Role::User,
            Role::Assistant,
            Role::Tool,
            Role::Assistant,
            Role::User
        ],
        "a non-positional provider receives the report as a labelled user notice at the same position"
    );
    assert_eq!(continuation_request.messages[0].content, INITIAL_INPUT);
    assert_eq!(
        continuation_request
            .messages
            .iter()
            .filter(|message| message.content == INITIAL_INPUT)
            .count(),
        1,
        "the only submitted user input appears once at the provider boundary"
    );
    let projected_report = continuation_request
        .messages
        .last()
        .expect("projected report notice in continuation request");
    assert_eq!(projected_report.role, Role::User);
    assert!(
        projected_report
            .content
            .starts_with("[Turn injection auto-job from background_task]\nBackground task report\ntask: auto-job"),
        "non-positional projection must label the report notice: {}",
        projected_report.content
    );
    assert!(projected_report.content.contains(OUTPUT));
    assert!(!projected_report.content.contains("RENDERED:"));
    let projected_report_content = projected_report.content.clone();
    for message in &continuation_request.messages {
        assert_no_private_extras(message);
    }
    assert!(
        continuation_request
            .messages
            .iter()
            .all(|message| message.role != Role::System),
        "the provider boundary projects the marked report out of System"
    );
    let continuation_json =
        serde_json::to_string(continuation_request).expect("serialize continuation request");
    assert!(
        !continuation_json.contains(BADGE),
        "accepted provider display extra must not enter LLM input"
    );
    assert!(!continuation_json.contains("RENDERED:"));

    let messages = scenario
        .controller
        .load_session_messages(&session_id)
        .await
        .expect("load stored root history");
    assert_eq!(messages.len(), 6);
    assert_eq!(
        messages.iter().map(|message| message.role).collect::<Vec<_>>(),
        vec![
            Role::User,
            Role::Assistant,
            Role::Tool,
            Role::Assistant,
            Role::System,
            Role::Assistant
        ]
    );
    assert_eq!(messages[0].content, INITIAL_INPUT);
    assert_eq!(messages[3].content, INITIAL_FINAL);
    assert_eq!(messages[5].content, CONTINUATION_FINAL);
    assert_eq!(
        messages
            .iter()
            .filter(|message| message.role == Role::User)
            .count(),
        1,
        "stored history contains only the original user input"
    );

    let stored_ack_message = &messages[2];
    let stored_ack = stored_ack_message
        .bg_task_ack()
        .expect("durable background acknowledgement");
    assert_eq!(stored_ack.task_id, BgTaskId::new("auto-job"));
    assert_eq!(stored_ack.description, "auto background job");
    assert_eq!(stored_ack.policy, BgTaskPolicy::Always);
    assert_eq!(stored_ack.origin.tool_name, TOOL_NAME);
    assert_eq!(stored_ack.origin.call_id, "bg-call");
    assert_eq!(stored_ack_message.content, stored_ack.tool_result().output);
    assert!(!stored_ack_message.content.contains(OUTPUT));
    let ack_metadata = stored_ack_message
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object)
        .expect("persisted acknowledgement presentation metadata");
    assert_eq!(
        ack_metadata.get("status").and_then(Value::as_str),
        Some("backgrounded")
    );
    assert_eq!(
        ack_metadata.get("target").and_then(Value::as_str),
        Some("managed target")
    );
    assert_eq!(
        ack_metadata.get("execution_id").and_then(Value::as_str),
        Some(stored_ack.origin.execution_id.as_str())
    );
    assert_eq!(
        ack_metadata.get("display_eligible").and_then(Value::as_bool),
        Some(false)
    );
    assert!(!ack_metadata.contains_key("provider_extra"));
    assert!(!ack_metadata.contains_key("display_id"));
    assert!(!ack_metadata.contains_key("result_markdown"));
    assert!(!ack_metadata.contains_key("result_max_lines"));
    assert!(!ack_metadata.contains_key("result_segments"));
    assert!(!ack_metadata.contains_key("result_header_suffix"));

    let stored_report_message = &messages[4];
    assert_eq!(stored_report_message.role, Role::System);
    assert!(stored_report_message.content.contains("auto-job"));
    assert!(stored_report_message.content.contains(OUTPUT));
    assert!(!stored_report_message.content.contains("RENDERED:"));
    assert_eq!(
        projected_report_content,
        format!(
            "[Turn injection auto-job from background_task]\n{}",
            stored_report_message.content
        ),
        "the provider boundary notice carries the canonical durable System report body"
    );
    let stored_report = stored_report_message
        .bg_task_report()
        .expect("durable System report");
    assert_eq!(stored_report.task_id, BgTaskId::new("auto-job"));
    assert_eq!(stored_report.status, BgTaskStatus::Succeeded);
    assert_eq!(stored_report.target.as_deref(), Some("managed target"));
    assert_eq!(stored_report.origin, stored_ack.origin);
    assert_eq!(
        stored_report.result.as_ref().map(|result| result.output.as_str()),
        Some(OUTPUT)
    );
    assert_eq!(stored_report.provider_extra.as_ref(), Some(&expected_extra));
    assert_eq!(stored_report.display_id.as_deref(), Some(TOOL_DISPLAY_ID));
    assert!(stored_report.display_eligible);
    assert!(!stored_report.hook_rewritten);
    let stored_report_json = serde_json::to_string(
        stored_report_message
            .extra
            .get(BGTASK_REPORT_KEY)
            .expect("private report provenance"),
    )
    .expect("serialize report provenance");
    assert!(stored_report_json.contains(BADGE));
    assert!(!stored_report_json.contains("RENDERED:"));

    let ack_execution_id = stored_report.origin.execution_id.clone();
    let report_execution_id = stored_report.presentation_execution_id();
    assert!(report_execution_id.starts_with(BGTASK_REPORT_EXECUTION_PREFIX));
    assert_ne!(report_execution_id, ack_execution_id);

    let page = scenario
        .controller
        .list_tool_presentations(&session_id, None, 100)
        .await
        .expect("list tool presentations")
        .expect("tool presentation listing supported");
    assert_eq!(
        page.items.len(),
        2,
        "the acknowledgement row and the independent report row project once each"
    );
    let listed_ack = page
        .items
        .iter()
        .find(|row| row.execution_id == ack_execution_id)
        .expect("acknowledgement row listed");
    assert_eq!(listed_ack.status, ToolPresentationStatus::Backgrounded);
    assert_eq!(listed_ack.target.as_deref(), Some("managed target"));
    assert!(listed_ack.result_segments.is_empty());
    assert_eq!(listed_ack.result_header_suffix, None);
    assert!(!listed_ack.hook_rewritten);
    assert_eq!(listed_ack.content, None);
    let listed_report = page
        .items
        .iter()
        .find(|row| row.execution_id == report_execution_id)
        .expect("report row listed");
    assert_eq!(listed_report.status, ToolPresentationStatus::Succeeded);
    assert_eq!(listed_report.call_id, "bg-call");
    assert_eq!(listed_report.name, TOOL_NAME);
    assert_eq!(listed_report.target.as_deref(), Some("managed target"));
    assert!(listed_report.result_segments.is_empty());
    assert_eq!(listed_report.result_header_suffix, None);
    assert!(!listed_report.hook_rewritten);

    let ack_detail = scenario
        .controller
        .view_tool_presentation(&session_id, &ack_execution_id, 0, 16_384)
        .await
        .expect("view acknowledgement presentation")
        .expect("acknowledgement detail");
    assert_eq!(
        ack_detail.presentation.status,
        ToolPresentationStatus::Backgrounded
    );
    assert_eq!(
        ack_detail.presentation.target.as_deref(),
        Some("managed target")
    );
    assert!(ack_detail.presentation.result_segments.is_empty());
    assert_eq!(ack_detail.presentation.result_header_suffix, None);
    assert!(!ack_detail.presentation.hook_rewritten);

    let report_detail = scenario
        .controller
        .view_tool_presentation(&session_id, &report_execution_id, 0, 16_384)
        .await
        .expect("view report presentation")
        .expect("report detail");
    assert_eq!(
        report_detail.presentation.status,
        ToolPresentationStatus::Succeeded
    );
    assert_eq!(
        report_detail.presentation.target.as_deref(),
        Some("managed target")
    );
    assert_eq!(
        report_detail.presentation.result_segments.as_slice(),
        &[rcode_protocol::ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: rendered.clone(),
            max_lines: NonZeroU16::new(2),
        }]
    );
    assert_eq!(
        report_detail.presentation.result_header_suffix.as_deref(),
        Some("rendered suffix")
    );
    assert!(!report_detail.presentation.hook_rewritten);
    assert_eq!(
        report_detail.presentation.content.as_deref(),
        Some(OUTPUT)
    );

    let render_calls = tool.render_calls();
    assert!(
        !render_calls.is_empty(),
        "the report row renders through the bound provider callback"
    );
    for call in &render_calls {
        assert_eq!(call.call_id, "bg-call");
        assert_eq!(
            call.output, OUTPUT,
            "the original acknowledgement row never invokes the result callback"
        );
        assert_eq!(
            call.extra.as_ref(),
            Some(&expected_extra),
            "report rendering uses the accepted provider extra"
        );
    }

    let replay = scenario
        .controller
        .load_session_replay(&session_id, 0)
        .await
        .expect("load session replay")
        .expect("session replay supported");
    assert_eq!(replay.root_messages.len(), 6);
    assert_eq!(
        replay
            .root_messages
            .iter()
            .map(|message| message.role)
            .collect::<Vec<_>>(),
        vec![
            Role::User,
            Role::Assistant,
            Role::Tool,
            Role::Assistant,
            Role::System,
            Role::Assistant
        ]
    );
    let replay_ack_index = replay
        .root_messages
        .iter()
        .position(|message| {
            message.role == Role::Tool && message.tool_call_id.as_deref() == Some("bg-call")
        })
        .expect("acknowledgement row in replay");
    let replay_report_index = replay
        .root_messages
        .iter()
        .position(|message| message.role == Role::System)
        .expect("report row in replay");
    let replayed_result = replay
        .tool_results
        .get(&replay_report_index)
        .expect("report row carries callback result display");
    assert_eq!(
        replayed_result.segments.as_slice(),
        &[rcode_protocol::ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: rendered.clone(),
            max_lines: NonZeroU16::new(2),
        }]
    );
    assert_eq!(
        replayed_result.header_suffix.as_deref(),
        Some("rendered suffix")
    );
    assert!(
        !replay.tool_results.contains_key(&replay_ack_index),
        "the acknowledgement row renders no callback frame"
    );
    for message in &replay.root_messages {
        assert!(
            !message.extra.contains_key(BGTASK_KEY),
            "replay copies strip private background acknowledgements"
        );
        assert!(
            !message.extra.contains_key(BGTASK_REPORT_KEY),
            "replay copies strip private background reports"
        );
    }
    let replay_json =
        serde_json::to_string(&replay.root_messages).expect("serialize replay root messages");
    assert!(
        !replay_json.contains(BADGE),
        "private provider extra must not leak on replay"
    );
    assert!(!replay_json.contains("\"provider_extra\""));
    assert!(!replay_json.contains("\"bgtask_report\""));

    scenario.stop().await;
}

/// `TOOL-API-03`, `TOOL-API-02`, `AGT-API-04`: explicit `foreground` mode never transfers even
/// when the tool outlives the configured auto threshold; the real result stays on the original
/// paired row, no report/acknowledgement record is written, and no autonomous wake is scheduled.
#[tokio::test]
async fn forced_foreground_ignores_auto_threshold_and_never_wakes() {
    const OUTPUT: &str = "final-fg-output";
    const BADGE: &str = "foreground-badge";
    const AUTO_AFTER_MS: u64 = 20;
    const WAKE_DELAY_MS: u64 = 60;
    const INPUT: &str = "run forced foreground work";
    const FINAL: &str = "foreground-turn-final";

    let temporary = tempfile::tempdir().expect("create isolated data directory");
    let tool = Arc::new(ManagedTool::new(OUTPUT, provider_extra(BADGE)));
    let provider = Arc::new(ScriptedProvider::new(
        PROVIDER_ID,
        Box::new(|_request, index| match index {
            0 => Ok(tool_call_response(
                "calling foreground tool",
                vec![tool_call(
                    "fg-call",
                    TOOL_NAME,
                    json!({
                        "description": "foreground job",
                        "bgtask": {
                            "mode": "foreground",
                        }
                    }),
                )],
            )),
            1 => Ok(text_response(FINAL)),
            _ => Ok(text_response("unexpected-autonomous-call")),
        }),
    ));
    let mut scenario = start_scenario(
        temporary.path(),
        AUTO_AFTER_MS,
        WAKE_DELAY_MS,
        Arc::clone(&provider),
        Arc::clone(&tool),
    )
    .await;
    let session_id = create_session(&scenario.controller, &scenario.root).await;
    let turn_id = TurnId::new("fg-bg-turn");

    let release_tool = Arc::clone(&tool);
    let releaser = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(5), release_tool.started.wait())
            .await
            .expect("managed foreground tool starts before the release deadline");
        // Outlive the auto threshold while foreground execution remains explicitly forced.
        tokio::time::sleep(Duration::from_millis(AUTO_AFTER_MS * 3)).await;
        release_tool.release.open();
    });
    let completed = tokio::time::timeout(
        Duration::from_secs(5),
        scenario.controller.submit_turn_and_wait(
            operation(&scenario.root),
            &session_id,
            turn_id.clone(),
            INPUT.to_string(),
            Vec::new(),
            ROOT_SOURCE.to_string(),
            None,
        ),
    )
    .await
    .expect("foreground turn deadline")
    .expect("foreground turn result");
    tokio::time::timeout(Duration::from_secs(5), releaser)
        .await
        .expect("foreground release task deadline")
        .expect("release task joins");
    assert_eq!(completed.outcome.turn.status, TurnCompletionStatus::Completed);
    assert_eq!(completed.outcome.turn.final_content.as_deref(), Some(FINAL));
    assert_eq!(provider.requests().len(), 2);

    let foreground_ignored = [turn_id.clone()];
    let no_wake = tokio::time::timeout(Duration::from_millis(WAKE_DELAY_MS * 3), async {
        await_completion_excluding(&mut scenario.completed, &foreground_ignored).await
    })
    .await;
    assert!(
        no_wake.is_err(),
        "forced foreground execution schedules no autonomous wake"
    );
    assert_eq!(provider.requests().len(), 2);

    let requests = provider.requests();
    let tool_request = &requests[1];
    let tool_row = tool_request
        .messages
        .iter()
        .find(|message| {
            message.role == Role::Tool && message.tool_call_id.as_deref() == Some("fg-call")
        })
        .expect("real foreground tool result in the next provider request");
    assert_eq!(tool_row.content, OUTPUT);
    assert!(tool_row.bg_task_ack().is_none());
    assert!(tool_row.bg_task_report().is_none());
    for message in &tool_request.messages {
        assert_no_private_extras(message);
        assert!(message.bg_task_ack().is_none());
        assert!(message.bg_task_report().is_none());
    }
    assert!(!tool_request
        .messages
        .iter()
        .any(|message| message.role == Role::System));

    let messages = scenario
        .controller
        .load_session_messages(&session_id)
        .await
        .expect("load stored root history");
    assert_eq!(messages.len(), 4);
    assert_eq!(
        messages.iter().map(|message| message.role).collect::<Vec<_>>(),
        vec![Role::User, Role::Assistant, Role::Tool, Role::Assistant]
    );
    assert_eq!(messages[0].content, INPUT);
    assert_eq!(messages[2].content, OUTPUT);
    assert_eq!(messages[3].content, FINAL);
    for message in &messages {
        assert!(
            message.bg_task_ack().is_none(),
            "foreground execution writes no background acknowledgement"
        );
        assert!(
            message.bg_task_report().is_none(),
            "foreground execution writes no background report"
        );
        assert!(!message.extra.contains_key(BGTASK_KEY));
        assert!(!message.extra.contains_key(BGTASK_REPORT_KEY));
    }
    let tool_metadata = messages[2]
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object)
        .expect("foreground presentation metadata");
    assert_eq!(
        tool_metadata.get("status").and_then(Value::as_str),
        Some("succeeded")
    );

    let page = scenario
        .controller
        .list_tool_presentations(&session_id, None, 100)
        .await
        .expect("list tool presentations")
        .expect("tool presentation listing supported");
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].status, ToolPresentationStatus::Succeeded);
    assert_eq!(page.items[0].call_id, "fg-call");
    assert!(page.items[0].result_segments.is_empty());
    assert_eq!(page.items[0].result_header_suffix, None);

    scenario.stop().await;
}

/// `TOOL-API-04`, `AGT-API-04`, `PROTO-API-04`, `PROTO-API-06`, `PROTO-API-13`: a model-issued
/// `bgtask_wait` consumes the terminal snapshot of a running managed task; the durable System
/// report is still persisted independently, but the consumed result suppresses the extra
/// autonomous wake for the quiet window. Live and persisted list/detail rows link the wait
/// result to the exact report presentation identity, the report renders once through the real
/// provider callback with no injected tokens, and the response ledger intervals stay stable.
#[tokio::test]
async fn wait_consumption_suppresses_extra_wake_but_keeps_report() {
    const OUTPUT: &str = "final-wait-output";
    const BADGE: &str = "wait-badge";
    const AUTO_AFTER_MS: u64 = 30_000;
    const WAKE_DELAY_MS: u64 = 250;
    const START_INPUT: &str = "start wait background work";
    const WAIT_INPUT: &str = "wait for background job";
    const FIRST_FINAL: &str = "wait-turn-one-final";
    const SECOND_FINAL: &str = "wait-turn-two-final";

    let temporary = tempfile::tempdir().expect("create isolated data directory");
    let expected_extra = provider_extra(BADGE);
    let rendered = format!("RENDERED:{OUTPUT}:{BADGE}\nline-two\nline-three");
    let tool = Arc::new(ManagedTool::new(OUTPUT, expected_extra.clone()));
    let provider = Arc::new(
        ScriptedProvider::new(
            PROVIDER_ID,
            Box::new(|_request, index| match index {
                0 => Ok(measured_tool_call_response(
                    "starting background tool",
                    vec![tool_call(
                        "bg-wait-call",
                        TOOL_NAME,
                        json!({
                            "description": "wait background job",
                            "bgtask": {
                                "mode": "background",
                                "id": "wait-job",
                                "policy": "always",
                            }
                        }),
                    )],
                    10,
                    4,
                )),
                1 => Ok(measured_text_response(FIRST_FINAL, 20, 6)),
                2 => Ok(measured_tool_call_response(
                    "waiting for managed task",
                    vec![tool_call(
                        "wait-call",
                        "bgtask_wait",
                        json!({ "id": "wait-job" }),
                    )],
                    30,
                    8,
                )),
                3 => Ok(measured_text_response(SECOND_FINAL, 40, 10)),
                _ => Ok(text_response("unexpected-autonomous-call")),
            }),
        )
        .with_positional_system_injection(true),
    );
    let mut scenario = start_scenario(
        temporary.path(),
        AUTO_AFTER_MS,
        WAKE_DELAY_MS,
        Arc::clone(&provider),
        Arc::clone(&tool),
    )
    .await;
    let session_id = create_session(&scenario.controller, &scenario.root).await;
    let root_agent_id = AgentId::new(format!("{}.agent-0", session_id.0));
    let first_turn = TurnId::new("wait-bg-first-turn");
    let second_turn = TurnId::new("wait-bg-second-turn");
    let mut presentation_completed = scenario
        .root
        .event_bus()
        .subscribe(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("subscribe to tool presentation completions");

    let first = tokio::time::timeout(
        Duration::from_secs(5),
        scenario.controller.submit_turn_and_wait(
            operation(&scenario.root),
            &session_id,
            first_turn.clone(),
            START_INPUT.to_string(),
            Vec::new(),
            ROOT_SOURCE.to_string(),
            None,
        ),
    )
    .await
    .expect("first turn deadline")
    .expect("first turn result");
    assert_eq!(first.outcome.turn.status, TurnCompletionStatus::Completed);
    assert_eq!(first.outcome.turn.final_content.as_deref(), Some(FIRST_FINAL));
    assert_eq!(first.outcome.turn.total_usage.input_tokens, 30);
    assert_eq!(first.outcome.turn.total_usage.output_tokens, 10);
    let first_metrics = first
        .outcome
        .turn
        .turn_metrics
        .clone()
        .expect("first completion carries trusted metrics");
    assert!(first_metrics.record.response_ledger);
    assert_eq!(first_metrics.record.agent_id, root_agent_id);
    assert_eq!(first_metrics.record.turn_id, first_turn);
    assert_eq!(
        first_metrics.record.status,
        TurnCompletionStatus::Completed
    );
    assert_eq!(first_metrics.total_tokens, Some(40));
    assert_eq!(first_metrics.record.intervals.len(), 2);
    first_metrics
        .record
        .validate_intervals()
        .expect("first turn carries ordered response intervals");
    assert_response_totals(&first_metrics.record.totals, 2, 30, 10);
    assert_response_totals(&first_metrics.record.intervals[0].totals, 1, 10, 4);
    assert_eq!(first_metrics.record.intervals[0].index, 0);
    assert_eq!(
        first_metrics.record.intervals[0].record_id,
        first_metrics.record.record_id
    );
    let ack_execution_id = first_metrics.record.intervals[0]
        .tool_execution_id
        .clone()
        .expect("background tool interval carries its exact invocation identity");
    assert_eq!(first_metrics.record.intervals[1].index, 1);
    assert_eq!(
        first_metrics.record.intervals[1].record_id,
        first_metrics.record.record_id
    );
    assert!(first_metrics.record.intervals[1].tool_execution_id.is_none());
    assert_response_totals(&first_metrics.record.intervals[1].totals, 1, 20, 6);
    let first_record = first_metrics.record.clone();
    tokio::time::timeout(Duration::from_secs(5), tool.started.wait())
        .await
        .expect("managed background tool starts within the deadline");
    assert!(!tool.release.is_open());

    let mut tool_started = scenario
        .root
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)
        .expect("subscribe to raw tool starts");
    let second_controller = Arc::clone(&scenario.controller);
    let second_root = scenario.root.clone();
    let second_session = session_id.clone();
    let second_turn_id = second_turn.clone();
    let second = tokio::spawn(async move {
        second_controller
            .submit_turn_and_wait(
                operation(&second_root),
                &second_session,
                second_turn_id,
                WAIT_INPUT.to_string(),
                Vec::new(),
                ROOT_SOURCE.to_string(),
                None,
            )
            .await
    });
    let wait_call = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let envelope = tool_started
                .recv()
                .await
                .expect("tool start observations remain open");
            if envelope.payload.call.name == "bgtask_wait" {
                break (*envelope.payload).clone();
            }
        }
    })
    .await
    .expect("bgtask_wait starts within the deadline");
    assert_eq!(wait_call.call.id, "wait-call");
    assert_eq!(
        wait_call.call.arguments.get("id"),
        Some(&json!("wait-job"))
    );

    // While the wait tool is still pending, passive inspection exposes the persisted ack and
    // the live wait invocation together, without premature links or callback rendering.
    let live_page = tokio::time::timeout(
        Duration::from_secs(5),
        scenario
            .controller
            .list_tool_presentations(&session_id, None, 100),
    )
    .await
    .expect("live tool presentation list deadline")
    .expect("live tool presentation list")
    .expect("tool presentation listing supported");
    assert_eq!(
        live_page.items.len(),
        2,
        "persisted acknowledgement and live wait invocation are visible together"
    );
    assert!(live_page
        .items
        .iter()
        .all(|item| item.content.is_none() && item.turn_interval.is_none()));
    assert!(live_page
        .items
        .iter()
        .all(|item| item.consumed_report_execution_ids.is_empty()));
    let live_ack = live_page
        .items
        .iter()
        .find(|item| item.call_id == "bg-wait-call")
        .expect("persisted acknowledgement visible while the wait runs");
    assert_eq!(live_ack.execution_id, ack_execution_id);
    assert_eq!(live_ack.status, ToolPresentationStatus::Backgrounded);
    let live_wait = live_page
        .items
        .iter()
        .find(|item| item.call_id == "wait-call")
        .expect("live wait invocation listed while running");
    assert_eq!(live_wait.status, ToolPresentationStatus::Running);
    assert_eq!(live_wait.name, "bgtask_wait");
    let live_wait_execution_id = live_wait.execution_id.clone();
    assert_ne!(live_wait_execution_id, ack_execution_id);
    let live_wait_detail = tokio::time::timeout(
        Duration::from_secs(5),
        scenario.controller.view_tool_presentation(
            &session_id,
            &live_wait_execution_id,
            0,
            16_384,
        ),
    )
    .await
    .expect("live wait presentation detail deadline")
    .expect("live wait presentation detail")
    .expect("tool presentation detail supported");
    assert_eq!(
        live_wait_detail.presentation.status,
        ToolPresentationStatus::Running
    );
    assert_eq!(live_wait_detail.presentation.content, None);
    assert!(live_wait_detail
        .presentation
        .consumed_report_execution_ids
        .is_empty());
    assert_eq!(live_wait_detail.presentation.turn_interval, None);
    assert_eq!(live_wait_detail.next_offset_chars, None);

    // Release the managed task only after the wait tool has started; the wait consumes the
    // terminal snapshot, which must suppress the extra automatic wake even though the report is
    // still persisted.
    tool.release.open();
    let second_completed = tokio::time::timeout(Duration::from_secs(5), second)
        .await
        .expect("second turn deadline")
        .expect("second turn task joins")
        .expect("second turn result");
    assert_eq!(second_completed.outcome.turn.status, TurnCompletionStatus::Completed);
    assert_eq!(
        second_completed.outcome.turn.final_content.as_deref(),
        Some(SECOND_FINAL)
    );
    assert_eq!(second_completed.outcome.turn.total_usage.input_tokens, 70);
    assert_eq!(second_completed.outcome.turn.total_usage.output_tokens, 18);
    let second_metrics = second_completed
        .outcome
        .turn
        .turn_metrics
        .clone()
        .expect("second completion carries trusted metrics");
    assert!(second_metrics.record.response_ledger);
    assert_eq!(second_metrics.record.agent_id, root_agent_id);
    assert_eq!(second_metrics.record.turn_id, second_turn);
    assert_eq!(
        second_metrics.record.status,
        TurnCompletionStatus::Completed
    );
    assert_eq!(second_metrics.total_tokens, Some(88));
    assert_eq!(second_metrics.record.intervals.len(), 2);
    second_metrics
        .record
        .validate_intervals()
        .expect("second turn carries ordered response intervals");
    assert_response_totals(&second_metrics.record.totals, 2, 70, 18);
    assert_response_totals(&second_metrics.record.intervals[0].totals, 1, 30, 8);
    assert_eq!(second_metrics.record.intervals[0].index, 0);
    assert_eq!(
        second_metrics.record.intervals[0].record_id,
        second_metrics.record.record_id
    );
    assert_eq!(
        second_metrics.record.intervals[0]
            .tool_execution_id
            .as_deref(),
        Some(live_wait_execution_id.as_str())
    );
    assert_eq!(second_metrics.record.intervals[1].index, 1);
    assert_eq!(
        second_metrics.record.intervals[1].record_id,
        second_metrics.record.record_id
    );
    assert!(second_metrics.record.intervals[1].tool_execution_id.is_none());
    assert_response_totals(&second_metrics.record.intervals[1].totals, 1, 40, 10);
    let second_record = second_metrics.record.clone();

    let (live_wait_presentation, live_report_presentation) =
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut wait_presentation = None;
            let mut report_presentation = None;
            while wait_presentation.is_none() || report_presentation.is_none() {
                let envelope = presentation_completed
                    .recv()
                    .await
                    .expect("tool presentation completion channel remains open");
                let presentation = (*envelope.payload).clone();
                if presentation.call_id == "wait-call"
                    && presentation.execution_id.as_str() == live_wait_execution_id.as_str()
                {
                    wait_presentation = Some(presentation);
                } else if presentation
                    .execution_id
                    .starts_with(BGTASK_REPORT_EXECUTION_PREFIX)
                {
                    report_presentation = Some(presentation);
                }
            }
            (
                wait_presentation.expect("live wait presentation completion"),
                report_presentation.expect("live report presentation completion"),
            )
        })
        .await
        .expect("live wait and report presentation completions within the deadline");
    assert_eq!(
        live_wait_presentation.status,
        ToolPresentationStatus::Succeeded
    );
    assert_eq!(live_wait_presentation.execution_id, live_wait_execution_id);
    assert_eq!(live_wait_presentation.call_id, "wait-call");
    assert_eq!(live_wait_presentation.name, "bgtask_wait");
    assert_eq!(
        live_wait_presentation.turn_interval.as_ref(),
        Some(&second_record.intervals[0]),
        "live wait presentation carries the exact frozen response interval"
    );
    assert_eq!(live_wait_presentation.consumed_report_execution_ids.len(), 1);
    assert!(live_wait_presentation.consumed_report_execution_ids[0]
        .starts_with(BGTASK_REPORT_EXECUTION_PREFIX));
    assert_eq!(
        live_report_presentation.status,
        ToolPresentationStatus::Succeeded
    );
    assert_eq!(live_report_presentation.call_id, "bg-wait-call");
    assert_eq!(live_report_presentation.name, TOOL_NAME);
    assert_eq!(live_report_presentation.title, "wait background job");
    assert_eq!(live_report_presentation.turn_interval, None);
    assert_eq!(
        live_report_presentation.content.as_deref(),
        Some(OUTPUT)
    );
    assert_eq!(
        live_report_presentation.result_segments.as_slice(),
        &[rcode_protocol::ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: rendered.clone(),
            max_lines: NonZeroU16::new(2),
        }]
    );
    assert_eq!(
        live_report_presentation.result_header_suffix.as_deref(),
        Some("rendered suffix")
    );
    assert!(!live_report_presentation.hook_rewritten);

    let messages = scenario
        .controller
        .load_session_messages(&session_id)
        .await
        .expect("load stored root history");
    assert_eq!(messages.len(), 9);
    assert_eq!(
        messages
            .iter()
            .map(|message| message.role)
            .collect::<Vec<_>>(),
        vec![
            Role::User,
            Role::Assistant,
            Role::Tool,
            Role::Assistant,
            Role::User,
            Role::Assistant,
            Role::Tool,
            Role::System,
            Role::Assistant
        ],
        "the wait result precedes the independent report before the final answer"
    );
    assert_eq!(
        messages
            .iter()
            .filter(|message| message.role == Role::User)
            .map(|message| message.content.as_str())
            .collect::<Vec<_>>(),
        vec![START_INPUT, WAIT_INPUT],
        "stored history contains only the two submitted user inputs"
    );
    let wait_result_index = messages
        .iter()
        .position(|message| {
            message.role == Role::Tool && message.tool_call_id.as_deref() == Some("wait-call")
        })
        .expect("stored wait result row");
    let report_index = messages
        .iter()
        .position(|message| message.role == Role::System)
        .expect("stored independent report row");
    assert!(
        wait_result_index < report_index,
        "the wait result updates durable links before the report lands"
    );

    let ack_index = messages
        .iter()
        .position(|message| {
            message
                .tool_calls
                .iter()
                .any(|call| call.id == "bg-wait-call")
        })
        .expect("assistant background tool call");
    let ack_row = messages
        .get(ack_index + 1)
        .expect("paired acknowledgement row");
    assert_eq!(ack_row.role, Role::Tool);
    assert_eq!(ack_row.tool_call_id.as_deref(), Some("bg-wait-call"));
    let ack = ack_row.bg_task_ack().expect("durable acknowledgement");
    assert_eq!(ack.task_id, BgTaskId::new("wait-job"));
    assert_eq!(ack.description, "wait background job");
    assert_eq!(ack.origin.execution_id, ack_execution_id);
    assert_eq!(ack_row.content, ack.tool_result_for_reason(rcode_protocol::BgTaskTransferReason::ExplicitBackground).output);
    assert!(!ack_row.content.contains(OUTPUT));

    let wait_index = messages
        .iter()
        .position(|message| {
            message
                .tool_calls
                .iter()
                .any(|call| call.id == "wait-call")
        })
        .expect("assistant wait call");
    let wait_result_row = messages
        .get(wait_index + 1)
        .expect("paired wait tool result");
    assert_eq!(wait_result_row.role, Role::Tool);
    assert_eq!(wait_result_row.tool_call_id.as_deref(), Some("wait-call"));
    assert!(wait_result_row.content.contains("wait-job"));
    assert!(wait_result_row.content.contains(OUTPUT));
    assert!(wait_result_row.bg_task_ack().is_none());
    assert!(!wait_result_row.extra.contains_key(BGTASK_KEY));

    let report_messages: Vec<&DialogMessage> = messages
        .iter()
        .filter(|message| message.role == Role::System)
        .collect();
    assert_eq!(
        report_messages.len(),
        1,
        "wait consumption never suppresses durable report persistence"
    );
    let stored_report = report_messages[0]
        .bg_task_report()
        .expect("valid durable System report");
    assert_eq!(stored_report.task_id, BgTaskId::new("wait-job"));
    assert_eq!(stored_report.description, "wait background job");
    assert_eq!(stored_report.status, BgTaskStatus::Succeeded);
    assert_eq!(stored_report.origin, ack.origin);
    assert_eq!(
        stored_report.result.as_ref().map(|result| result.output.as_str()),
        Some(OUTPUT)
    );
    assert_eq!(stored_report.provider_extra.as_ref(), Some(&expected_extra));
    let report_message = report_messages[0];
    assert!(report_message.tool_calls.is_empty());
    assert!(report_message.tool_call_id.is_none());
    assert!(
        !report_message.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY)
            && report_message.turn_display_anchor().is_none(),
        "the independent report carries no reply anchor"
    );
    let report_execution_id = format!(
        "{BGTASK_REPORT_EXECUTION_PREFIX}wait-job@{}",
        ack.origin.execution_id
    );
    assert_eq!(stored_report.presentation_execution_id(), report_execution_id);
    assert_ne!(report_execution_id, ack.origin.execution_id);
    assert_ne!(report_execution_id, live_wait_execution_id);
    assert_eq!(live_report_presentation.execution_id, report_execution_id);
    assert_eq!(
        live_wait_presentation.consumed_report_execution_ids,
        vec![report_execution_id.clone()]
    );
    let ack_metadata = ack_row
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object)
        .expect("acknowledgement presentation metadata");
    assert_eq!(
        ack_metadata.get("status").and_then(Value::as_str),
        Some("backgrounded")
    );
    assert!(!ack_metadata.contains_key("consumed_report_execution_ids"));
    let wait_metadata = wait_result_row
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object)
        .expect("wait result presentation metadata");
    assert_eq!(
        wait_metadata.get("execution_id").and_then(Value::as_str),
        Some(live_wait_execution_id.as_str())
    );
    assert_eq!(
        wait_metadata.get("status").and_then(Value::as_str),
        Some("succeeded")
    );
    assert_eq!(
        wait_metadata
            .get("consumed_report_execution_ids")
            .cloned(),
        Some(json!([report_execution_id.clone()])),
        "the wait result persists the exact ordered report presentation identity"
    );

    let first_final_message = messages
        .iter()
        .find(|message| message.role == Role::Assistant && message.content == FIRST_FINAL)
        .expect("stored first final reply");
    let first_final_anchor = first_final_message
        .turn_display_anchor()
        .expect("first final reply anchor");
    assert_eq!(first_final_anchor.kind, TurnDisplayAnchorKind::FinalReply);
    assert_eq!(first_final_anchor.record_id, first_record.record_id);
    assert_eq!(first_final_anchor.turn_id, first_turn);
    assert_eq!(first_final_anchor.interval_index, Some(1));
    let second_final_message = messages
        .iter()
        .find(|message| message.role == Role::Assistant && message.content == SECOND_FINAL)
        .expect("stored second final reply");
    let second_final_anchor = second_final_message
        .turn_display_anchor()
        .expect("second final reply anchor");
    assert_eq!(second_final_anchor.kind, TurnDisplayAnchorKind::FinalReply);
    assert_eq!(second_final_anchor.record_id, second_record.record_id);
    assert_eq!(second_final_anchor.turn_id, second_turn);
    assert_eq!(
        second_final_anchor.interval_index,
        Some(1),
        "injected report before the final answer does not shift its response interval"
    );

    let page = scenario
        .controller
        .list_tool_presentations(&session_id, None, 100)
        .await
        .expect("list persisted tool presentations")
        .expect("tool presentation listing supported");
    assert_eq!(
        page.items.len(),
        3,
        "acknowledgement, wait result and independent report project once each"
    );
    assert_eq!(page.items[0].execution_id, ack.origin.execution_id);
    assert_eq!(page.items[1].execution_id, live_wait_execution_id);
    assert_eq!(page.items[2].execution_id, report_execution_id);
    assert!(page
        .items
        .iter()
        .all(|item| item.content.is_none() && item.turn_interval.is_none()));
    let listed_ack = &page.items[0];
    assert_eq!(listed_ack.call_id, "bg-wait-call");
    assert_eq!(listed_ack.status, ToolPresentationStatus::Backgrounded);
    assert!(listed_ack.consumed_report_execution_ids.is_empty());
    assert!(listed_ack.result_segments.is_empty());
    assert_eq!(listed_ack.result_header_suffix, None);
    assert!(!listed_ack.hook_rewritten);
    let listed_wait = &page.items[1];
    assert_eq!(listed_wait.call_id, "wait-call");
    assert_eq!(listed_wait.name, "bgtask_wait");
    assert_eq!(listed_wait.status, ToolPresentationStatus::Succeeded);
    assert_eq!(
        listed_wait.consumed_report_execution_ids,
        vec![report_execution_id.clone()]
    );
    assert!(listed_wait.result_segments.is_empty());
    assert_eq!(listed_wait.result_header_suffix, None);
    let listed_report = &page.items[2];
    assert_eq!(listed_report.call_id, "bg-wait-call");
    assert_eq!(listed_report.name, TOOL_NAME);
    assert_eq!(listed_report.title, "wait background job");
    assert_eq!(listed_report.status, ToolPresentationStatus::Succeeded);
    assert!(listed_report.result_segments.is_empty());
    assert_eq!(listed_report.result_header_suffix, None);
    assert!(!listed_report.hook_rewritten);

    let ack_detail = scenario
        .controller
        .view_tool_presentation(&session_id, &ack.origin.execution_id, 0, 16_384)
        .await
        .expect("view persisted acknowledgement")
        .expect("acknowledgement detail");
    assert_eq!(
        ack_detail.presentation.status,
        ToolPresentationStatus::Backgrounded
    );
    assert_eq!(ack_detail.presentation.content, None);
    assert!(ack_detail
        .presentation
        .consumed_report_execution_ids
        .is_empty());
    assert_eq!(ack_detail.presentation.turn_interval, None);
    assert!(ack_detail.presentation.result_segments.is_empty());
    let wait_detail = scenario
        .controller
        .view_tool_presentation(&session_id, &live_wait_execution_id, 0, 16_384)
        .await
        .expect("view persisted wait result")
        .expect("wait detail");
    assert_eq!(
        wait_detail.presentation.status,
        ToolPresentationStatus::Succeeded
    );
    assert_eq!(wait_detail.presentation.call_id, "wait-call");
    let wait_detail_content = wait_detail
        .presentation
        .content
        .as_deref()
        .expect("wait detail exposes its canonical result body");
    assert!(wait_detail_content.contains("wait-job"));
    assert!(wait_detail_content.contains(OUTPUT));
    assert_eq!(
        wait_detail.presentation.consumed_report_execution_ids,
        vec![report_execution_id.clone()]
    );
    assert_eq!(wait_detail.presentation.turn_interval, None);
    let report_detail = scenario
        .controller
        .view_tool_presentation(&session_id, &report_execution_id, 0, 16_384)
        .await
        .expect("view persisted report")
        .expect("report detail");
    assert_eq!(
        report_detail.presentation.status,
        ToolPresentationStatus::Succeeded
    );
    assert_eq!(report_detail.presentation.call_id, "bg-wait-call");
    assert_eq!(report_detail.presentation.name, TOOL_NAME);
    assert_eq!(report_detail.presentation.title, "wait background job");
    assert_eq!(
        report_detail.presentation.content.as_deref(),
        Some(OUTPUT)
    );
    assert_eq!(
        report_detail.presentation.result_segments.as_slice(),
        &[rcode_protocol::ToolResultSegment {
            format: rcode_protocol::TextFormat::Markdown, text: rendered.clone(),
            max_lines: NonZeroU16::new(2),
        }]
    );
    assert_eq!(
        report_detail.presentation.result_header_suffix.as_deref(),
        Some("rendered suffix")
    );
    assert_eq!(report_detail.presentation.turn_interval, None);
    assert!(!report_detail.presentation.hook_rewritten);

    let render_calls = tool.render_calls();
    assert!(
        !render_calls.is_empty(),
        "the independent report renders through the real provider callback"
    );
    for call in &render_calls {
        assert_eq!(call.call_id, "bg-wait-call");
        assert_eq!(
            call.output, OUTPUT,
            "only the report executes the provider result callback"
        );
        assert_eq!(
            call.extra.as_ref(),
            Some(&expected_extra),
            "report rendering uses the accepted provider extra"
        );
    }

    let summary = scenario
        .controller
        .load_turn_metrics_summary(&session_id)
        .await
        .expect("load turn metrics summary")
        .expect("JSONL turn metrics supported");
    assert_eq!(summary.root_turns, 2);
    assert_eq!(summary.subagent_turns, 0);
    assert_response_totals(
        &summary.totals,
        4,
        100,
        28
    );
    assert_eq!(
        summary.totals.completed_responses, 4,
        "the injected report adds no provider response or tokens"
    );
    let last_root = summary.last_root_turn.expect("last root metrics record");
    assert_eq!(last_root.record_id, second_record.record_id);
    assert_eq!(last_root.intervals, second_record.intervals);
    assert_eq!(last_root.totals, second_record.totals);
    let metrics_page = scenario
        .controller
        .load_turn_metrics_page(&session_id, None, 64)
        .await
        .expect("load turn metrics page")
        .expect("JSONL turn metrics page supported");
    assert_eq!(metrics_page.records.len(), 2);
    assert_eq!(metrics_page.next_cursor, None);
    assert_eq!(metrics_page.records[0].record.record_id, first_record.record_id);
    assert_eq!(
        metrics_page.records[1].record.record_id,
        second_record.record_id
    );
    assert_eq!(
        metrics_page.records[0].record.intervals,
        first_record.intervals
    );
    assert_eq!(
        metrics_page.records[1].record.intervals,
        second_record.intervals
    );
    assert!(metrics_page
        .records
        .iter()
        .all(|view| view.record.response_ledger));
    let exact_metrics = scenario
        .controller
        .load_turn_metrics_by_record_ids(
            &session_id,
            &[
                second_record.record_id.clone(),
                first_record.record_id.clone(),
                "unknown-record".to_string(),
            ],
        )
        .await
        .expect("load exact turn metrics")
        .expect("JSONL exact metrics lookup supported");
    assert_eq!(exact_metrics.len(), 2);
    assert_eq!(exact_metrics[0].record.record_id, first_record.record_id);
    assert_eq!(exact_metrics[1].record.record_id, second_record.record_id);
    assert_eq!(exact_metrics[0].record.intervals, first_record.intervals);
    assert_eq!(exact_metrics[1].record.intervals, second_record.intervals);
    assert!(exact_metrics
        .iter()
        .all(|view| view.record.response_ledger));
    let first_interval_zero = scenario
        .controller
        .load_turn_status(&session_id, &first_record.record_id, Some(0))
        .await
        .expect("load first turn interval 0")
        .expect("first turn interval 0 view");
    assert_eq!(first_interval_zero.record.record_id, first_record.record_id);
    assert_eq!(
        first_interval_zero.record.totals,
        first_record.intervals[0].totals
    );
    assert_eq!(first_interval_zero.total_tokens, Some(14));
    assert!(first_interval_zero.record.response_ledger);
    assert!(first_interval_zero.record.intervals.is_empty());
    assert_eq!(
        first_interval_zero.record.status,
        TurnCompletionStatus::Completed
    );
    let first_latest = scenario
        .controller
        .load_turn_status(&session_id, &first_record.record_id, None)
        .await
        .expect("load first turn latest interval")
        .expect("first turn latest interval view");
    assert_eq!(
        first_latest.record.totals,
        first_record.intervals[1].totals
    );
    assert_eq!(first_latest.total_tokens, Some(26));
    assert!(first_latest.record.response_ledger);
    assert!(first_latest.record.intervals.is_empty());
    let first_missing = scenario
        .controller
        .load_turn_status(&session_id, &first_record.record_id, Some(2))
        .await
        .expect("load absent first turn interval");
    assert!(
        first_missing.is_none(),
        "response-ledger rows never fall back to whole-execution totals"
    );
    let second_interval_zero = scenario
        .controller
        .load_turn_status(&session_id, &second_record.record_id, Some(0))
        .await
        .expect("load second turn interval 0")
        .expect("second turn interval 0 view");
    assert_eq!(
        second_interval_zero.record.record_id,
        second_record.record_id
    );
    assert_eq!(
        second_interval_zero.record.totals,
        second_record.intervals[0].totals
    );
    assert_eq!(second_interval_zero.total_tokens, Some(38));
    assert!(second_interval_zero.record.response_ledger);
    assert!(second_interval_zero.record.intervals.is_empty());
    let second_latest = scenario
        .controller
        .load_turn_status(&session_id, &second_record.record_id, Some(1))
        .await
        .expect("load second turn interval 1")
        .expect("second turn interval 1 view");
    assert_eq!(
        second_latest.record.totals,
        second_record.intervals[1].totals
    );
    assert_eq!(second_latest.total_tokens, Some(50));
    assert!(second_latest.record.response_ledger);
    assert!(second_latest.record.intervals.is_empty());
    let second_missing = scenario
        .controller
        .load_turn_status(&session_id, &second_record.record_id, Some(2))
        .await
        .expect("load absent second turn interval");
    assert!(
        second_missing.is_none(),
        "response-ledger rows keep exact interval availability"
    );

    // Loading stored history and views waited for the report participant to release the shared
    // lease, so any eligible wake timer has been scheduled; the quiet window must expire with no
    // wake.
    let wait_ignored = [first_turn.clone(), second_turn.clone()];
    let extra_wake = tokio::time::timeout(Duration::from_millis(WAKE_DELAY_MS * 3), async {
        await_completion_excluding(&mut scenario.completed, &wait_ignored).await
    })
    .await;
    assert!(
        extra_wake.is_err(),
        "a wait-consumed result suppresses the extra automatic continuation wake"
    );
    let requests = provider.requests();
    assert_eq!(
        requests.len(),
        4,
        "two turns with one tool call each invoke the provider four times"
    );
    for request in &requests {
        let serialized = serde_json::to_string(request).expect("serialize provider request");
        assert!(
            !serialized.contains("consumed_report_execution_ids"),
            "report links never reach the model"
        );
        assert!(
            !serialized.contains(BGTASK_REPORT_EXECUTION_PREFIX),
            "report presentation identity never reaches the model"
        );
    }
    let wait_request = &requests[3];
    let wait_row = wait_request
        .messages
        .iter()
        .find(|message| {
            message.role == Role::Tool && message.tool_call_id.as_deref() == Some("wait-call")
        })
        .expect("bgtask_wait result in the next provider request");
    assert!(wait_row.content.contains("wait-job"));
    assert!(wait_row.content.contains(OUTPUT));
    assert_no_private_extras(wait_row);
    for message in &wait_request.messages {
        assert_no_private_extras(message);
    }
    let wait_row_position = wait_request
        .messages
        .iter()
        .position(|message| {
            message.role == Role::Tool && message.tool_call_id.as_deref() == Some("wait-call")
        })
        .expect("wait result position in provider request");
    let request_report = wait_request
        .messages
        .iter()
        .find(|message| message.role == Role::System)
        .expect("independent System report in the next provider request");
    assert_eq!(
        request_report.content, report_message.content,
        "positional provider receives the canonical independent report body"
    );
    assert!(!request_report.content.contains("RENDERED:"));
    let request_report_position = wait_request
        .messages
        .iter()
        .position(|message| message.role == Role::System)
        .expect("report position in provider request");
    assert_eq!(
        wait_request
            .messages
            .iter()
            .filter(|message| message.role == Role::System)
            .count(),
        1,
        "the report is delivered independently exactly once"
    );
    assert!(wait_row_position < request_report_position);
    assert_eq!(
        wait_request
            .messages
            .iter()
            .filter(|message| message.role == Role::User)
            .map(|message| message.content.as_str())
            .collect::<Vec<_>>(),
        vec![START_INPUT, WAIT_INPUT],
        "no synthetic user message accompanies the consumed result"
    );

    scenario.stop().await;
}
