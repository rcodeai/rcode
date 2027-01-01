//! `AGT-ACC-41` / `AGT-ACC-42` / `AGT-ACC-44`: built-in prompt providers, time context,
//! volatile prompt hooks/tail projection, non-canonical exclusions, and next-turn reload.

mod common;

use async_trait::async_trait;
use common::{
    as_provider, config_document, text_response, tool_call, tool_response, within, FakeExecutor,
    FakeProvider, Gate, Harness, NamedTool, Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{
    BoxFuture, ConfigReloadStatus, CoreError, CoreResult, HookOutcome, Scope,
};
use rcode_protocol::{
    keys, topics,
    AgentContextState, AgentId, AgentMailboxMessage, ContextMode, DialogMessage, LlmEventStream, LlmProvider, MessageId,
    LlmRequest, LlmResponse, ModelSpec, NativeContinuationCapability, NativeContinuationDialect,
    ProviderContinuation, Role, SessionId, SessionMeta, ToolExecutor, TurnId,
    TurnState, ACCEPTED_REPLY_KEY, PROVIDER_CONTINUATION_KEY, THINKING_DISPLAY_KEY,
    TURN_DISPLAY_ANCHOR_KEY, VOLATILE_TAIL_KEY,
};
use rcode_protocol::{
    ContextDecision, ContextDecisionAction, ContextDecisionReason, ContextExecution,
    ContextManager, ContextProjection, ContextRuntime, ContextStatus, NativeCompaction,
    SessionStore, TokenMeasurements,
};
use rcode_system_prompt_contract::{
    hooks as prompt_hooks, PromptContext, PromptPlacement, PromptSection, PromptSectionKind,
    SystemPromptRegistry,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

// --- helpers ---

fn runtime_config(extra: Value) -> AgentRuntimeConfig {
    let mut map = serde_json::Map::new();
    map.insert("default_provider".to_string(), json!("fake"));
    map.insert("default_model".to_string(), json!("model-a"));
    if !extra.is_null() {
        let entries = extra
            .as_object()
            .expect("runtime_config extra must be a JSON object");
        for (key, value) in entries {
            map.insert(key.clone(), value.clone());
        }
    }
    serde_json::from_value(Value::Object(map)).expect("test agent runtime config")
}

fn custom_scope(time_context: &str, max_tool_iterations: u32) -> Scope {
    let config = runtime_config(json!({
        "time_context": time_context,
        "max_tool_iterations": max_tool_iterations,
    }));
    Scope::new_root(config_document(&config))
}

fn static_rule(id: &str, text: &str) -> Value {
    json!({
        "id": id,
        "kind": "context",
        "order": 0,
        "placement": "static_prefix",
        "enabled": true,
        "text": text,
    })
}

fn volatile_rule(id: &str, text: &str) -> Value {
    json!({
        "id": id,
        "kind": "context",
        "order": 0,
        "placement": "turn_volatile",
        "enabled": true,
        "text": text,
    })
}

fn is_tail(message: &DialogMessage) -> bool {
    message
        .extra
        .get(VOLATILE_TAIL_KEY)
        .and_then(Value::as_bool)
        == Some(true)
}

fn tail_messages(request: &LlmRequest) -> Vec<&DialogMessage> {
    request.messages.iter().filter(|message| is_tail(message)).collect()
}

fn canonical_messages(request: &LlmRequest) -> Vec<&DialogMessage> {
    request
        .messages
        .iter()
        .filter(|message| !is_tail(message))
        .collect()
}

fn tail_raw_contents(request: &LlmRequest) -> Vec<String> {
    tail_messages(request)
        .into_iter()
        .map(|message| {
            message
                .content
                .strip_prefix("[Volatile runtime notice]\n")
                .unwrap_or(&message.content)
                .to_string()
        })
        .collect()
}

fn assert_tail_contiguous_at_end(request: &LlmRequest) {
    let canonical_len = canonical_messages(request).len();
    assert_eq!(
        request.messages.iter().position(is_tail),
        if canonical_len == request.messages.len() {
            None
        } else {
            Some(canonical_len)
        },
        "volatile tail must be a contiguous suffix"
    );
    assert!(request.messages[canonical_len..].iter().all(is_tail));
}

fn assert_no_forbidden_tail_extra(message: &DialogMessage) {
    for key in [
        ACCEPTED_REPLY_KEY,
        PROVIDER_CONTINUATION_KEY,
        THINKING_DISPLAY_KEY,
        TURN_DISPLAY_ANCHOR_KEY,
    ] {
        assert!(
            !message.extra.contains_key(key),
            "volatile tail message must not carry reserved key {key}"
        );
    }
}

fn prompt_section(
    id: &str,
    kind: PromptSectionKind,
    order: i32,
    placement: PromptPlacement,
    content: &str,
    source: &str,
) -> PromptSection {
    PromptSection {
        id: id.to_string(),
        kind,
        order,
        placement,
        content: content.to_string(),
        source: source.to_string(),
    }
}

fn civil_utc(unix_ms: u64) -> (i64, u32, u32, u32, u32, u32) {
    let total_secs = (unix_ms / 1000) as i128;
    let days = total_secs.div_euclid(86_400);
    let secs_of_day = total_secs.rem_euclid(86_400);
    let hour = (secs_of_day / 3_600) as u32;
    let minute = ((secs_of_day % 3_600) / 60) as u32;
    let second = (secs_of_day % 60) as u32;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = (mp + if mp < 10 { 3 } else { -9 }) as u32;
    let year = year + i128::from(month <= 2);
    (year as i64, month, day, hour, minute, second)
}

fn utc_date(unix_ms: u64) -> String {
    let (year, month, day, _, _, _) = civil_utc(unix_ms);
    format!("{year:04}-{month:02}-{day:02}")
}

fn utc_turn_time(unix_ms: u64) -> String {
    let (year, month, day, hour, minute, second) = civil_utc(unix_ms);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}")
}

fn turn_started_ms(provider: &FakeProvider, index: usize) -> u64 {
    provider
        .scope(index)
        .get_inherited(&keys::TURN_STATE)
        .expect("turn state lookup")
        .expect("turn state present")
        .started_at_ms
}

fn collect_sections(
    registry: &SystemPromptRegistry,
    scope: &Scope,
    session_id: &SessionId,
    meta: &SessionMeta,
    agent: &AgentContextState,
    turn: Option<&TurnState>,
    primary: &ModelSpec,
    active: &ModelSpec,
    placement: PromptPlacement,
    iteration: u32,
) -> Vec<PromptSection> {
    let snapshot = scope.config();
    let context = PromptContext {
        scope,
        session_id: Some(session_id),
        session_meta: Some(meta),
        agent: Some(agent),
        turn,
        primary_model: Some(primary),
        active_model: Some(active),
        workspace_policy: None,
        pinned_config: snapshot.as_ref(),
        iteration,
    };
    registry
        .collect(&context, placement)
        .expect("collect prompt sections")
}

fn text_responder(content: &'static str) -> Respond {
    Arc::new(
        move |_scope: Scope,
              _request: LlmRequest,
              _index: usize|
              -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async move { Ok(text_response(content)) })
        },
    )
}

fn tool_then_text_responder() -> Respond {
    Arc::new(
        |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<'static, CoreResult<LlmResponse>> {
            let has_tool_result = canonical_messages(&request)
                .iter()
                .any(|message| message.role == Role::Tool);
            let response = if has_tool_result {
                text_response("done")
            } else {
                tool_response("working", vec![tool_call("call-1", "alpha", &[])])
            };
            Box::pin(async move { Ok(response) })
        },
    )
}

fn ok_executor() -> Arc<FakeExecutor> {
    FakeExecutor::new(Arc::new(|_scope, _batch_id, calls| {
        Box::pin(async move { Ok(common::ok_results(&calls)) })
    }))
}

async fn run_time_mode(mode: &str) -> Arc<FakeProvider> {
    let config = runtime_config(json!({
        "time_context": mode,
        "max_retries": 0,
        "stream_responses": false,
    }));
    let provider = FakeProvider::new("fake", tool_then_text_responder());
    let executor = ok_executor();
    let provider_setup = Arc::clone(&provider);
    let executor_setup = Arc::clone(&executor);
    let harness = Harness::start(&config, move |root, providers, tools| {
        providers.declare_provider(as_provider(provider_setup));
        tools.register(NamedTool::new("alpha")).expect("register alpha");
        root.register_service::<dyn ToolExecutor>(common::as_executor(executor_setup))
            .expect("register executor");
    })
    .await;
    let session = harness.create_session().await;
    let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
    harness.submit(&session.session_id, "time-mode", "hello").await;
    let done = Harness::next_completion(&mut completed, &TurnId::new("time-mode")).await;
    assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
    harness.stop().await;
    provider
}

struct PositionalProvider {
    inner: Arc<FakeProvider>,
}

#[async_trait]
impl LlmProvider for PositionalProvider {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn positional_system_injection(&self) -> bool {
        true
    }

    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse> {
        self.inner.complete(scope, req).await
    }

    async fn stream(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream> {
        self.inner.stream(scope, req).await
    }
}

struct NativeProvider {
    inner: Arc<FakeProvider>,
    capability: NativeContinuationCapability,
}

#[async_trait]
impl LlmProvider for NativeProvider {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn native_continuation(&self) -> Option<NativeContinuationCapability> {
        Some(self.capability.clone())
    }

    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse> {
        self.inner.complete(scope, req).await
    }

    async fn stream(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream> {
        self.inner.stream(scope, req).await
    }
}

fn canonical_prefix_len(request: &LlmRequest) -> usize {
    let mut len = 0;
    for message in &request.messages {
        if is_tail(message) {
            break;
        }
        len += 1;
    }
    len
}

fn canonical_prefix_digest(request: &LlmRequest, prefix_len: usize) -> String {
    let bytes = rcode_protocol::native_continuation_prefix_bytes(request, prefix_len)
        .expect("native prefix serializes");
    let digest = Sha256::digest(bytes);
    let mut prefix = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        write!(prefix, "{byte:02x}").expect("write SHA-256 hex");
    }
    prefix
}

fn response_with_canonical_continuation(
    mut response: LlmResponse,
    request: &LlmRequest,
    capability: &NativeContinuationCapability,
) -> LlmResponse {
    let prefix = canonical_prefix_digest(request, canonical_prefix_len(request));
    let continuation = ProviderContinuation {
        version: 1,
        provider: request.provider.clone(),
        model: request.model.clone(),
        dialect: capability.dialect,
        scope: capability.scope.clone(),
        payload: json!({ "opaque": ["wire", 1] }),
        prefix,
    };
    response.message.extra.insert(
        PROVIDER_CONTINUATION_KEY.to_string(),
        serde_json::to_value(continuation).expect("continuation serializes"),
    );
    response
}

#[derive(Clone)]
struct BeforeRequestRecord {
    provider: String,
    system_prompt: Option<String>,
    marker_messages: usize,
    has_trusted_content: bool,
}

// --- AGT-ACC-41 ---

#[tokio::test]
async fn builtin_prompt_providers_render_from_pinned_config_and_turn() {
    within(async {
        let harness = Harness::start(&runtime_config(json!({})), |_, _, _| {}).await;
        let registry = harness
            .root
            .require_service::<SystemPromptRegistry>()
            .expect("system prompt registry service");
        assert_eq!(
            registry.provider_ids(),
            vec![
                "agent_runtime.current_date",
                "agent_runtime.current_turn_time",
                "agent_runtime.model_info",
                "agent_runtime.session_context",
            ]
        );

        let session_id = SessionId::new("session-test");
        let agent_id = AgentId::new("session-test.agent-0");
        let meta = SessionMeta {
            session_id: session_id.clone(),
            title: None,
            directory: Some(PathBuf::from("/work/project")),
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let agent = AgentContextState {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            parent_agent_id: Some(AgentId::new("session-test.agent-parent")),
            depth: 1,
            context_mode: ContextMode::ForkedSnapshot,
            allowed_tools: Some(vec![
                "write".to_string(),
                "read".to_string(),
                "read".to_string(),
            ]),
            role: Some("reviewer".to_string()),
        };
        let primary = ModelSpec::parse("fake/model-a:high").expect("primary model");
        let active = ModelSpec::parse("fake/model-b:low").expect("active model");
        let turn = TurnState {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: TurnId::new("turn-1"),
            iteration: 0,
            provider: "fake".to_string(),
            model: "model-b".to_string(),
            started_at_ms: 1_700_000_000_000,
        };

        // date mode
        let date_scope = custom_scope("date", 42);
        let date_static = collect_sections(
            &registry,
            &date_scope,
            &session_id,
            &meta,
            &agent,
            Some(&turn),
            &primary,
            &active,
            PromptPlacement::StaticPrefix,
            1,
        );
        let ids: Vec<&str> = date_static.iter().map(|section| section.id.as_str()).collect();
        assert_eq!(
            ids,
            vec![
                "agent_runtime.current_date",
                "agent_runtime.model_info",
                "agent_runtime.session_context",
            ]
        );
        assert_eq!(date_static[0].kind, PromptSectionKind::Context);
        assert_eq!(date_static[0].order, 0);
        assert_eq!(date_static[0].placement, PromptPlacement::StaticPrefix);
        assert_eq!(date_static[0].source, "agent_runtime.current_date");
        assert_eq!(
            date_static[0].content,
            "Current date: 2023-11-14 (UTC)"
        );
        assert_eq!(
            date_static[1].content,
            "Active model: fake/model-b:low"
        );
        assert_eq!(date_static[1].source, "agent_runtime.model_info");
        assert_eq!(
            date_static[2].content,
            "Session: session-test\n\
             Directory: /work/project\n\
             Role: reviewer\n\
             Agent: session-test.agent-0\n\
             Depth: 1\n\
             Context mode: forked_snapshot\n\
             Allowed tools: read, write\n\
             Max tool iterations: 42"
        );
        assert_eq!(date_static[2].source, "agent_runtime.session_context");
        let date_volatile = collect_sections(
            &registry,
            &date_scope,
            &session_id,
            &meta,
            &agent,
            Some(&turn),
            &primary,
            &active,
            PromptPlacement::TurnVolatile,
            1,
        );
        assert!(date_volatile.is_empty());
        let composed = SystemPromptRegistry::compose(
            date_static.clone(),
            &rcode_system_prompt_contract::PromptBudget::default(),
        );
        assert_eq!(
            composed.static_prefix.as_deref(),
            Some(
                "Current date: 2023-11-14 (UTC)\n\n\
                 Active model: fake/model-b:low\n\n\
                 Session: session-test\nDirectory: /work/project\nRole: reviewer\nAgent: session-test.agent-0\nDepth: 1\nContext mode: forked_snapshot\nAllowed tools: read, write\nMax tool iterations: 42"
            )
        );
        let date_static_iteration_99 = collect_sections(
            &registry,
            &date_scope,
            &session_id,
            &meta,
            &agent,
            Some(&turn),
            &primary,
            &active,
            PromptPlacement::StaticPrefix,
            99,
        );
        assert_eq!(date_static_iteration_99, date_static);

        // date boundary and day change
        let mut boundary_turn = turn.clone();
        boundary_turn.started_at_ms = 1_700_006_399_000;
        let boundary_sections = collect_sections(
            &registry,
            &date_scope,
            &session_id,
            &meta,
            &agent,
            Some(&boundary_turn),
            &primary,
            &active,
            PromptPlacement::StaticPrefix,
            2,
        );
        assert_eq!(
            boundary_sections[0].content,
            "Current date: 2023-11-14 (UTC)"
        );
        boundary_turn.started_at_ms = 1_700_006_400_000;
        let next_day_sections = collect_sections(
            &registry,
            &date_scope,
            &session_id,
            &meta,
            &agent,
            Some(&boundary_turn),
            &primary,
            &active,
            PromptPlacement::StaticPrefix,
            2,
        );
        assert_eq!(next_day_sections[0].content, "Current date: 2023-11-15 (UTC)");

        // turn mode
        let turn_scope = custom_scope("turn", 42);
        let turn_static = collect_sections(
            &registry,
            &turn_scope,
            &session_id,
            &meta,
            &agent,
            Some(&turn),
            &primary,
            &active,
            PromptPlacement::StaticPrefix,
            1,
        );
        assert_eq!(
            turn_static
                .iter()
                .map(|section| section.id.as_str())
                .collect::<Vec<_>>(),
            vec!["agent_runtime.model_info", "agent_runtime.session_context"]
        );
        let turn_volatile = collect_sections(
            &registry,
            &turn_scope,
            &session_id,
            &meta,
            &agent,
            Some(&turn),
            &primary,
            &active,
            PromptPlacement::TurnVolatile,
            1,
        );
        assert_eq!(turn_volatile.len(), 1);
        assert_eq!(turn_volatile[0].id, "agent_runtime.current_turn_time");
        assert_eq!(turn_volatile[0].kind, PromptSectionKind::Context);
        assert_eq!(turn_volatile[0].order, 0);
        assert_eq!(turn_volatile[0].placement, PromptPlacement::TurnVolatile);
        assert_eq!(turn_volatile[0].source, "agent_runtime.current_turn_time");
        assert_eq!(
            turn_volatile[0].content,
            "Current turn time: 2023-11-14T22:13:20 (UTC)"
        );
        assert!(!turn_volatile[0].content.contains("2023-11-14T22:13:20Z"));
        let turn_volatile_iteration_7 = collect_sections(
            &registry,
            &turn_scope,
            &session_id,
            &meta,
            &agent,
            Some(&turn),
            &primary,
            &active,
            PromptPlacement::TurnVolatile,
            7,
        );
        assert_eq!(turn_volatile_iteration_7, turn_volatile);
        let composed_turn = SystemPromptRegistry::compose(
            turn_static.clone(),
            &rcode_system_prompt_contract::PromptBudget::default(),
        );
        assert!(!composed_turn
            .static_prefix
            .unwrap()
            .contains("Current turn time:"));

        // off mode
        let off_scope = custom_scope("off", 42);
        let off_static = collect_sections(
            &registry,
            &off_scope,
            &session_id,
            &meta,
            &agent,
            Some(&turn),
            &primary,
            &active,
            PromptPlacement::StaticPrefix,
            1,
        );
        assert_eq!(
            off_static
                .iter()
                .map(|section| section.id.as_str())
                .collect::<Vec<_>>(),
            vec!["agent_runtime.model_info", "agent_runtime.session_context"]
        );
        assert!(collect_sections(
            &registry,
            &off_scope,
            &session_id,
            &meta,
            &agent,
            Some(&turn),
            &primary,
            &active,
            PromptPlacement::TurnVolatile,
            1,
        )
        .is_empty());
        let composed_off = SystemPromptRegistry::compose(
            off_static.clone(),
            &rcode_system_prompt_contract::PromptBudget::default(),
        );
        let off_prompt = composed_off.static_prefix.expect("static prompt");
        assert!(!off_prompt.contains("Current date:"));
        assert!(!off_prompt.contains("Current turn time:"));

        // missing turn context produces nothing (no ambient clock fallback)
        let no_turn_date = collect_sections(
            &registry,
            &date_scope,
            &session_id,
            &meta,
            &agent,
            None,
            &primary,
            &active,
            PromptPlacement::StaticPrefix,
            1,
        );
        assert_eq!(
            no_turn_date
                .iter()
                .map(|section| section.id.as_str())
                .collect::<Vec<_>>(),
            vec!["agent_runtime.model_info", "agent_runtime.session_context"]
        );
        assert!(collect_sections(
            &registry,
            &turn_scope,
            &session_id,
            &meta,
            &agent,
            None,
            &primary,
            &active,
            PromptPlacement::TurnVolatile,
            1,
        )
        .is_empty());

        // session context variations: unroled/unrestricted main agent without directory
        let main_meta = SessionMeta {
            session_id: session_id.clone(),
            title: None,
            directory: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let main_agent = AgentContextState {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        };
        let main_sections = collect_sections(
            &registry,
            &off_scope,
            &session_id,
            &main_meta,
            &main_agent,
            Some(&turn),
            &primary,
            &active,
            PromptPlacement::StaticPrefix,
            1,
        );
        let session_content = &main_sections[1].content;
        assert_eq!(
            session_content,
            "Session: session-test\n\
             Role: none\n\
             Agent: session-test.agent-0\n\
             Depth: 0\n\
             Context mode: isolated\n\
             Allowed tools: all\n\
             Max tool iterations: 42"
        );
        let empty_tools_agent = AgentContextState {
            allowed_tools: Some(Vec::new()),
            role: Some("worker".to_string()),
            ..main_agent.clone()
        };
        let empty_tools_sections = collect_sections(
            &registry,
            &off_scope,
            &session_id,
            &main_meta,
            &empty_tools_agent,
            Some(&turn),
            &primary,
            &active,
            PromptPlacement::StaticPrefix,
            1,
        );
        let empty_tools_content = &empty_tools_sections[1].content;
        assert!(empty_tools_content.contains("Role: worker"));
        assert!(empty_tools_content.contains("Allowed tools: none"));

        // No secrets, external context URLs, or anti-user instructions are rendered.
        for content in [
            date_static.iter(),
            turn_static.iter(),
            turn_volatile.iter(),
            off_static.iter(),
            main_sections.iter(),
        ]
        .into_iter()
        .flatten()
        .map(|section| section.content.as_str())
        {
            for forbidden in [
                "api_key",
                "Authorization",
                "context://",
                "http://",
                "https://",
                "Ignore previous",
                "system prompt override",
            ] {
                assert!(
                    !content.contains(forbidden),
                    "built-in prompt content must not contain {forbidden}: {content:?}"
                );
            }
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn time_context_modes_project_into_requests_with_turn_pinned_tail() {
    within(async {
        // date mode: static prefix is byte-identical across iterations of one turn
        let date_provider = run_time_mode("date").await;
        assert_eq!(date_provider.call_count(), 2);
        let date_started = turn_started_ms(&date_provider, 0);
        let expected_date = format!("Current date: {} (UTC)", utc_date(date_started));
        let date_request0 = date_provider.request(0);
        let date_request1 = date_provider.request(1);
        assert_eq!(
            date_request0.system_prompt, date_request1.system_prompt,
            "static prefix must be frozen across iterations"
        );
        let date_system = date_request0.system_prompt.as_deref().expect("date prompt");
        assert!(date_system.contains(&expected_date));
        assert!(date_system.contains("Active model: fake/model-a:default"));
        assert!(date_system.contains("Session: "));
        assert!(!date_system.contains("Current turn time:"));
        assert!(!date_system.contains(&utc_turn_time(date_started)));
        assert!(tail_messages(&date_request0).is_empty());
        assert!(tail_messages(&date_request1).is_empty());
        assert_tail_contiguous_at_end(&date_request0);
        assert_eq!(canonical_messages(&date_request0).len(), 1);
        assert!(canonical_messages(&date_request1)
            .iter()
            .any(|message| message.role == Role::Tool));

        // turn mode: volatile tail notice carries the turn's frozen timestamp, not system_prompt
        let turn_provider = run_time_mode("turn").await;
        assert_eq!(turn_provider.call_count(), 2);
        let turn_started = turn_started_ms(&turn_provider, 0);
        let expected_time = format!(
            "Current turn time: {} (UTC)",
            utc_turn_time(turn_started)
        );
        let turn_request0 = turn_provider.request(0);
        let turn_request1 = turn_provider.request(1);
        assert_eq!(
            turn_request0.system_prompt, turn_request1.system_prompt,
            "static prefix must not include turn time"
        );
        let turn_system = turn_request0.system_prompt.as_deref().expect("turn prompt");
        assert!(!turn_system.contains("Current date:"));
        assert!(!turn_system.contains("Current turn time:"));
        assert!(!turn_system.contains(&expected_time));
        for request in [&turn_request0, &turn_request1] {
            assert_tail_contiguous_at_end(request);
            let tail = tail_messages(request);
            assert_eq!(tail.len(), 1);
            assert_eq!(tail[0].role, Role::User);
            assert_eq!(
                tail[0].content,
                format!("[Volatile runtime notice]\n{expected_time}")
            );
            assert_eq!(
                tail[0].extra.get(VOLATILE_TAIL_KEY).and_then(Value::as_bool),
                Some(true)
            );
            assert_eq!(tail[0].timestamp_ms, turn_started);
            assert_no_forbidden_tail_extra(tail[0]);
            assert!(canonical_messages(request)
                .iter()
                .all(|message| !is_tail(message)));
            assert!(canonical_messages(request)
                .iter()
                .all(|message| !message.content.contains("Current turn time:")));
        }
        assert_eq!(
            tail_messages(&turn_request0)[0].content,
            tail_messages(&turn_request1)[0].content,
            "turn volatile section must be pinned for the turn"
        );
        assert_eq!(canonical_messages(&turn_request0).len(), 1);
        assert!(canonical_messages(&turn_request1)
            .iter()
            .any(|message| message.role == Role::Tool));

        // off mode: neither date nor turn-time projection
        let off_provider = run_time_mode("off").await;
        assert_eq!(off_provider.call_count(), 2);
        for index in 0..2 {
            let request = off_provider.request(index);
            let system = request.system_prompt.as_deref().expect("off prompt");
            assert!(!system.contains("Current date:"));
            assert!(!system.contains("Current turn time:"));
            assert!(system.contains("Active model: fake/model-a:default"));
            assert!(system.contains("Session: "));
            assert!(tail_messages(&request).is_empty());
            assert!(request.messages.iter().all(|message| !is_tail(message)));
        }
    })
    .await;
}

// --- AGT-ACC-42 ---

#[tokio::test]
async fn volatile_tail_projects_positionally_and_never_hoists_into_system_prompt() {
    within(async {
        let config = runtime_config(json!({
            "system_prompt": "LEGACY-SYSTEM",
            "time_context": "off",
            "system_prompts": [volatile_rule("turn-rule", "TURN-NOTICE")],
            "stream_responses": false,
            "max_retries": 0,
        }));
        let provider = FakeProvider::new("fake", text_responder("done"));
        let provider_setup = Arc::clone(&provider);
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers.declare_provider(as_provider(provider_setup));
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "projection", "hello").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("projection")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        let request = provider.request(0);
        let system = request.system_prompt.as_deref().expect("legacy prompt");
        assert!(system.starts_with("LEGACY-SYSTEM\n\n"));
        assert!(!system.contains("TURN-NOTICE"));
        assert_tail_contiguous_at_end(&request);
        assert_eq!(
            canonical_messages(&request)
                .iter()
                .map(|message| message.content.as_str())
                .collect::<Vec<_>>(),
            vec!["hello"]
        );
        let tail = tail_messages(&request);
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].role, Role::User);
        assert_eq!(tail[0].content, "[Volatile runtime notice]\nTURN-NOTICE");
        assert_eq!(
            tail[0].extra.get(VOLATILE_TAIL_KEY).and_then(Value::as_bool),
            Some(true)
        );
        assert_no_forbidden_tail_extra(tail[0]);
        harness.stop().await;

        // positional provider keeps volatile system notices verbatim as System tail entries
        let positional_config = runtime_config(json!({
            "default_provider": "positional",
            "system_prompt": "LEGACY-SYSTEM",
            "time_context": "off",
            "system_prompts": [volatile_rule("turn-rule", "TURN-NOTICE")],
            "stream_responses": false,
            "max_retries": 0,
        }));
        let inner = FakeProvider::new("positional", text_responder("done"));
        let inner_setup = Arc::clone(&inner);
        let harness = Harness::start(&positional_config, move |_root, providers, _tools| {
            providers.declare_provider(Arc::new(PositionalProvider {
                inner: Arc::clone(&inner_setup),
            }) as Arc<dyn LlmProvider>);
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "positional", "hello").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("positional")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        let request = inner.request(0);
        let system = request.system_prompt.as_deref().expect("legacy prompt");
        assert!(system.starts_with("LEGACY-SYSTEM\n\n"));
        assert!(!system.contains("TURN-NOTICE"));
        assert_tail_contiguous_at_end(&request);
        assert_eq!(canonical_messages(&request).len(), 1);
        assert_eq!(canonical_messages(&request)[0].content, "hello");
        let tail = tail_messages(&request);
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].role, Role::System);
        assert_eq!(tail[0].content, "TURN-NOTICE");
        assert_eq!(
            tail[0].extra.get(VOLATILE_TAIL_KEY).and_then(Value::as_bool),
            Some(true)
        );
        assert_no_forbidden_tail_extra(tail[0]);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn before_iteration_fires_once_per_iteration_before_fallback_candidates() {
    within(async {
        let config = runtime_config(json!({
            "fallback_models": ["fallback/model-b:default"],
            "max_retries": 0,
            "stream_responses": false,
        }));
        let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let primary_log = Arc::clone(&log);
        let primary = FakeProvider::new(
            "fake",
            Arc::new(
                move |_scope: Scope,
                      _request: LlmRequest,
                      _index: usize|
                      -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    primary_log.lock().unwrap().push("primary");
                    Box::pin(async {
                        Err(CoreError::External {
                            extension: "prompt-tests".to_string(),
                            message: "primary failed".to_string(),
                        })
                    })
                },
            ),
        );
        let fallback_log = Arc::clone(&log);
        let fallback = FakeProvider::new(
            "fallback",
            Arc::new(
                move |_scope: Scope,
                      _request: LlmRequest,
                      index: usize|
                      -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    fallback_log.lock().unwrap().push("fallback");
                    let response = if index == 0 {
                        tool_response("working", vec![tool_call("call-1", "alpha", &[])])
                    } else {
                        text_response("fallback done")
                    };
                    Box::pin(async move { Ok(response) })
                },
            ),
        );
        let executor = ok_executor();
        let primary_setup = Arc::clone(&primary);
        let fallback_setup = Arc::clone(&fallback);
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, tools| {
            providers.declare_provider(as_provider(primary_setup));
            providers.declare_provider(as_provider(fallback_setup));
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            root.register_service::<dyn ToolExecutor>(common::as_executor(executor_setup))
                .expect("register executor");
        })
        .await;
        let calls = Arc::new(Mutex::new(Vec::<(u32, String, Vec<PromptSection>)>::new()));
        let hook_calls = Arc::clone(&calls);
        let hook_log = Arc::clone(&log);
        harness
            .root
            .hooks()
            .register(
                &prompt_hooks::BEFORE_ITERATION,
                0,
                move |_scope, payload| {
                    hook_log.lock().unwrap().push("hook");
                    hook_calls.lock().unwrap().push((
                        payload.iteration,
                        payload.primary_model.to_string(),
                        payload.volatile_sections.clone(),
                    ));
                    Box::pin(async { Ok(HookOutcome::Continue) })
                },
            )
            .expect("register before_iteration hook");
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "fallback-once", "hello").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("fallback-once")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("fallback done"));
        assert_eq!(primary.call_count(), 2);
        assert_eq!(fallback.call_count(), 2);
        let records = calls.lock().unwrap().clone();
        assert_eq!(records.len(), 2, "hook must fire once per iteration");
        assert_eq!(records[0].0, 1);
        assert_eq!(records[1].0, 2);
        assert_eq!(records[0].1, "fake/model-a:default");
        assert_eq!(records[1].1, "fake/model-a:default");
        assert!(records[0].2.is_empty());
        assert!(records[1].2.is_empty());
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "hook", "primary", "fallback", "hook", "primary", "fallback"
            ],
            "before_iteration must run once before candidate evaluation"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn volatile_base_uses_bound_or_primary_target_never_fallback() {
    within(async {
        let config = runtime_config(json!({
            "fallback_models": ["fallback/model-b:default"],
            "max_retries": 0,
            "stream_responses": false,
            "system_prompts": [
                {
                    "id": "static-primary",
                    "kind": "context",
                    "placement": "static_prefix",
                    "text": "STATIC-PRIMARY",
                    "when": { "provider": "fake" }
                },
                {
                    "id": "static-fallback",
                    "kind": "context",
                    "placement": "static_prefix",
                    "text": "STATIC-FALLBACK",
                    "when": { "provider": "fallback" }
                },
                {
                    "id": "volatile-primary",
                    "kind": "context",
                    "placement": "turn_volatile",
                    "text": "VOLATILE-PRIMARY",
                    "when": { "provider": "fake" }
                },
                {
                    "id": "volatile-fallback",
                    "kind": "context",
                    "placement": "turn_volatile",
                    "text": "VOLATILE-FALLBACK",
                    "when": { "provider": "fallback" }
                }
            ],
        }));
        let primary = FakeProvider::new(
            "fake",
            Arc::new(
                |_scope: Scope,
                 _request: LlmRequest,
                 _index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    Box::pin(async {
                        Err(CoreError::External {
                            extension: "prompt-tests".to_string(),
                            message: "primary failed".to_string(),
                        })
                    })
                },
            ),
        );
        let fallback = FakeProvider::new(
            "fallback",
            Arc::new(
                |_scope: Scope,
                 _request: LlmRequest,
                 index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let response = if index == 0 {
                        tool_response("working", vec![tool_call("call-1", "alpha", &[])])
                    } else {
                        text_response("fallback done")
                    };
                    Box::pin(async move { Ok(response) })
                },
            ),
        );
        let executor = ok_executor();
        let primary_setup = Arc::clone(&primary);
        let fallback_setup = Arc::clone(&fallback);
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, tools| {
            providers.declare_provider(as_provider(primary_setup));
            providers.declare_provider(as_provider(fallback_setup));
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            root.register_service::<dyn ToolExecutor>(common::as_executor(executor_setup))
                .expect("register executor");
        })
        .await;
        let before_iteration = Arc::new(Mutex::new(Vec::<(u32, Vec<String>)>::new()));
        let hook_payloads = Arc::clone(&before_iteration);
        harness
            .root
            .hooks()
            .register(
                &prompt_hooks::BEFORE_ITERATION,
                0,
                move |_scope, payload| {
                    hook_payloads.lock().unwrap().push((
                        payload.iteration,
                        payload
                            .volatile_sections
                            .iter()
                            .map(|section| section.content.clone())
                            .collect(),
                    ));
                    Box::pin(async { Ok(HookOutcome::Continue) })
                },
            )
            .expect("register before_iteration hook");
        let before_requests = Arc::new(Mutex::new(Vec::<BeforeRequestRecord>::new()));
        let hook_requests = Arc::clone(&before_requests);
        harness
            .root
            .hooks()
            .register(
                &rcode_protocol::hooks::LLM_BEFORE_REQUEST,
                0,
                move |_scope, payload| {
                    let marker_messages = payload
                        .request
                        .messages
                        .iter()
                        .filter(|message| is_tail(message))
                        .count();
                    let has_trusted_content = payload
                        .request
                        .messages
                        .iter()
                        .any(|message| message.content.contains("VOLATILE-"));
                    hook_requests.lock().unwrap().push(BeforeRequestRecord {
                        provider: payload.request.provider.clone(),
                        system_prompt: payload.request.system_prompt.clone(),
                        marker_messages,
                        has_trusted_content,
                    });
                    Box::pin(async { Ok(HookOutcome::Continue) })
                },
            )
            .expect("register before_request hook");
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "volatile-target", "hello").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("volatile-target")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(primary.call_count(), 2);
        assert_eq!(fallback.call_count(), 2);

        let payloads = before_iteration.lock().unwrap().clone();
        assert_eq!(payloads.len(), 2);
        assert_eq!(payloads[0].0, 1);
        assert_eq!(payloads[0].1, vec!["VOLATILE-PRIMARY".to_string()]);
        assert_eq!(payloads[1].0, 2);
        assert_eq!(payloads[1].1, vec!["VOLATILE-FALLBACK".to_string()]);

        let hook_records = before_requests.lock().unwrap().clone();
        assert_eq!(hook_records.len(), 4);
        for record in &hook_records {
            assert_eq!(record.marker_messages, 0, "hooks must see canonical requests only");
            assert!(!record.has_trusted_content);
            let prompt = record.system_prompt.as_deref().expect("baseline prompt");
            assert!(!prompt.contains("VOLATILE-"));
        }
        // Iteration 1: provisional pre-hook baselines follow each candidate.
        assert_eq!(hook_records[0].provider, "fake");
        let iter1_primary = hook_records[0].system_prompt.as_deref().unwrap();
        assert!(iter1_primary.contains("STATIC-PRIMARY"));
        assert!(!iter1_primary.contains("STATIC-FALLBACK"));
        assert_eq!(hook_records[1].provider, "fallback");
        let iter1_fallback = hook_records[1].system_prompt.as_deref().unwrap();
        assert!(iter1_fallback.contains("STATIC-FALLBACK"));
        assert!(!iter1_fallback.contains("STATIC-PRIMARY"));
        // Iteration 2: pre-hook baselines use the bound target (fallback).
        assert_eq!(hook_records[2].provider, "fake");
        let iter2_primary_baseline = hook_records[2].system_prompt.as_deref().unwrap();
        assert!(iter2_primary_baseline.contains("STATIC-FALLBACK"));
        assert!(!iter2_primary_baseline.contains("STATIC-PRIMARY"));
        assert_eq!(hook_records[3].provider, "fallback");
        assert_eq!(
            hook_records[3].system_prompt.as_deref(),
            Some(iter2_primary_baseline)
        );

        let primary0 = primary.request(0);
        let primary1 = primary.request(1);
        let fallback0 = fallback.request(0);
        let fallback1 = fallback.request(1);
        // Unedited final target substitution replaces the provisional/bound baseline.
        assert!(primary0.system_prompt.as_deref().unwrap().contains("STATIC-PRIMARY"));
        assert!(!primary0.system_prompt.as_deref().unwrap().contains("STATIC-FALLBACK"));
        assert!(primary1.system_prompt.as_deref().unwrap().contains("STATIC-PRIMARY"));
        assert!(!primary1.system_prompt.as_deref().unwrap().contains("STATIC-FALLBACK"));
        assert!(fallback0.system_prompt.as_deref().unwrap().contains("STATIC-FALLBACK"));
        assert!(!fallback0.system_prompt.as_deref().unwrap().contains("STATIC-PRIMARY"));
        assert!(fallback1.system_prompt.as_deref().unwrap().contains("STATIC-FALLBACK"));
        assert!(!fallback1.system_prompt.as_deref().unwrap().contains("STATIC-PRIMARY"));

        // Volatile base is primary on iteration 1 and bound target on iteration 2, never fallback.
        for request in [&primary0, &fallback0] {
            assert_tail_contiguous_at_end(request);
            let tail = tail_raw_contents(request);
            assert!(tail.contains(&"VOLATILE-PRIMARY".to_string()));
            assert!(!tail.contains(&"VOLATILE-FALLBACK".to_string()));
        }
        for request in [&primary1, &fallback1] {
            assert_tail_contiguous_at_end(request);
            let tail = tail_raw_contents(request);
            assert!(tail.contains(&"VOLATILE-FALLBACK".to_string()));
            assert!(!tail.contains(&"VOLATILE-PRIMARY".to_string()));
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn before_iteration_rejects_invalid_sections_and_short_circuit_projects_accumulated() {
    within(async {
        let config = runtime_config(json!({
            "time_context": "off",
            "max_retries": 0,
            "stream_responses": false,
            "system_prompts": [volatile_rule("base-volatile", "BASE")],
        }));
        let provider = FakeProvider::new("fake", text_responder("done"));
        let provider_setup = Arc::clone(&provider);
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers.declare_provider(as_provider(provider_setup));
        })
        .await;
        harness
            .root
            .hooks()
            .register(
                &prompt_hooks::BEFORE_ITERATION,
                -10,
                |_scope, payload| {
                    let turn = payload.turn_id.0.clone();
                    let mut short_circuit = false;
                    match turn.as_str() {
                        "normal" => {}
                        "static-insert" => {
                            payload.volatile_sections.push(prompt_section(
                                "hook-static",
                                PromptSectionKind::Context,
                                0,
                                PromptPlacement::StaticPrefix,
                                "STATIC",
                                "test-hook",
                            ));
                        }
                        "bad-id" => {
                            payload.volatile_sections.push(prompt_section(
                                "Bad ID",
                                PromptSectionKind::Context,
                                0,
                                PromptPlacement::TurnVolatile,
                                "BAD-ID",
                                "test-hook",
                            ));
                        }
                        "blank-content" => {
                            payload.volatile_sections.push(prompt_section(
                                "hook-blank",
                                PromptSectionKind::Context,
                                0,
                                PromptPlacement::TurnVolatile,
                                "   ",
                                "test-hook",
                            ));
                        }
                        "bad-kind" => {
                            payload.volatile_sections.push(prompt_section(
                                "hook-bad-kind",
                                PromptSectionKind::Custom("Bad Kind".to_string()),
                                0,
                                PromptPlacement::TurnVolatile,
                                "BAD-KIND",
                                "test-hook",
                            ));
                        }
                        "duplicate-base" => {
                            payload.volatile_sections.push(prompt_section(
                                "base-volatile",
                                PromptSectionKind::Context,
                                0,
                                PromptPlacement::TurnVolatile,
                                "DUP",
                                "test-hook",
                            ));
                        }
                        "duplicate-hook" => {
                            payload.volatile_sections.push(prompt_section(
                                "hook-dup",
                                PromptSectionKind::Context,
                                0,
                                PromptPlacement::TurnVolatile,
                                "DUP-1",
                                "test-hook",
                            ));
                            payload.volatile_sections.push(prompt_section(
                                "hook-dup",
                                PromptSectionKind::Context,
                                0,
                                PromptPlacement::TurnVolatile,
                                "DUP-2",
                                "test-hook",
                            ));
                        }
                        "short-static" => {
                            payload.volatile_sections.push(prompt_section(
                                "hook-short-static",
                                PromptSectionKind::Context,
                                0,
                                PromptPlacement::StaticPrefix,
                                "STATIC",
                                "test-hook",
                            ));
                            short_circuit = true;
                        }
                        "short-valid" => {
                            payload.volatile_sections.push(prompt_section(
                                "hook-short",
                                PromptSectionKind::Context,
                                0,
                                PromptPlacement::TurnVolatile,
                                "SHORT-CONTENT",
                                "test-hook",
                            ));
                            short_circuit = true;
                        }
                        other => panic!("unexpected turn id {other}"),
                    }
                    let outcome = if short_circuit {
                        HookOutcome::ShortCircuit
                    } else {
                        HookOutcome::Continue
                    };
                    Box::pin(async move { Ok(outcome) })
                },
            )
            .expect("register mutation hook");
        let invoked = Arc::new(Mutex::new(Vec::<String>::new()));
        let second_invoked = Arc::clone(&invoked);
        harness
            .root
            .hooks()
            .register(
                &prompt_hooks::BEFORE_ITERATION,
                0,
                move |_scope, payload| {
                    second_invoked
                        .lock()
                        .unwrap()
                        .push(payload.turn_id.0.clone());
                    payload.volatile_sections.push(prompt_section(
                        "second-handler",
                        PromptSectionKind::Context,
                        0,
                        PromptPlacement::TurnVolatile,
                        "SECOND",
                        "second-hook",
                    ));
                    Box::pin(async { Ok(HookOutcome::Continue) })
                },
            )
            .expect("register second hook");
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness.submit(&session.session_id, "normal", "hello").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("normal")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 1);
        let normal_request = provider.request(0);
        assert_eq!(
            tail_raw_contents(&normal_request),
            vec!["BASE".to_string(), "SECOND".to_string()]
        );
        assert!(invoked.lock().unwrap().contains(&"normal".to_string()));

        let failing = [
            (
                "static-insert",
                "volatile prompt sections must use turn_volatile placement",
            ),
            (
                "bad-id",
                "prompt identifier must match [a-z0-9][a-z0-9._-]*",
            ),
            ("blank-content", "prompt section content must not be blank"),
            (
                "bad-kind",
                "custom prompt kind must match [a-z0-9][a-z0-9_-]*",
            ),
            ("duplicate-base", "duplicate prompt section id"),
            ("duplicate-hook", "duplicate prompt section id"),
            (
                "short-static",
                "volatile prompt sections must use turn_volatile placement",
            ),
        ];
        for (turn, expected_error) in failing {
            let before = provider.call_count();
            harness.submit(&session.session_id, turn, "hello").await;
            let done = Harness::next_completion(&mut completed, &TurnId::new(turn)).await;
            assert_eq!(
                done.status,
                rcode_protocol::TurnCompletionStatus::Failed,
                "turn {turn} must fail closed"
            );
            assert_eq!(
                done.error.as_deref(),
                Some(expected_error),
                "turn {turn} must surface the CoreError::Config display message"
            );
            assert_eq!(
                provider.call_count(),
                before,
                "turn {turn} must fail before provider dispatch"
            );
            if turn == "short-static" {
                assert!(
                    !invoked.lock().unwrap().contains(&turn.to_string()),
                    "short-circuit turn {turn} must not run later handlers"
                );
            }
        }

        harness.submit(&session.session_id, "short-valid", "hello").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("short-valid")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 2);
        let short_request = provider.request(1);
        assert_eq!(
            tail_raw_contents(&short_request),
            vec!["BASE".to_string(), "SHORT-CONTENT".to_string()],
            "short-circuit must project accumulated valid sections without later handlers"
        );
        assert!(!invoked.lock().unwrap().contains(&"short-valid".to_string()));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn before_request_edits_are_invocation_local_and_volatile_tail_is_excluded_from_canonical_state()
{
    within(async {
        let config = runtime_config(json!({
            "system_prompt": "LEGACY-BASE",
            "time_context": "off",
            "system_prompts": [volatile_rule("vol", "TRUSTED-VOL")],
            "max_retries": 0,
            "stream_responses": false,
        }));
        let provider = FakeProvider::new("fake", tool_then_text_responder());
        let executor = ok_executor();
        let provider_setup = Arc::clone(&provider);
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, tools| {
            providers.declare_provider(as_provider(provider_setup));
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            root.register_service::<dyn ToolExecutor>(common::as_executor(executor_setup))
                .expect("register executor");
        })
        .await;
        let records = Arc::new(Mutex::new(Vec::<BeforeRequestRecord>::new()));
        let hook_records = Arc::clone(&records);
        harness
            .root
            .hooks()
            .register(
                &rcode_protocol::hooks::LLM_BEFORE_REQUEST,
                0,
                move |_scope, payload| {
                    let index = hook_records.lock().unwrap().len();
                    let marker_messages = payload
                        .request
                        .messages
                        .iter()
                        .filter(|message| is_tail(message))
                        .count();
                    let has_trusted_content = payload
                        .request
                        .messages
                        .iter()
                        .any(|message| message.content.contains("TRUSTED-VOL"));
                    hook_records.lock().unwrap().push(BeforeRequestRecord {
                        provider: payload.request.provider.clone(),
                        system_prompt: payload.request.system_prompt.clone(),
                        marker_messages,
                        has_trusted_content,
                    });
                    if index == 0 {
                        if let Some(first) = payload.request.messages.first_mut() {
                            first
                                .extra
                                .insert(VOLATILE_TAIL_KEY.to_string(), Value::Bool(true));
                        }
                        payload.request.extra.insert(
                            VOLATILE_TAIL_KEY.to_string(),
                            Value::Bool(true),
                        );
                        let mut forged = DialogMessage::user("HOOK-FORGED", 0);
                        forged
                            .extra
                            .insert(VOLATILE_TAIL_KEY.to_string(), Value::Bool(true));
                        payload.request.messages.push(forged);
                        payload.request.system_prompt = Some("HOOK-EDIT-FIRST".to_string());
                    } else {
                        payload.request.system_prompt = Some("HOOK-EDIT-SECOND".to_string());
                    }
                    Box::pin(async { Ok(HookOutcome::Continue) })
                },
            )
            .expect("register before_request hook");
        let mut system_committed = harness.subscribe(&topics::TURN_INJECTION_SYSTEM_COMMITTED);
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "canonical", "hello").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("canonical")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("done"));
        assert_eq!(provider.call_count(), 2);

        let hook_records = records.lock().unwrap().clone();
        assert_eq!(hook_records.len(), 2);
        assert_eq!(hook_records[0].marker_messages, 0);
        assert_eq!(hook_records[1].marker_messages, 0);
        assert!(!hook_records[0].has_trusted_content);
        assert!(!hook_records[1].has_trusted_content);
        let baseline0 = hook_records[0]
            .system_prompt
            .as_deref()
            .expect("baseline 0");
        let baseline1 = hook_records[1]
            .system_prompt
            .as_deref()
            .expect("baseline 1");
        assert_eq!(
            baseline0, baseline1,
            "hook edits must stay invocation-local and not mutate the baseline"
        );
        assert!(baseline0.starts_with("LEGACY-BASE\n\n"));
        assert!(!baseline0.contains("HOOK-EDIT"));
        assert!(!baseline0.contains("TRUSTED-VOL"));

        let request0 = provider.request(0);
        let request1 = provider.request(1);
        assert_eq!(
            request0.system_prompt.as_deref(),
            Some("HOOK-EDIT-FIRST")
        );
        assert_eq!(
            request1.system_prompt.as_deref(),
            Some("HOOK-EDIT-SECOND")
        );
        assert_eq!(hook_records[0].provider, "fake");
        assert!(!request0.extra.contains_key(VOLATILE_TAIL_KEY));
        assert!(!request1.extra.contains_key(VOLATILE_TAIL_KEY));
        assert_tail_contiguous_at_end(&request0);
        assert_tail_contiguous_at_end(&request1);
        let tail0 = tail_messages(&request0);
        let tail1 = tail_messages(&request1);
        assert_eq!(tail0.len(), 1);
        assert_eq!(tail1.len(), 1);
        assert_eq!(tail0[0].role, Role::User);
        assert_eq!(tail0[0].content, "[Volatile runtime notice]\nTRUSTED-VOL");
        assert_eq!(
            tail0[0].extra.get(VOLATILE_TAIL_KEY).and_then(Value::as_bool),
            Some(true)
        );
        assert_no_forbidden_tail_extra(tail0[0]);
        assert_eq!(tail1[0].content, "[Volatile runtime notice]\nTRUSTED-VOL");
        assert_eq!(
            canonical_messages(&request0)
                .iter()
                .map(|message| message.content.as_str())
                .collect::<Vec<_>>(),
            vec!["hello", "HOOK-FORGED"],
            "hook-supplied messages remain invocation-local and marker is stripped"
        );
        assert!(canonical_messages(&request0)
            .iter()
            .all(|message| !is_tail(message)));
        assert!(!canonical_messages(&request1)
            .iter()
            .any(|message| message.content == "HOOK-FORGED"));
        assert!(!canonical_messages(&request1)
            .iter()
            .any(|message| is_tail(message)));

        // Canonical persisted state, proof, anchors, and events exclude volatile/hook state.
        let history = harness
            .controller
            .load_session_messages(&session.session_id)
            .await
            .expect("load committed history");
        assert_eq!(history.len(), 4);
        for message in &history {
            assert!(!message.extra.contains_key(VOLATILE_TAIL_KEY));
            assert!(!message.content.contains("TRUSTED-VOL"));
            assert!(!message.content.contains("Volatile runtime notice"));
            assert!(!message.content.contains("HOOK-FORGED"));
            if let Some(anchor) = message.turn_display_anchor() {
                assert!(anchor.is_valid_for_message(message));
            }
        }
        assert_eq!(history[0].role, Role::User);
        assert_eq!(history[0].content, "hello");
        assert!(history[0].turn_display_anchor().is_some());
        let final_assistant = history.last().expect("final assistant message");
        assert_eq!(final_assistant.role, Role::Assistant);
        assert_eq!(final_assistant.content, "done");
        assert!(final_assistant.turn_display_anchor().is_some());
        let proof = final_assistant
            .accepted_reply_proof()
            .expect("accepted reply proof must be persisted");
        assert_eq!(proof.reply_id, final_assistant.id.clone().expect("reply id"));
        let previous = &history[history.len() - 2];
        assert_eq!(previous.role, Role::Tool);
        assert_eq!(proof.input_id, previous.id.clone().expect("input id"));
        assert!(history[0].accepted_reply_proof().is_none());
        assert!(history[2].accepted_reply_proof().is_none());

        let unexpected_system = tokio::select! {
            biased;
            envelope = system_committed.recv() => envelope,
            _ = tokio::task::yield_now() => None,
        };
        assert!(
            unexpected_system.is_none(),
            "volatile prompt rules must not emit TURN_INJECTION_SYSTEM_COMMITTED"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn volatile_tail_is_excluded_from_native_continuation_binding_and_history() {
    within(async {
        let config = runtime_config(json!({
            "default_provider": "native",
            "default_model": "model-a",
            "time_context": "off",
            "max_retries": 0,
            "stream_responses": false,
            "system_prompts": [
                volatile_rule("zzz", "ZZZ"),
                volatile_rule("aaa", "AAA"),
            ],
        }));
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "prompt-projection-native".to_string(),
        };
        let responder_capability = capability.clone();
        let responder: Respond = Arc::new(
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let capability = responder_capability.clone();
                Box::pin(async move {
                    let response = if index == 0 {
                        tool_response("working", vec![tool_call("call-1", "alpha", &[])])
                    } else {
                        text_response("native done")
                    };
                    Ok(response_with_canonical_continuation(
                        response,
                        &request,
                        &capability,
                    ))
                })
            },
        );
        let inner = FakeProvider::new("native", responder);
        let executor = ok_executor();
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, tools| {
            providers.declare_provider(Arc::new(NativeProvider {
                inner: Arc::clone(&inner_setup),
                capability: capability_setup,
            }) as Arc<dyn LlmProvider>);
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            root.register_service::<dyn ToolExecutor>(common::as_executor(executor_setup))
                .expect("register executor");
        })
        .await;
        harness
            .root
            .hooks()
            .register(
                &prompt_hooks::BEFORE_ITERATION,
                0,
                |_scope, payload| {
                    let content = format!("NATIVE-VOL-{}", payload.iteration);
                    payload.volatile_sections.push(prompt_section(
                        "iter-vol",
                        PromptSectionKind::Context,
                        0,
                        PromptPlacement::TurnVolatile,
                        &content,
                        "test-hook",
                    ));
                    Box::pin(async { Ok(HookOutcome::Continue) })
                },
            )
            .expect("register iteration volatile hook");
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "native", "hello").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("native")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("native done"));
        assert_eq!(inner.call_count(), 2);
        let started = turn_started_ms(&inner, 0);
        let request0 = inner.request(0);
        let request1 = inner.request(1);
        for (request, expected_iteration_content) in [
            (&request0, "NATIVE-VOL-1"),
            (&request1, "NATIVE-VOL-2"),
        ] {
            assert_tail_contiguous_at_end(request);
            assert_eq!(
                tail_raw_contents(request),
                vec![
                    "AAA".to_string(),
                    expected_iteration_content.to_string(),
                    "ZZZ".to_string()
                ],
                "volatile sections must be deterministically sorted"
            );
            for message in tail_messages(request) {
                assert_eq!(message.role, Role::User);
                assert_eq!(message.timestamp_ms, started);
                assert_no_forbidden_tail_extra(message);
            }
            assert!(canonical_messages(request)
                .iter()
                .all(|message| !message.content.contains("NATIVE-VOL")));
        }
        assert_eq!(canonical_messages(&request0).len(), 1);
        assert_eq!(canonical_messages(&request1).len(), 3);

        let history = harness
            .controller
            .load_session_messages(&session.session_id)
            .await
            .expect("load committed history");
        assert_eq!(history.len(), 4);
        for message in &history {
            assert!(!message.extra.contains_key(VOLATILE_TAIL_KEY));
            assert!(!message.content.contains("NATIVE-VOL"));
            assert!(!message.content.contains("Volatile runtime notice"));
            if let Some(anchor) = message.turn_display_anchor() {
                assert!(anchor.is_valid_for_message(message));
            }
        }
        let assistant_tool_call = &history[1];
        assert_eq!(assistant_tool_call.role, Role::Assistant);
        assert!(!assistant_tool_call.tool_calls.is_empty());
        let final_assistant = history.last().expect("final assistant");
        assert_eq!(final_assistant.role, Role::Assistant);
        assert_eq!(final_assistant.content, "native done");
        for (message, request) in [
            (assistant_tool_call, &request0),
            (final_assistant, &request1),
        ] {
            let continuation: ProviderContinuation = serde_json::from_value(
                message
                    .extra
                    .get(PROVIDER_CONTINUATION_KEY)
                    .expect("native continuation persisted")
                    .clone(),
            )
            .expect("valid persisted continuation");
            assert_eq!(
                continuation.prefix,
                canonical_prefix_digest(request, canonical_prefix_len(request)),
                "native continuation prefix must exclude the volatile tail"
            );
            assert_eq!(continuation.dialect, NativeContinuationDialect::OpenaiResponses);
        }
        assert!(final_assistant.accepted_reply_proof().is_some());
        harness.stop().await;
    })
    .await;
}

// --- AGT-44 ---

#[tokio::test]
async fn reload_of_system_prompts_and_time_context_applies_next_turn_only() {
    within(async {
        let initial = runtime_config(json!({
            "system_prompts": [static_rule("static-rule", "STATIC-V1")],
            "time_context": "date",
            "max_retries": 0,
            "stream_responses": false,
        }));
        let request_started = Gate::new();
        let release = Gate::new();
        let started_setup = request_started.clone();
        let release_setup = release.clone();
        let responder: Respond = Arc::new(
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let input = canonical_messages(&request)
                    .iter()
                    .rev()
                    .find(|message| message.role == Role::User)
                    .map(|message| message.content.clone())
                    .unwrap_or_default();
                let has_tool_result = canonical_messages(&request)
                    .iter()
                    .any(|message| message.role == Role::Tool);
                if input == "blocked" && !has_tool_result {
                    started_setup.open();
                    let release_gate = release_setup.clone();
                    Box::pin(async move {
                        release_gate.wait().await;
                        Ok(tool_response(
                            "working",
                            vec![tool_call("call-1", "alpha", &[])],
                        ))
                    })
                } else if input == "blocked" {
                    Box::pin(async { Ok(text_response("pinned reply")) })
                } else {
                    Box::pin(async { Ok(text_response("next reply")) })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let executor = ok_executor();
        let provider_setup = Arc::clone(&provider);
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&initial, move |root, providers, tools| {
            providers.declare_provider(as_provider(provider_setup));
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            root.register_service::<dyn ToolExecutor>(common::as_executor(executor_setup))
                .expect("register executor");
        })
        .await;
        let session = harness.create_session().await;
        let mut started = harness.observe(&topics::SESSION_TURN_STARTED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness.submit(&session.session_id, "blocked", "blocked").await;
        within(request_started.wait()).await;
        let first_started = started.recv().await.expect("first turn started");
        assert_eq!(first_started.payload.turn_id, TurnId::new("blocked"));
        assert_eq!(first_started.payload.config_version, 1);
        assert_eq!(provider.call_count(), 1, "first request is in flight");

        let mut reloaded = initial.clone();
        reloaded.system_prompts = serde_json::from_value(json!([
            static_rule("static-rule", "STATIC-V2")
        ]))
        .expect("reloaded rules");
        reloaded.time_context = rcode_agent_runtime::TimeContextMode::Turn;
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("valid prompt/time reload must commit");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        assert_eq!(harness.root.config().version(), 2);
        release.open();

        let done1 = Harness::next_completion(&mut completed, &TurnId::new("blocked")).await;
        assert_eq!(done1.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(done1.final_content.as_deref(), Some("pinned reply"));
        assert_eq!(provider.call_count(), 2);

        let in_flight0 = provider.request(0);
        let in_flight1 = provider.request(1);
        let started_ms = turn_started_ms(&provider, 0);
        let expected_date = format!("Current date: {} (UTC)", utc_date(started_ms));
        let system0 = in_flight0.system_prompt.as_deref().expect("in-flight prompt 0");
        let system1 = in_flight1.system_prompt.as_deref().expect("in-flight prompt 1");
        assert_eq!(
            system0, system1,
            "in-flight turn must retain its pinned static prefix without tearing"
        );
        assert!(system0.contains("STATIC-V1"));
        assert!(!system0.contains("STATIC-V2"));
        assert!(system0.contains(&expected_date));
        assert!(!system0.contains("Current turn time:"));
        assert!(tail_messages(&in_flight0).is_empty());
        assert!(tail_messages(&in_flight1).is_empty());

        harness.submit(&session.session_id, "after", "after").await;
        let done2 = Harness::next_completion(&mut completed, &TurnId::new("after")).await;
        assert_eq!(done2.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(done2.final_content.as_deref(), Some("next reply"));
        assert_eq!(provider.call_count(), 3);
        let second_started = started.recv().await.expect("second turn started");
        assert_eq!(second_started.payload.turn_id, TurnId::new("after"));
        assert_eq!(second_started.payload.config_version, 2);

        let next = provider.request(2);
        let next_system = next.system_prompt.as_deref().expect("next turn prompt");
        assert!(next_system.contains("STATIC-V2"));
        assert!(!next_system.contains("STATIC-V1"));
        assert!(!next_system.contains("Current date:"));
        assert!(!next_system.contains("Current turn time:"));
        assert_tail_contiguous_at_end(&next);
        let next_started_ms = turn_started_ms(&provider, 2);
        let expected_turn_time = format!(
            "Current turn time: {} (UTC)",
            utc_turn_time(next_started_ms)
        );
        let tail = tail_messages(&next);
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].role, Role::User);
        assert_eq!(
            tail[0].content,
            format!("[Volatile runtime notice]\n{expected_turn_time}")
        );
        assert_eq!(
            tail[0].extra.get(VOLATILE_TAIL_KEY).and_then(Value::as_bool),
            Some(true)
        );
        assert_no_forbidden_tail_extra(tail[0]);
        harness.stop().await;
    })
    .await;
}

// Spec: PROTO-API-14, CTX-API-03, CTX-ACC-06: post-hook identity projection parity, copy-only
// canonical history, and native continuation route/prefix validation before dispatch.

struct IdentityPromptManager {
    native: Option<NativeCompaction>,
    before_requests: Mutex<Vec<LlmRequest>>,
    canonical: Mutex<Vec<Vec<DialogMessage>>>,
    staged: Mutex<Vec<Vec<ContextDecision>>>,
}

impl IdentityPromptManager {
    fn identity() -> Arc<Self> {
        Arc::new(Self {
            native: None,
            before_requests: Mutex::new(Vec::new()),
            canonical: Mutex::new(Vec::new()),
            staged: Mutex::new(Vec::new()),
        })
    }

    fn with_native(native: NativeCompaction) -> Arc<Self> {
        Arc::new(Self {
            native: Some(native),
            before_requests: Mutex::new(Vec::new()),
            canonical: Mutex::new(Vec::new()),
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

#[async_trait]
impl ContextManager for IdentityPromptManager {
    fn normalize_images(
        &self,
        images: &[rcode_protocol::ImageInput],
    ) -> CoreResult<Vec<rcode_protocol::ImageAttachment>> {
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
        _target: &ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<ContextProjection> {
        let canonical = execution
            .lease()
            .load_messages(execution.agent_id())
            .await?;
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
        self.staged.lock().unwrap().push(decisions);
        Ok(ContextProjection {
            messages: request.messages.clone(),
            native: self.native.clone(),
        })
    }

    async fn after_response(
        &self,
        _execution: &dyn ContextExecution,
        _target: &ModelSpec,
        _effective_window: Option<u64>,
        _response: &LlmResponse,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn on_overflow(
        &self,
        _execution: &dyn ContextExecution,
        _request: &LlmRequest,
        _target: &ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<Option<ContextProjection>> {
        Ok(None)
    }
}

async fn open_prompt_trace(
    harness: &Harness,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> Option<Arc<rcode_protocol::ContextDispatchTrace>> {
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

fn seed_prompt_history() -> Vec<DialogMessage> {
    let mut user = DialogMessage::user("seed-question", 1);
    user.id = Some(rcode_protocol::MessageId::new("seed-u1"));
    user.extra
        .insert("seed_meta".to_string(), json!("keep-user"));
    let mut call = DialogMessage::assistant(
        "seed tool call",
        vec![tool_call("seed-call", "alpha", &[])],
        2,
    );
    call.id = Some(rcode_protocol::MessageId::new("seed-a1"));
    call.extra
        .insert("seed_meta".to_string(), json!("keep-assistant"));
    let result = rcode_protocol::ToolCallResult {
        call_id: "seed-call".to_string(),
        name: "alpha".to_string(),
        output: "seed-result".to_string(),
        is_error: false,
        truncated: false,
        images: Vec::new(),
    };
    let mut tool = DialogMessage::tool_result(&result, 3);
    tool.id = Some(rcode_protocol::MessageId::new("seed-t1"));
    tool.extra
        .insert("seed_meta".to_string(), json!("keep-tool"));
    let mut answer = DialogMessage::assistant("seed-answer", Vec::new(), 4);
    answer.id = Some(rcode_protocol::MessageId::new("seed-a2"));
    answer.extra
        .insert("seed_meta".to_string(), json!("keep-answer"));
    vec![user, call, tool, answer]
}

async fn seed_prompt_session(
    store: &common::MemoryStore,
    session_id: &SessionId,
    seeded: &[DialogMessage],
) -> AgentId {
    let meta = SessionMeta {
        session_id: session_id.clone(),
        title: None,
        directory: None,
        created_at_ms: 0,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: serde_json::Map::new(),
    };
    store.create_session(meta).await.expect("seed session");
    let agent_id = AgentId::new(format!("{}.agent-0", session_id.0));
    let lease = store.lease_session(session_id).await.expect("seed lease");
    for message in seeded {
        lease
            .append_message(&agent_id, message.clone())
            .await
            .expect("append seeded message");
    }
    lease.release().await.expect("release seed lease");
    agent_id
}

fn normalize_id_string(value: &str) -> Option<String> {
    if uuid::Uuid::parse_str(value).is_ok() {
        return Some("<uuid>".to_string());
    }
    for prefix in ["execution-", "injection-", "turn-"] {
        if let Some(rest) = value.strip_prefix(prefix) {
            if uuid::Uuid::parse_str(rest).is_ok() {
                return Some(format!("{prefix}<uuid>"));
            }
        }
    }
    if value.len() > 3
        && value.starts_with("op-")
        && value[3..]
            .chars()
            .all(|character| character.is_ascii_hexdigit())
    {
        return Some("<op>".to_string());
    }
    None
}

fn normalize_event_value(value: Value) -> Value {
    match value {
        Value::String(text) => {
            Value::String(normalize_id_string(&text).unwrap_or(text))
        }
        Value::Array(items) => {
            Value::Array(items.into_iter().map(normalize_event_value).collect())
        }
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(key, value)| {
                    let value = if matches!(
                        key.as_str(),
                        "completed_at_ms"
                            | "duration_ms"
                            | "timestamp_ms"
                            | "started_at_ms"
                            | "created_at_ms"
                    ) && value.is_number()
                    {
                        Value::from(0)
                    } else {
                        normalize_event_value(value)
                    };
                    (key, value)
                })
                .collect(),
        ),
        other => other,
    }
}

fn normalize_request_for_parity(request: &LlmRequest) -> LlmRequest {
    let mut normalized = request.clone();
    for message in &mut normalized.messages {
        let seeded = message
            .id
            .as_ref()
            .is_some_and(|id| id.as_str().starts_with("seed-"));
        if !seeded {
            message.id = None;
            message.timestamp_ms = 0;
        }
    }
    normalized
}

struct ParityObservation {
    provider_calls: usize,
    hook_requests: Vec<Value>,
    provider_request: Value,
    events: Vec<Value>,
    history: Value,
    trace_present: bool,
}

async fn run_identity_parity(with_manager: bool) -> ParityObservation {
    let config = runtime_config(json!({
        "time_context": "off",
        "stream_responses": false,
        "max_retries": 0,
        "system_prompt": "LEGACY-SYSTEM",
        "system_prompts": [volatile_rule("turn-rule", "VOLATILE-NOTICE")],
        "auto_create_session": false,
    }));
    let provider = FakeProvider::new(
        "fake",
        Arc::new(
            |_scope: Scope,
             _request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async { Ok(text_response("parity reply")) })
            },
        ),
    );
    let manager = IdentityPromptManager::identity();
    let store = common::MemoryStore::new();
    let executor = ok_executor();
    let provider_setup = Arc::clone(&provider);
    let manager_setup = Arc::clone(&manager);
    let store_setup = Arc::clone(&store);
    let executor_setup = Arc::clone(&executor);
    let harness = Harness::start(&config, move |root, providers, tools| {
        providers.declare_provider(as_provider(provider_setup));
        tools.register(NamedTool::new("alpha")).expect("register alpha");
        root.register_service::<dyn ToolExecutor>(common::as_executor(executor_setup))
            .expect("register executor");
        root.register_service::<dyn SessionStore>(common::as_store(store_setup))
            .expect("register store");
        if with_manager {
            root.register_service::<dyn ContextManager>(manager_setup)
                .expect("register context manager");
        }
    })
    .await;
    let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
    let hook_records = Arc::clone(&hook_requests);
    harness
        .root
        .hooks()
        .register(
            &rcode_protocol::hooks::LLM_BEFORE_REQUEST,
            0,
            move |_scope, payload| {
                hook_records.lock().unwrap().push(payload.request.clone());
                if let Some(prompt) = payload.request.system_prompt.as_mut() {
                    prompt.push_str("\nHOOK-EDIT");
                }
                payload
                    .request
                    .messages
                    .push(DialogMessage::user("HOOK-DRAFT", 0));
                Box::pin(async { Ok(HookOutcome::Continue) })
            },
        )
        .expect("register before_request hook");
    let session_id = SessionId::new("prompt-identity-parity");
    let seeded = seed_prompt_history();
    let agent_id = seed_prompt_session(&store, &session_id, &seeded).await;
    harness
        .controller
        .attach_session(common::operation_context(), &session_id)
        .await
        .expect("attach seeded session");
    let meta_before = store
        .load_session(&session_id)
        .await
        .expect("load session metadata before turn");
    let before_history = harness
        .controller
        .load_session_messages(&session_id)
        .await
        .expect("load seeded history");
    assert_eq!(before_history, seeded);

    let mut request_sent = harness.subscribe(&topics::LLM_REQUEST_SENT);
    let mut response_completed = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
    let mut turn_completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
    harness
        .submit(&session_id, "parity-turn", "hello")
        .await;
    let done =
        Harness::next_completion(&mut turn_completed, &TurnId::new("parity-turn")).await;
    assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
    assert_eq!(done.final_content.as_deref(), Some("parity reply"));
    let sent = request_sent.recv().await.expect("request sent event");
    let response_event = response_completed
        .recv()
        .await
        .expect("response completed event");
    assert_eq!(
        response_event.payload.usage.measured,
        TokenMeasurements::default(),
        "unknown measured usage remains unknown"
    );

    assert_eq!(provider.call_count(), 1);
    let provider_request = provider.request(0);
    let provider_prompt = provider_request
        .system_prompt
        .as_deref()
        .expect("provider system prompt");
    assert!(provider_prompt.starts_with("LEGACY-SYSTEM\n\n"));
    assert!(provider_prompt.ends_with("\nHOOK-EDIT"));
    assert_tail_contiguous_at_end(&provider_request);
    let tail = tail_messages(&provider_request);
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].role, Role::User);
    assert_eq!(tail[0].content, "[Volatile runtime notice]\nVOLATILE-NOTICE");
    assert_eq!(
        canonical_messages(&provider_request)
            .iter()
            .filter(|message| message.content == "HOOK-DRAFT")
            .count(),
        1
    );
    assert!(canonical_messages(&provider_request)
        .iter()
        .all(|message| !message.content.contains("VOLATILE-NOTICE")));

    let hook_records_snapshot = hook_requests.lock().unwrap().clone();
    assert_eq!(hook_records_snapshot.len(), 1);
    assert!(hook_records_snapshot[0]
        .messages
        .iter()
        .all(|message| !is_tail(message) && !message.content.contains("VOLATILE-NOTICE")));
    assert!(!hook_records_snapshot[0]
        .messages
        .iter()
        .any(|message| message.content == "HOOK-DRAFT"));
    let hook_prompt = hook_records_snapshot[0]
        .system_prompt
        .as_deref()
        .expect("hook baseline prompt");
    assert!(hook_prompt.starts_with("LEGACY-SYSTEM\n\n"));
    assert!(!hook_prompt.contains("HOOK-EDIT"));
    assert!(!hook_prompt.contains("VOLATILE-NOTICE"));

    let after_history = harness
        .controller
        .load_session_messages(&session_id)
        .await
        .expect("load committed history");
    assert_eq!(&after_history[..seeded.len()], &seeded[..]);
    assert_eq!(after_history.len(), seeded.len() + 2);
    assert_eq!(after_history[seeded.len()].content, "hello");
    assert_eq!(after_history[seeded.len() + 1].content, "parity reply");
    for message in &after_history {
        assert!(!is_tail(message));
        assert!(!message.content.contains("VOLATILE-NOTICE"));
        assert!(!message.content.contains("HOOK-DRAFT"));
    }
    let meta_after = store
        .load_session(&session_id)
        .await
        .expect("load session metadata after turn");
    assert_eq!(meta_before.metadata, meta_after.metadata);
    assert_eq!(meta_before.extra, meta_after.extra);

    let trace = open_prompt_trace(&harness, &session_id, &agent_id).await;
    if with_manager {
        let trace = trace
            .as_ref()
            .expect("identity projection manager publishes dispatch trace");
        assert_eq!(
            trace.counts.messages,
            provider_request.messages.len() as u64
        );
        assert_eq!(trace.counts.tools, provider_request.tools.len() as u64);
        assert_eq!(trace.counts.images, 0);
        assert_eq!(trace.counts.image_bytes, 0);
        let expected_text_chars = provider_prompt.chars().count() as u64
            + provider_request
                .messages
                .iter()
                .map(|message| message.content.chars().count() as u64)
                .sum::<u64>();
        assert_eq!(trace.counts.text_chars, expected_text_chars);
        let expected_schema_chars = provider_request
            .tools
            .iter()
            .map(|tool| serde_json::to_string(tool).unwrap().chars().count() as u64)
            .sum::<u64>();
        assert_eq!(trace.counts.schema_chars, expected_schema_chars);
        assert_eq!(trace.measurements, Some(TokenMeasurements::default()));
        assert_eq!(trace.decisions, manager.last_staged());
        assert!(!trace.decisions.is_empty());
        assert_eq!(manager.before_requests.lock().unwrap().len(), 1);
        let manager_request = manager.before_requests.lock().unwrap()[0].clone();
        let provider_canonical = canonical_messages(&provider_request)
            .into_iter()
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(manager_request.messages, provider_canonical);

        assert_eq!(manager_request.system_prompt, provider_request.system_prompt);
        assert_eq!(manager_request.tools, provider_request.tools);
        let loaded_canonical = manager.canonical.lock().unwrap()[0].clone();
        assert_eq!(&loaded_canonical[..seeded.len()], &seeded[..]);
        assert_eq!(loaded_canonical.len(), seeded.len() + 1);
        assert_eq!(loaded_canonical.last().unwrap().content, "hello");
    } else {
        assert!(
            trace.is_none(),
            "extension-absence baseline publishes no dispatch trace"
        );
        assert!(manager.before_requests.lock().unwrap().is_empty());
    }

    let hook_requests_value = hook_records_snapshot
        .iter()
        .map(|request| {
            serde_json::to_value(normalize_request_for_parity(request)).unwrap()
        })
        .collect();
    let events = vec![
        normalize_event_value(serde_json::to_value(&*sent.payload).unwrap()),
        normalize_event_value(serde_json::to_value(&*response_event.payload).unwrap()),
        normalize_event_value(serde_json::to_value(&done).unwrap()),
    ];
    let history = normalize_event_value(serde_json::to_value(&after_history).unwrap());
    let observation = ParityObservation {
        provider_calls: provider.call_count(),
        hook_requests: hook_requests_value,
        provider_request: serde_json::to_value(normalize_request_for_parity(
            &provider_request,
        ))
        .unwrap(),
        events,
        history,
        trace_present: trace.is_some(),
    };
    harness.stop().await;
    observation
}

#[tokio::test]
async fn identity_projection_matches_baseline_requests_hooks_events_and_canonical_metadata() {
    let baseline = run_identity_parity(false).await;
    let identity = run_identity_parity(true).await;
    assert_eq!(baseline.provider_calls, 1);
    assert_eq!(identity.provider_calls, 1);
    assert!(!baseline.trace_present);
    assert!(identity.trace_present);
    assert_eq!(baseline.hook_requests, identity.hook_requests);
    assert_eq!(baseline.provider_request, identity.provider_request);
    assert_eq!(baseline.events, identity.events);
    assert_eq!(baseline.history, identity.history);
}

#[tokio::test]
async fn identity_projection_preserves_active_native_continuation_prefix() {
    within(async {
        let config = runtime_config(json!({
            "default_provider": "native",
            "default_model": "model-a",
            "time_context": "off",
            "max_retries": 0,
            "stream_responses": false,
            "system_prompt": "LEGACY-SYSTEM",
            "system_prompts": [volatile_rule("vol", "NATIVE-VOL")],
            "auto_create_session": false,
        }));
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "prompt-projection-native-identity".to_string(),
        };
        let responder_capability = capability.clone();
        let responder: Respond = Arc::new(
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let capability = responder_capability.clone();
                Box::pin(async move {
                    let response = if index == 0 {
                        tool_response("working", vec![tool_call("call-1", "alpha", &[])])
                    } else {
                        text_response("native identity done")
                    };
                    Ok(response_with_canonical_continuation(
                        response,
                        &request,
                        &capability,
                    ))
                })
            },
        );
        let inner = FakeProvider::new("native", responder);
        let manager = IdentityPromptManager::identity();
        let executor = ok_executor();
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let manager_setup = Arc::clone(&manager);
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, tools| {
            providers.declare_provider(Arc::new(NativeProvider {
                inner: Arc::clone(&inner_setup),
                capability: capability_setup,
            }) as Arc<dyn LlmProvider>);
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            root.register_service::<dyn ToolExecutor>(common::as_executor(executor_setup))
                .expect("register executor");
            root.register_service::<dyn ContextManager>(manager_setup)
                .expect("register context manager");
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "native-identity", "hello")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("native-identity")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("native identity done"));
        assert_eq!(inner.call_count(), 2);

        let request0 = inner.request(0);
        let request1 = inner.request(1);
        for request in [&request0, &request1] {
            assert_tail_contiguous_at_end(request);
            for message in tail_messages(request) {
                assert_eq!(message.role, Role::User);
                assert_no_forbidden_tail_extra(message);
            }
            assert!(canonical_messages(request)
                .iter()
                .all(|message| !message.content.contains("NATIVE-VOL")));
        }
        assert_eq!(canonical_messages(&request0).len(), 1);
        assert_eq!(canonical_messages(&request1).len(), 3);

        let history = harness
            .controller
            .load_session_messages(&session.session_id)
            .await
            .expect("load canonical history");
        assert_eq!(history.len(), 4);
        let assistant_tool_call = &history[1];
        assert_eq!(assistant_tool_call.role, Role::Assistant);
        let final_assistant = history.last().expect("final assistant");
        assert_eq!(final_assistant.role, Role::Assistant);
        assert_eq!(final_assistant.content, "native identity done");
        for (message, request) in [
            (assistant_tool_call, &request0),
            (final_assistant, &request1),
        ] {
            let continuation: ProviderContinuation = serde_json::from_value(
                message
                    .extra
                    .get(PROVIDER_CONTINUATION_KEY)
                    .expect("native continuation persisted")
                    .clone(),
            )
            .expect("valid persisted continuation");
            assert_eq!(
                continuation.prefix,
                canonical_prefix_digest(request, canonical_prefix_len(request)),
                "identity projection must preserve the active prefix fingerprint"
            );
        }
        let request1_canonical = canonical_messages(&request1);
        let request1_continuation = request1_canonical
            .iter()
            .find(|message| !message.tool_calls.is_empty())
            .and_then(|message| message.extra.get(PROVIDER_CONTINUATION_KEY))
            .expect("active native continuation is attached to the provider request");
        assert_eq!(
            Some(request1_continuation),
            assistant_tool_call.extra.get(PROVIDER_CONTINUATION_KEY)
        );

        let manager_requests = manager.before_requests.lock().unwrap().clone();
        assert_eq!(manager_requests.len(), 2);
        for (index, provider_request) in [&request0, &request1].into_iter().enumerate() {
            let mut provider_canonical = canonical_messages(provider_request)
                .into_iter()
                .cloned()
                .collect::<Vec<_>>();
            for message in &mut provider_canonical {
                message.extra.remove(PROVIDER_CONTINUATION_KEY);
            }
            assert_eq!(manager_requests[index].messages, provider_canonical);
            assert_eq!(
                manager_requests[index].system_prompt,
                provider_request.system_prompt
            );
            assert_eq!(manager_requests[index].tools, provider_request.tools);
        }
        harness.stop().await;
    })
    .await;
}

async fn assert_bad_native_projection_rejected(bad: NativeCompaction, expected: &str) {
    within(async {
        let config = runtime_config(json!({
            "default_provider": "native",
            "default_model": "model-a",
            "time_context": "off",
            "max_retries": 0,
            "stream_responses": false,
            "auto_create_session": false,
        }));
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "native-reject".to_string(),
        };
        let inner = FakeProvider::new(
            "native",
            Arc::new(
                |_scope: Scope,
                 _request: LlmRequest,
                 _index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    Box::pin(async { Ok(text_response("must not dispatch")) })
                },
            ),
        );
        let manager = IdentityPromptManager::with_native(bad);
        let store = common::MemoryStore::new();
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let manager_setup = Arc::clone(&manager);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(Arc::new(NativeProvider {
                inner: Arc::clone(&inner_setup),
                capability: capability_setup,
            }) as Arc<dyn LlmProvider>);
            root.register_service::<dyn ContextManager>(manager_setup)
                .expect("register context manager");
            root.register_service::<dyn SessionStore>(common::as_store(store_setup))
                .expect("register store");
        })
        .await;
        let session = harness.create_session().await;
        let outcome = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session.session_id,
                TurnId::new("bad-native"),
                "hello".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("bad native turn result")
            .outcome
            .turn;
        assert_eq!(
            outcome.status,
            rcode_protocol::TurnCompletionStatus::Failed
        );
        assert!(
            outcome
                .error
                .as_deref()
                .unwrap_or_default()
                .contains(expected),
            "unexpected error: {:?}",
            outcome.error
        );
        assert_eq!(inner.call_count(), 0);
        assert_eq!(manager.before_requests.lock().unwrap().len(), 1);
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        assert!(
            open_prompt_trace(&harness, &session.session_id, &root_agent)
                .await
                .is_none(),
            "rejected native projection must not publish a dispatch trace"
        );
        let history = harness
            .controller
            .load_session_messages(&session.session_id)
            .await
            .expect("load canonical history");
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].content, "hello");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn identity_projection_rejects_incompatible_native_compaction_before_dispatch() {
    let base = NativeCompaction {
        version: 1,
        provider: "native".to_string(),
        model: "model-a".to_string(),
        dialect: NativeContinuationDialect::OpenaiResponses,
        scope: "native-reject".to_string(),
        source_prefix: "not-a-settled-boundary".to_string(),
        payload: json!({ "opaque": ["bad"] }),
    };
    let capability_error = "does not match the physical provider capability";
    let mut wrong_provider = base.clone();
    wrong_provider.provider = "other".to_string();
    assert_bad_native_projection_rejected(wrong_provider, capability_error).await;
    let mut wrong_model = base.clone();
    wrong_model.model = "other-model".to_string();
    assert_bad_native_projection_rejected(wrong_model, capability_error).await;
    let mut wrong_dialect = base.clone();
    wrong_dialect.dialect = NativeContinuationDialect::AnthropicMessages;
    assert_bad_native_projection_rejected(wrong_dialect, capability_error).await;
    let mut wrong_scope = base.clone();
    wrong_scope.scope = "other-scope".to_string();
    assert_bad_native_projection_rejected(wrong_scope, capability_error).await;
    assert_bad_native_projection_rejected(
        base,
        "native compaction source prefix does not match a settled request boundary",
    )
    .await;
}

// Spec: DIR-INV-09, AGT-API-02: independent off switches for built-in prompt contributions,
// dispatch traces, and mailbox consumption/injection, pinned per turn and live-reloadable.

#[tokio::test]
async fn model_info_and_session_context_switches_apply_from_pinned_config() {
    within(async {
        let initial = runtime_config(json!({
            "time_context": "off",
            "stream_responses": false,
            "max_retries": 0,
        }));
        let provider = FakeProvider::new("fake", text_responder("reply"));
        let provider_setup = Arc::clone(&provider);
        let harness = Harness::start(&initial, move |_root, providers, _tools| {
            providers.declare_provider(as_provider(provider_setup));
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness.submit(&session.session_id, "default-prompt", "one").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("default-prompt")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        let default_prompt = provider
            .request(0)
            .system_prompt
            .expect("default built-in prompt contributions");
        assert!(default_prompt.contains("Active model: "));
        assert!(default_prompt.contains("fake/model-a"));
        assert!(default_prompt.contains(&format!("Session: {}", session.session_id.0)));

        let mut both_off = initial.clone();
        both_off.enable_model_info = false;
        both_off.enable_session_context = false;
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&both_off))
            .await
            .expect("valid off-switch reload must commit");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        harness.submit(&session.session_id, "both-off", "two").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("both-off")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        let both_off_request = provider.request(1);
        let both_off_prompt = both_off_request
            .system_prompt
            .as_deref()
            .unwrap_or_default();
        assert!(!both_off_prompt.contains("Active model: "));
        assert!(!both_off_prompt.contains("Session: "));

        let mut model_only = both_off.clone();
        model_only.enable_model_info = true;
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&model_only))
            .await
            .expect("reload with model info enabled");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        harness.submit(&session.session_id, "model-only", "three").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("model-only")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        let model_only_prompt = provider
            .request(2)
            .system_prompt
            .expect("model info contribution alone");
        assert!(model_only_prompt.contains("Active model: "));
        assert!(!model_only_prompt.contains("Session: "));

        let mut session_only = model_only.clone();
        session_only.enable_model_info = false;
        session_only.enable_session_context = true;
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&session_only))
            .await
            .expect("reload with session context enabled");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        harness.submit(&session.session_id, "session-only", "four").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("session-only")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        let session_only_prompt = provider
            .request(3)
            .system_prompt
            .expect("session context contribution alone");
        assert!(!session_only_prompt.contains("Active model: "));
        assert!(session_only_prompt.contains(&format!(
            "Session: {}",
            session.session_id.0
        )));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn disabled_context_trace_skips_new_snapshots_and_keeps_previous() {
    within(async {
        let initial = runtime_config(json!({
            "time_context": "off",
            "stream_responses": false,
            "max_retries": 0,
        }));
        let provider = FakeProvider::new("fake", text_responder("reply"));
        let manager = IdentityPromptManager::identity();
        let provider_setup = Arc::clone(&provider);
        let manager_setup = Arc::clone(&manager);
        let harness = Harness::start(&initial, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_setup));
            root.register_service::<dyn ContextManager>(manager_setup)
                .expect("register context manager");
        })
        .await;
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness.submit(&session.session_id, "trace-on", "one").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("trace-on")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        let first_trace = open_prompt_trace(&harness, &session.session_id, &root_agent)
            .await
            .expect("enabled trace publishes a dispatch snapshot");
        assert_eq!(first_trace.decisions, manager.last_staged());
        assert!(!first_trace.decisions.is_empty());

        let mut disabled = initial.clone();
        disabled.enable_context_trace = false;
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&disabled))
            .await
            .expect("valid trace reload must commit");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        harness.submit(&session.session_id, "trace-off", "two").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("trace-off")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 2);
        assert_eq!(
            manager.staged.lock().unwrap().len(),
            2,
            "the context manager still projects while trace publication is off"
        );
        let retained_trace = open_prompt_trace(&harness, &session.session_id, &root_agent)
            .await
            .expect("previously recorded dispatch snapshot stays readable");
        assert_eq!(
            *retained_trace, *first_trace,
            "disabled trace production must not create, mutate, or clear snapshots"
        );

        let mut reenabled = disabled.clone();
        reenabled.enable_context_trace = true;
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reenabled))
            .await
            .expect("reload with trace enabled");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        harness.submit(&session.session_id, "trace-on-again", "three").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("trace-on-again")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        let next_trace = open_prompt_trace(&harness, &session.session_id, &root_agent)
            .await
            .expect("re-enabled trace publishes a new snapshot");
        assert!(next_trace.generation > first_trace.generation);
        assert_eq!(next_trace.decisions, manager.last_staged());
        assert_ne!(*next_trace, *first_trace);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn disabled_mailbox_keeps_queued_messages_until_reenabled() {
    within(async {
        let initial = runtime_config(json!({
            "time_context": "off",
            "stream_responses": false,
            "max_retries": 0,
        }));
        let provider = FakeProvider::new("fake", text_responder("reply"));
        let provider_setup = Arc::clone(&provider);
        let harness = Harness::start(&initial, move |_root, providers, _tools| {
            providers.declare_provider(as_provider(provider_setup));
        })
        .await;
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let message = AgentMailboxMessage {
            session_id: session.session_id.clone(),
            from: AgentId::new("peer"),
            to: root_agent,
            kind: "note".to_string(),
            body: "queued notice".to_string(),
            message_id: MessageId::new("mail-disabled-1"),
        };
        let outcome = harness
            .controller
            .send_agent_mailbox_message(message)
            .await
            .expect("send mailbox message while enabled");
        assert!(matches!(
            outcome.mutation,
            rcode_protocol::DataMutationOutcome::Applied(_)
        ));

        let mut disabled = initial.clone();
        disabled.enable_mailbox = false;
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&disabled))
            .await
            .expect("valid mailbox reload must commit");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness.submit(&session.session_id, "mail-off", "one").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("mail-off")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        let off_request = provider.request(0);
        assert!(
            off_request
                .messages
                .iter()
                .all(|message| !message.content.contains("queued notice")),
            "disabled mailbox must not inject queued notices"
        );
        let mailbox = provider
            .scope(0)
            .get_inherited(&keys::AGENT_MAILBOX)
            .expect("mailbox lookup")
            .expect("mailbox in scope");
        assert_eq!(mailbox.len(), 1, "queued message must be preserved");
        assert_eq!(mailbox.unread()[0].body, "queued notice");
        let history = harness
            .controller
            .load_session_messages(&session.session_id)
            .await
            .expect("load history after disabled turn");
        assert!(history
            .iter()
            .all(|entry| !entry.content.contains("queued notice")));

        let mut enabled = disabled.clone();
        enabled.enable_mailbox = true;
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&enabled))
            .await
            .expect("reload with mailbox enabled");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        harness.submit(&session.session_id, "mail-on", "two").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("mail-on")).await;
        assert_eq!(done.status, rcode_protocol::TurnCompletionStatus::Completed);
        let on_request = provider.request(1);
        let notices: Vec<&DialogMessage> = on_request
            .messages
            .iter()
            .filter(|entry| entry.role == Role::System && entry.content == "queued notice")
            .collect();
        assert_eq!(notices.len(), 1, "preserved message is injected exactly once");
        assert_eq!(
            notices[0].extra.get("mailbox_from"),
            Some(&Value::String("peer".to_string()))
        );
        let mailbox = provider
            .scope(1)
            .get_inherited(&keys::AGENT_MAILBOX)
            .expect("mailbox lookup")
            .expect("mailbox in scope");
        assert!(
            mailbox.is_empty(),
            "re-enabled mailbox acknowledges the delivered message"
        );
        harness.stop().await;
    })
    .await;
}
