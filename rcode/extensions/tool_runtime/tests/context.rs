//! `TOOL-API-03` / `TOOL-ACC-09`: direct public `execute_batch` calls require both inherited
//! caller states before any batch/call event, hook, tool execution, or other side effect.
//!
//! CTR-INV-07: isolated scopes, unique temp dirs, and deterministic queued-event checks; empty
//! identities are valid explicit IDs under `PROTO-API-01`.

mod common;

use common::{
    call, config_document, execute, init, post_init, register_tool, section, EchoTool,
};
use futures_util::FutureExt;
use rcode_core::{
    BoxFuture, CoreError, CoreResult, Extension, HookOutcome, Scope, ScopeFilter, StateKey,
};
use rcode_protocol::{
    hooks, keys, topics, AgentContextState, AgentId, ContextMode, SessionId, ToolCallRequest,
    ToolErrorHookPayload, ToolExecuteHookPayload, ToolExecutor, ToolResultHookPayload, TurnId,
    TurnState,
};
use serde_json::json;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tempfile::TempDir;

const HOOKS: StateKey<Vec<&'static str>> = StateKey::new("test.context.hooks");

fn agent_state(session: &str, agent: &str) -> AgentContextState {
    AgentContextState {
        session_id: SessionId::new(session),
        agent_id: AgentId::new(agent),
        parent_agent_id: None,
        depth: 0,
        context_mode: ContextMode::Isolated,
        allowed_tools: None,
        role: None,
    }
}

fn turn_state(session: &str, agent: &str, turn: &str) -> TurnState {
    TurnState {
        session_id: SessionId::new(session),
        agent_id: AgentId::new(agent),
        turn_id: TurnId::new(turn),
        iteration: 1,
        provider: "mock".to_string(),
        model: "mock".to_string(),
        started_at_ms: 1,
    }
}

fn record_before<'a>(
    scope: &'a Scope,
    _payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let _ = scope.update_local(&HOOKS, |hooks| hooks.push("before"));
        Ok(HookOutcome::Continue)
    })
}

fn record_after<'a>(
    scope: &'a Scope,
    _payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let _ = scope.update_local(&HOOKS, |hooks| hooks.push("after"));
        Ok(HookOutcome::Continue)
    })
}

fn record_error<'a>(
    scope: &'a Scope,
    _payload: &'a mut ToolErrorHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let _ = scope.update_local(&HOOKS, |hooks| hooks.push("error"));
        Ok(HookOutcome::Continue)
    })
}

async fn setup() -> (TempDir, Scope, Arc<EchoTool>, Arc<dyn Extension>) {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("custom tool registration");
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, record_before)
        .expect("before hook registration");
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, record_after)
        .expect("after hook registration");
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, record_error)
        .expect("error hook registration");
    let extension = init(&root).await;
    post_init(&extension, &root).await;
    (temp, root, echo, extension)
}

/// Calls the public executor with a scope deliberately missing one or both required states and
/// proves that no batch/call event, hook, or tool side effect happened.
async fn reject_before_side_effects(
    caller: &Scope,
    echo: &EchoTool,
    calls: Vec<ToolCallRequest>,
) -> CoreError {
    assert!(
        caller
            .get_inherited(&keys::WORKSPACE_POLICY)
            .expect("workspace policy state type")
            .is_some(),
        "workspace policy must be present"
    );
    caller.set_local(&HOOKS, Vec::new());

    let mut batch_requested = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_REQUESTED, ScopeFilter::All)
        .expect("batch requested subscription");
    let mut call_started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)
        .expect("call started subscription");
    let mut call_chunk = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("call chunk subscription");
    let mut call_completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call completed subscription");
    let mut batch_completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_COMPLETED, ScopeFilter::All)
        .expect("batch completed subscription");

    let executor = caller
        .require_service::<dyn ToolExecutor>()
        .expect("tool executor service");
    let error = executor
        .execute_batch(caller, "context-batch".to_string(), calls)
        .await
        .expect_err("missing required caller state must reject the batch");

    // `execute_batch` has already awaited every publication it could perform. Polling each
    // receiver once is a direct state check after that boundary, not a yield/sleep loop.
    assert!(
        batch_requested.recv().now_or_never().is_none(),
        "tool.batch.requested must not be emitted"
    );
    assert!(
        call_started.recv().now_or_never().is_none(),
        "tool.call.started must not be emitted"
    );
    assert!(
        call_chunk.recv().now_or_never().is_none(),
        "tool.call.output_chunk must not be emitted"
    );
    assert!(
        call_completed.recv().now_or_never().is_none(),
        "tool.call.completed must not be emitted"
    );
    assert!(
        batch_completed.recv().now_or_never().is_none(),
        "tool.batch.completed must not be emitted"
    );
    assert_eq!(
        caller
            .get_local(&HOOKS)
            .expect("hooks state type")
            .expect("hooks state initialized"),
        Vec::<&'static str>::new(),
        "no tool hook may run"
    );
    assert_eq!(
        echo.executions.load(Ordering::SeqCst),
        0,
        "the tool must not execute"
    );

    error
}

#[tokio::test]
async fn execute_batch_rejects_when_both_required_states_are_missing() {
    let (_temp, root, echo, _extension) = setup().await;
    let caller = root.fork();

    let error = reject_before_side_effects(
        &caller,
        &echo,
        vec![call("1", "echo", json!({ "tag": "must-not-run" }))],
    )
    .await;
    assert!(
        matches!(&error, CoreError::StateKeyMissing(_)),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn execute_batch_rejects_an_empty_batch_when_required_states_are_missing() {
    let (_temp, root, echo, _extension) = setup().await;
    let caller = root.fork();

    let error = reject_before_side_effects(&caller, &echo, Vec::new()).await;
    assert!(
        matches!(&error, CoreError::StateKeyMissing(_)),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn execute_batch_rejects_when_agent_context_is_missing() {
    let (_temp, root, echo, _extension) = setup().await;
    let sentinel = "turn-sentinel";
    root.set_local(
        &keys::TURN_STATE,
        turn_state(sentinel, sentinel, sentinel),
    );
    let caller = root.fork();

    let error = reject_before_side_effects(
        &caller,
        &echo,
        vec![call("1", "echo", json!({ "tag": "must-not-run" }))],
    )
    .await;
    match &error {
        CoreError::StateKeyMissing(key) => {
            assert_eq!(key.as_str(), keys::AGENT_CONTEXT.name());
        }
        other => panic!("unexpected error: {other}"),
    }
    assert!(
        !error.to_string().contains(sentinel),
        "missing-state error leaked caller data: {error}"
    );
}

#[tokio::test]
async fn execute_batch_rejects_when_turn_state_is_missing() {
    let (_temp, root, echo, _extension) = setup().await;
    let sentinel = "agent-sentinel";
    root.set_local(&keys::AGENT_CONTEXT, agent_state(sentinel, sentinel));
    let caller = root.fork();

    let error = reject_before_side_effects(
        &caller,
        &echo,
        vec![call("1", "echo", json!({ "tag": "must-not-run" }))],
    )
    .await;
    match &error {
        CoreError::StateKeyMissing(key) => {
            assert_eq!(key.as_str(), keys::TURN_STATE.name());
        }
        other => panic!("unexpected error: {other}"),
    }
    assert!(
        !error.to_string().contains(sentinel),
        "missing-state error leaked caller data: {error}"
    );
}

#[tokio::test]
async fn explicit_empty_ids_are_preserved_in_emitted_identities() {
    let (_temp, root, echo, _extension) = setup().await;
    root.set_local(&keys::AGENT_CONTEXT, agent_state("", ""));
    root.set_local(&keys::TURN_STATE, turn_state("", "", ""));
    let caller = root.fork();
    assert!(
        caller
            .get_inherited(&keys::WORKSPACE_POLICY)
            .expect("workspace policy state type")
            .is_some(),
        "workspace policy must be present"
    );

    let mut batch_requested = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_REQUESTED, ScopeFilter::All)
        .expect("batch requested subscription");
    let mut call_started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)
        .expect("call started subscription");
    let mut call_completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call completed subscription");
    let mut batch_completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_COMPLETED, ScopeFilter::All)
        .expect("batch completed subscription");

    let results = execute(
        &caller,
        vec![call("1", "echo", json!({ "tag": "ok" }))],
    )
    .await;
    assert_eq!(results.len(), 1);
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "echo:ok");
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);

    let requested = batch_requested
        .recv()
        .now_or_never()
        .expect("batch.requested event")
        .expect("batch.requested envelope");
    assert_eq!(requested.payload.session_id, SessionId::new(""));
    assert_eq!(requested.payload.agent_id, AgentId::new(""));
    assert_eq!(requested.payload.turn_id, TurnId::new(""));

    let started = call_started
        .recv()
        .now_or_never()
        .expect("call.started event")
        .expect("call.started envelope");
    assert_eq!(started.payload.session_id, SessionId::new(""));
    assert_eq!(started.payload.agent_id, AgentId::new(""));
    assert_eq!(started.payload.turn_id, TurnId::new(""));

    let completed = call_completed
        .recv()
        .now_or_never()
        .expect("call.completed event")
        .expect("call.completed envelope");
    assert_eq!(completed.payload.session_id, SessionId::new(""));
    assert_eq!(completed.payload.agent_id, AgentId::new(""));
    assert_eq!(completed.payload.turn_id, TurnId::new(""));

    let batch_done = batch_completed
        .recv()
        .now_or_never()
        .expect("batch.completed event")
        .expect("batch.completed envelope");
    assert_eq!(batch_done.payload.session_id, SessionId::new(""));
    assert_eq!(batch_done.payload.agent_id, AgentId::new(""));
    assert_eq!(batch_done.payload.turn_id, TurnId::new(""));
}
