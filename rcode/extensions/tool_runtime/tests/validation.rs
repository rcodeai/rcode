//! `TOOL-ACC-02`: structured JSON validation errors, `tool.on_error`, ordered sibling completion,
//! and observational event payloads.
//!
//! CTR-INV-07: private scopes, recording hooks backed by local state, and no global state.

mod common;

use async_trait::async_trait;
use common::{call, caller, execute, init, register_tool, section, EchoTool};
use rcode_core::{BoxFuture, CoreResult, HookOutcome, Scope, ScopeFilter, StateKey};
use rcode_protocol::{
    hooks, topics, AgentId, ParamType, ParameterSpec, SessionId, Tool, ToolDefinition,
    ToolErrorHookPayload, TurnId,
};
use serde_json::{json, Map, Value};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tempfile::TempDir;

const ERRORS: StateKey<Vec<String>> = StateKey::new("test.tool.errors");

fn record_error<'a>(
    scope: &'a Scope,
    payload: &'a mut ToolErrorHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let _ = scope.update_local(&ERRORS, |errors| {
            errors.push(format!("{}:{}", payload.tool_name, payload.call_id));
        });
        Ok(HookOutcome::Continue)
    })
}

struct SchemaTool {
    name: &'static str,
    additional_properties: bool,
}

#[async_trait]
impl Tool for SchemaTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.to_string(),
            description: "schema probe".to_string(),
            parameters: vec![ParameterSpec {
                name: "value".to_string(),
                description: "primary value".to_string(),
                param_type: ParamType::String,
                required: true,
                default: None,
            }],
            raw_json_schema: self.additional_properties.then(|| {
                json!({ "type": "object", "additionalProperties": true })
            }),
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        Ok(format!(
            "value:{}",
            arguments.get("value").and_then(Value::as_str).unwrap_or("")
        ))
    }
}

#[tokio::test]
async fn invalid_calls_fail_individually_and_complete_ordered_siblings() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section(&workspace)));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("custom tool registration");
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, record_error)
        .expect("on_error hook registration");
    let _extension = init(&root).await;

    let caller = caller(&root);
    caller.set_local(&ERRORS, Vec::new());
    let mut batch_completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_COMPLETED, ScopeFilter::All)
        .expect("batch event subscription");
    let mut call_started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)
        .expect("started event subscription");

    let results = execute(
        &caller,
        vec![
            call("1", "read_file", json!({})),
            call("2", "read_file", json!({ "path": 7 })),
            call("3", "read_file", json!({ "path": "file.txt", "extra": true })),
            call("4", "missing_tool", json!({})),
            call("5", "echo", json!({ "tag": "kept" })),
        ],
    )
    .await;

    assert_eq!(results.len(), 5);
    for index in 0..4 {
        assert!(
            results[index].is_error,
            "call {index} should be an error: {:?}",
            results[index]
        );
    }
    assert!(!results[4].is_error);
    assert_eq!(results[4].output, "echo:kept");
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);

    let errors = caller
        .get_local(&ERRORS)
        .expect("error state type")
        .expect("error state recorded");
    assert_eq!(errors.len(), 4);
    assert_eq!(
        errors.iter().filter(|entry| entry.starts_with("read_file:")).count(),
        3
    );
    assert_eq!(
        errors.iter().filter(|entry| entry.starts_with("missing_tool:")).count(),
        1
    );

    let started = call_started.recv().await.expect("started event");
    assert_eq!(started.payload.call.name, "echo");

    let completed = batch_completed.recv().await.expect("batch completed event");
    assert_eq!(completed.payload.batch_id, "batch-1");
    assert_eq!(completed.payload.results, results);
    assert_eq!(completed.payload.session_id, SessionId::new("session-1"));
    assert_eq!(completed.payload.agent_id, AgentId::new("agent-1"));
    assert_eq!(completed.payload.turn_id, TurnId::new("turn-1"));
}

#[tokio::test]
async fn defaults_and_additional_properties_are_applied() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section(&workspace)));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("custom tool registration");
    register_tool(
        &root,
        Arc::new(SchemaTool { name: "open_schema", additional_properties: true }),
    )
    .expect("open schema tool");
    register_tool(
        &root,
        Arc::new(SchemaTool { name: "closed_schema", additional_properties: false }),
    )
    .expect("closed schema tool");
    let _extension = init(&root).await;

    let caller = caller(&root);
    let results = execute(
        &caller,
        vec![
            call("1", "echo", json!({})),
            call("2", "echo", json!({ "tag": "x", "blob": "not-an-array" })),
            call("3", "echo", json!({ "tag": "y", "blob": [1, 2] })),
            call("4", "open_schema", json!({ "value": "a", "extra": 1 })),
            call("5", "closed_schema", json!({ "value": "b", "extra": 1 })),
        ],
    )
    .await;

    assert!(!results[0].is_error);
    assert_eq!(results[0].output, "echo:default");
    assert!(results[1].is_error);
    assert!(!results[2].is_error);
    assert_eq!(results[2].output, "echo:y");
    assert!(!results[3].is_error);
    assert_eq!(results[3].output, "value:a");
    assert!(results[4].is_error);
    assert!(results[4].output.contains("unknown parameter"));
}
