//! `TOOL-ACC-02`: structured JSON validation errors, `tool.on_error`, ordered sibling completion,
//! and observational event payloads.
//!
//! CTR-INV-07: private scopes, recording hooks backed by local state, and no global state.

mod common;

use async_trait::async_trait;
use common::{call, caller, execute_named, init, register_tool, section, EchoTool};
use rcode_core::{BoxFuture, CoreResult, HookOutcome, Scope, ScopeFilter, StateKey};
use rcode_protocol::{
    hooks, topics, AgentId, ParamType, ParameterSpec, SessionId, Tool, ToolDefinition,
    ToolErrorHookPayload, ToolExecuteHookPayload, TurnId,
};
use serde_json::{json, Map, Value};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use tempfile::TempDir;

const ERRORS: StateKey<Vec<String>> = StateKey::new("test.tool.errors");
const BEFORE_EXECUTE: StateKey<Vec<String>> = StateKey::new("test.tool.before_execute");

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
fn record_before<'a>(
    scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let _ = scope.update_local(&BEFORE_EXECUTE, |calls| {
            calls.push(payload.call.name.clone());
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
                json!({
                    "type": "object",
                    "properties": { "value": { "type": "string" } },
                    "required": ["value"],
                    "additionalProperties": true
                })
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

struct NestedSchemaTool {
    executions: Arc<AtomicUsize>,
}

#[async_trait]
impl Tool for NestedSchemaTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "nested_schema".to_string(),
            description: "nested-schema probe".to_string(),
            parameters: vec![ParameterSpec {
                name: "config".to_string(),
                description: "nested config".to_string(),
                param_type: ParamType::Object,
                required: true,
                default: None,
            }],
            raw_json_schema: Some(json!({
                "type": "object",
                "properties": {
                    "config": {
                        "type": "object",
                        "properties": {
                            "enabled": { "type": "boolean" }
                        },
                        "required": ["enabled"],
                        "additionalProperties": false
                    }
                },
                "required": ["config"],
                "additionalProperties": false
            })),
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        Ok("nested".to_string())
    }
}

struct DefaultIntegerTool {
    name: &'static str,
    required: bool,
    invalid_default: Arc<AtomicBool>,
    definition_calls: Arc<AtomicUsize>,
    executions: Arc<AtomicUsize>,
}

impl DefaultIntegerTool {
    fn new(name: &'static str, required: bool) -> Self {
        Self {
            name,
            required,
            invalid_default: Arc::new(AtomicBool::new(false)),
            definition_calls: Arc::new(AtomicUsize::new(0)),
            executions: Arc::new(AtomicUsize::new(0)),
        }
    }
}

#[async_trait]
impl Tool for DefaultIntegerTool {
    fn definition(&self) -> ToolDefinition {
        self.definition_calls.fetch_add(1, Ordering::SeqCst);
        let default = if self.invalid_default.load(Ordering::SeqCst) {
            Value::String("not-an-integer".to_string())
        } else {
            json!(7)
        };
        ToolDefinition {
            name: self.name.to_string(),
            description: "integer-default probe".to_string(),
            parameters: vec![ParameterSpec {
                name: "value".to_string(),
                description: "integer value".to_string(),
                param_type: ParamType::Integer,
                required: self.required,
                default: Some(default),
            }],
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        let value = arguments.get("value").and_then(Value::as_i64).unwrap_or_default();
        Ok(format!("integer:{value}"))
    }
}
fn mutate_invalid_argument<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.call.id == "mutation" {
            payload.call.arguments.insert(
                "value".to_string(),
                Value::String("not-an-integer".to_string()),
            );
        }
        Ok(HookOutcome::Continue)
    })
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

    let results = execute_named(
        &caller,
        "batch-1",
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
async fn executor_normalizes_once_and_isolates_invalid_definitions_and_arguments() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section(&workspace)));
    let nested_executions = Arc::new(AtomicUsize::new(0));
    register_tool(
        &root,
        Arc::new(NestedSchemaTool {
            executions: Arc::clone(&nested_executions),
        }),
    )
    .expect("nested-schema tool registration");
    let typed_default = Arc::new(DefaultIntegerTool::new("typed_default", false));
    register_tool(&root, typed_default.clone()).expect("typed-default tool registration");
    let required_default = Arc::new(DefaultIntegerTool::new("required_default", true));
    register_tool(&root, required_default.clone()).expect("required-default tool registration");
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("echo tool registration");
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, record_error)
        .expect("on_error hook registration");
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, record_before)
        .expect("before_execute hook registration");
    let _extension = init(&root).await;

    let caller = caller(&root);
    caller.set_local(&ERRORS, Vec::new());
    caller.set_local(&BEFORE_EXECUTE, Vec::new());
    let definitions_before_execution = typed_default.definition_calls.load(Ordering::SeqCst);
    let mut batch_completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_COMPLETED, ScopeFilter::All)
        .expect("batch event subscription");
    let mut call_completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call-completed event subscription");
    let mut call_started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)
        .expect("call-started event subscription");

    let first_results = execute_named(
        &caller,
        "batch-valid",
        vec![
            call(
                "nested-1",
                "nested_schema",
                json!({ "config": { "enabled": "not-a-boolean" } }),
            ),
            call("required-1", "required_default", json!({})),
            call("typed-1", "typed_default", json!({})),
            call("echo-1", "echo", json!({ "tag": "first" })),
        ],
    )
    .await;

    assert_eq!(first_results.len(), 4);
    assert!(first_results[0].is_error);
    assert!(first_results[1].is_error);
    assert_eq!(first_results[2].output, "integer:7");
    assert_eq!(first_results[3].output, "echo:first");
    assert_eq!(nested_executions.load(Ordering::SeqCst), 0);
    assert_eq!(required_default.executions.load(Ordering::SeqCst), 0);
    assert_eq!(typed_default.executions.load(Ordering::SeqCst), 1);
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);
    assert_eq!(
        typed_default.definition_calls.load(Ordering::SeqCst),
        definitions_before_execution + 1
    );

    let mut errors = caller
        .get_local(&ERRORS)
        .expect("error state type")
        .expect("error state recorded");
    errors.sort();
    assert_eq!(
        errors,
        vec!["nested_schema:nested-1", "required_default:required-1"]
    );
    let mut before_calls = caller
        .get_local(&BEFORE_EXECUTE)
        .expect("before-execute state type")
        .expect("before-execute state recorded");
    before_calls.sort();
    assert_eq!(before_calls, vec!["echo", "typed_default"]);

    let first_completed = batch_completed.recv().await.expect("first batch completed");
    assert_eq!(first_completed.payload.batch_id, "batch-valid");
    assert_eq!(first_completed.payload.results, first_results);
    let mut first_started = Vec::new();
    for _ in 0..2 {
        first_started.push(
            call_started
                .recv()
                .await
                .expect("valid call started")
                .payload
                .call
                .name.clone(),
        );
    }
    first_started.sort();
    assert_eq!(first_started, vec!["echo", "typed_default"]);

    typed_default.invalid_default.store(true, Ordering::SeqCst);
    let second_results = execute_named(
        &caller,
        "batch-dynamic",
        vec![
            call("typed-2", "typed_default", json!({})),
            call("echo-2", "echo", json!({ "tag": "second" })),
        ],
    )
    .await;

    assert_eq!(second_results.len(), 2);
    assert!(second_results[0].is_error);
    assert_eq!(second_results[1].output, "echo:second");
    assert_eq!(typed_default.executions.load(Ordering::SeqCst), 1);
    assert_eq!(echo.executions.load(Ordering::SeqCst), 2);
    assert_eq!(
        typed_default.definition_calls.load(Ordering::SeqCst),
        definitions_before_execution + 2
    );

    let mut errors = caller
        .get_local(&ERRORS)
        .expect("error state type")
        .expect("error state recorded");
    errors.sort();
    assert_eq!(
        errors,
        vec![
            "nested_schema:nested-1",
            "required_default:required-1",
            "typed_default:typed-2",
        ]
    );
    let mut before_calls = caller
        .get_local(&BEFORE_EXECUTE)
        .expect("before-execute state type")
        .expect("before-execute state recorded");
    before_calls.sort();
    assert_eq!(before_calls, vec!["echo", "echo", "typed_default"]);

    let second_completed = batch_completed.recv().await.expect("second batch completed");
    assert_eq!(second_completed.payload.batch_id, "batch-dynamic");
    assert_eq!(second_completed.payload.results, second_results);
    assert_eq!(
        call_started
            .recv()
            .await
            .expect("sibling call started")
            .payload
            .call
            .name,
        "echo"
    );

    let mut completed_results = Vec::new();
    for _ in 0..6 {
        completed_results.push(
            call_completed
                .recv()
                .await
                .expect("call completed event")
                .payload
                .result
                .clone(),
        );
    }
    completed_results.sort_by(|left, right| left.call_id.cmp(&right.call_id));
    let mut expected_completed_results = first_results
        .iter()
        .chain(&second_results)
        .cloned()
        .collect::<Vec<_>>();
    expected_completed_results.sort_by(|left, right| left.call_id.cmp(&right.call_id));
    assert_eq!(completed_results, expected_completed_results);
}

#[tokio::test]
async fn before_execute_argument_mutation_is_revalidated_before_sibling_execution() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section(&workspace)));
    let typed_default = Arc::new(DefaultIntegerTool::new("typed_default", false));
    register_tool(&root, typed_default.clone()).expect("typed-default tool registration");
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("echo tool registration");
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, record_error)
        .expect("on_error hook registration");
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, mutate_invalid_argument)
        .expect("before_execute hook registration");
    let _extension = init(&root).await;

    let caller = caller(&root);
    caller.set_local(&ERRORS, Vec::new());
    let mut call_started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)
        .expect("started event subscription");
    let mut call_completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call-completed event subscription");
    let mut batch_completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_COMPLETED, ScopeFilter::All)
        .expect("batch event subscription");

    let results = execute_named(
        &caller,
        "batch-hook-mutation",
        vec![
            call("mutation", "typed_default", json!({})),
            call("sibling", "echo", json!({ "tag": "sibling" })),
        ],
    )
    .await;

    assert_eq!(results.len(), 2);
    assert!(results[0].is_error);
    assert_eq!(results[0].call_id, "mutation");
    assert_eq!(results[1].output, "echo:sibling");
    assert_eq!(typed_default.executions.load(Ordering::SeqCst), 0);
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);
    assert_eq!(
        caller
            .get_local(&ERRORS)
            .expect("error state type")
            .expect("error state recorded"),
        vec!["typed_default:mutation"]
    );

    let started = call_started
        .drain_observer_snapshot()
        .expect("observer receiver");
    assert_eq!(started.len(), 1);
    assert_eq!(started[0].payload.call.id, "sibling");
    let completed = batch_completed.recv().await.expect("batch completed event");
    assert_eq!(completed.payload.batch_id, "batch-hook-mutation");
    assert_eq!(completed.payload.results, results);

    let mut call_results = call_completed
        .drain_observer_snapshot()
        .expect("observer receiver")
        .into_iter()
        .map(|event| event.payload.result.clone())
        .collect::<Vec<_>>();
    call_results.sort_by(|left, right| left.call_id.cmp(&right.call_id));
    let mut expected_results = results;
    expected_results.sort_by(|left, right| left.call_id.cmp(&right.call_id));
    assert_eq!(call_results, expected_results);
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
    let results = execute_named(
        &caller,
        "batch-1",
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
    assert!(!results[4].output.contains("extra"));
}
