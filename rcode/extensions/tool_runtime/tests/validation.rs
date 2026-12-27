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
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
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

const DESCRIPTION_HOOK_CALLS: StateKey<Arc<Mutex<Vec<(String, Map<String, Value>)>>>> =
    StateKey::new("test.tool.description.hook_calls");
const DESCRIPTION_REWRITES: StateKey<Arc<Mutex<HashMap<String, DescriptionRewrite>>>> =
    StateKey::new("test.tool.description.rewrites");

#[derive(Clone)]
enum DescriptionRewrite {
    Set(Value),
    Remove,
}

fn record_description_hook_arguments<'a>(
    scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    let call_id = payload.call.id.clone();
    let arguments = payload.call.arguments.clone();
    Box::pin(async move {
        if let Some(recorded) = scope.get_inherited(&DESCRIPTION_HOOK_CALLS)? {
            recorded.lock().unwrap().push((call_id, arguments));
        }
        Ok(HookOutcome::Continue)
    })
}

fn rewrite_description_hook<'a>(
    scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    let call_id = payload.call.id.clone();
    let rewrite = scope
        .get_inherited(&DESCRIPTION_REWRITES)
        .ok()
        .flatten()
        .and_then(|rewrites| rewrites.lock().unwrap().get(&call_id).cloned());
    Box::pin(async move {
        match rewrite {
            Some(DescriptionRewrite::Set(value)) => {
                payload
                    .call
                    .arguments
                    .insert("description".to_string(), value);
            }
            Some(DescriptionRewrite::Remove) => {
                payload.call.arguments.remove("description");
            }
            None => {}
        }
        Ok(HookOutcome::Continue)
    })
}

struct DescriptionProbeTool {
    name: &'static str,
    requires_description: bool,
    executions: Arc<AtomicUsize>,
    arguments: Arc<Mutex<Vec<Map<String, Value>>>>,
}

impl DescriptionProbeTool {
    fn new(name: &'static str, requires_description: bool) -> Self {
        Self {
            name,
            requires_description,
            executions: Arc::new(AtomicUsize::new(0)),
            arguments: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

#[async_trait]
impl Tool for DescriptionProbeTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.to_string(),
            description: "description validation probe".to_string(),
            parameters: vec![ParameterSpec {
                name: "tag".to_string(),
                description: "optional tag".to_string(),
                param_type: ParamType::String,
                required: false,
                default: None,
            }],
            raw_json_schema: None,
        }
    }

    fn requires_description(&self) -> bool {
        self.requires_description
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        self.arguments.lock().unwrap().push(arguments);
        Ok(format!("{}:ok", self.name))
    }
}

fn register_description_hooks(root: &Scope) {
    let recorded = Arc::new(Mutex::new(Vec::new()));
    root.set_local(&DESCRIPTION_HOOK_CALLS, Arc::clone(&recorded));
    let rewrites = Arc::new(Mutex::new(HashMap::new()));
    root.set_local(&DESCRIPTION_REWRITES, Arc::clone(&rewrites));
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, record_description_hook_arguments)
        .expect("description recording hook");
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 1, rewrite_description_hook)
        .expect("description rewrite hook");
}

#[tokio::test]
async fn description_validation_is_shared_and_forwarded_only_to_required_tools() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section(&workspace)));
    let described = Arc::new(DescriptionProbeTool::new("described", true));
    register_tool(&root, described.clone()).expect("described tool registration");
    let plain = Arc::new(DescriptionProbeTool::new("plain", false));
    register_tool(&root, plain.clone()).expect("plain tool registration");
    register_description_hooks(&root);
    let _extension = init(&root).await;

    let caller = caller(&root);
    let invalid = execute_named(
        &caller,
        "batch-invalid-descriptions",
        vec![
            call("missing", "described", json!({})),
            call("blank", "described", json!({"description": "   "})),
            call("newline", "described", json!({"description": "first\nsecond"})),
            call("control", "described", json!({"description": "tab\tinside"})),
            call(
                "separator",
                "described",
                json!({"description": "line\u{2028}sep"}),
            ),
            call(
                "too-long",
                "described",
                json!({"description": "a".repeat(33)}),
            ),
            call(
                "unicode-too-long",
                "described",
                json!({"description": "é".repeat(33)}),
            ),
            call("plain-blank", "plain", json!({"description": " "})),
            call("plain-too-long", "plain", json!({"description": "b".repeat(33)})),
            call("non-string", "described", json!({"description": 7})),
        ],
    )
    .await;

    assert!(invalid[0].is_error);
    assert!(
        invalid[0].output.contains("invalid arguments for tool 'described'"),
        "{}",
        invalid[0].output
    );
    assert!(
        invalid[0].output.contains("missing required tool description"),
        "{}",
        invalid[0].output
    );
    assert!(
        invalid[0].output.contains("nonblank single-line phrase"),
        "{}",
        invalid[0].output
    );
    assert!(
        invalid[0].output.contains("at most 32 characters"),
        "{}",
        invalid[0].output
    );
    for result in &invalid[1..] {
        assert!(result.is_error, "{}", result.output);
        assert!(
            result.output.contains("invalid arguments for tool '"),
            "{}",
            result.output
        );
        assert!(
            result.output.contains("invalid tool description"),
            "{}",
            result.output
        );
        assert!(
            result.output.contains("at most 32 characters"),
            "{}",
            result.output
        );
    }
    assert!(
        !invalid[2].output.contains("first"),
        "validation diagnostics must not echo the supplied value: {}",
        invalid[2].output
    );
    assert!(
        !invalid[5].output.contains("aaaa"),
        "validation diagnostics must not echo an overlong value: {}",
        invalid[5].output
    );
    assert!(
        !invalid[6].output.contains('é'),
        "validation diagnostics must not echo a multibyte overlong value: {}",
        invalid[6].output
    );
    assert_eq!(described.executions.load(Ordering::SeqCst), 0);
    assert_eq!(plain.executions.load(Ordering::SeqCst), 0);
    assert!(
        caller
            .get_inherited(&DESCRIPTION_HOOK_CALLS)
            .expect("hook state type")
            .expect("hook state present")
            .lock()
            .unwrap()
            .is_empty(),
        "invalid descriptions are rejected before hooks run"
    );

    let valid = execute_named(
        &caller,
        "batch-valid-descriptions",
        vec![
            call(
                "exact-32",
                "described",
                json!({"description": "é".repeat(32)}),
            ),
            call(
                "required-phrase",
                "described",
                json!({"description": "List workspace files"}),
            ),
            call("plain", "plain", json!({"description": "Echo tag"})),
            call(
                "plain-bgtask",
                "plain",
                json!({
                    "description": "Plain bg",
                    "tag": "kept",
                    "bgtask": {"mode": "foreground"}
                }),
            ),
            call(
                "required-bgtask",
                "described",
                json!({
                    "description": "Required bg",
                    "bgtask": {"mode": "foreground"}
                }),
            ),
        ],
    )
    .await;
    for result in &valid {
        assert!(!result.is_error, "{}", result.output);
    }

    let described_arguments = described.arguments.lock().unwrap().clone();
    let exact_unicode = "é".repeat(32);
    assert_eq!(described_arguments.len(), 3);
    assert!(described_arguments.iter().all(|arguments| {
        arguments.len() == 1 && arguments.contains_key("description")
    }));
    assert!(described_arguments.iter().any(|arguments| {
        arguments.get("description").and_then(Value::as_str) == Some(exact_unicode.as_str())
    }));
    assert!(described_arguments.iter().any(|arguments| {
        arguments.get("description").and_then(Value::as_str) == Some("List workspace files")
    }));
    assert!(described_arguments.iter().any(|arguments| {
        arguments.get("description").and_then(Value::as_str) == Some("Required bg")
    }));

    let plain_arguments = plain.arguments.lock().unwrap().clone();
    assert_eq!(plain_arguments.len(), 2);
    for arguments in &plain_arguments {
        assert!(
            !arguments.contains_key("description"),
            "non-required tools must not receive the framework description: {arguments:?}"
        );
        assert!(arguments.get("bgtask").is_none());
    }
    assert!(plain_arguments.iter().any(|arguments| arguments.is_empty()));
    assert!(plain_arguments
        .iter()
        .any(|arguments| arguments.get("tag").and_then(Value::as_str) == Some("kept")));

    let recorded = caller
        .get_inherited(&DESCRIPTION_HOOK_CALLS)
        .expect("hook state type")
        .expect("hook state present")
        .lock()
        .unwrap()
        .clone();
    assert_eq!(recorded.len(), 5, "only valid calls reach before hooks");
    let by_id: HashMap<&str, &Map<String, Value>> = recorded
        .iter()
        .map(|(call_id, arguments)| (call_id.as_str(), arguments))
        .collect();
    for (call_id, expected) in [
        ("exact-32", "é".repeat(32)),
        ("required-phrase", "List workspace files".to_string()),
        ("plain", "Echo tag".to_string()),
        ("plain-bgtask", "Plain bg".to_string()),
        ("required-bgtask", "Required bg".to_string()),
    ] {
        let arguments = by_id
            .get(call_id)
            .unwrap_or_else(|| panic!("missing hook input for {call_id}"));
        assert_eq!(
            arguments.get("description").and_then(Value::as_str),
            Some(expected.as_str()),
            "hook input for {call_id}"
        );
        assert!(arguments.get("bgtask").is_none(), "hook input for {call_id}");
    }
}

#[tokio::test]
async fn before_hook_description_rewrites_are_revalidated_and_original_title_is_retained() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section(&workspace)));
    let described = Arc::new(DescriptionProbeTool::new("described", true));
    register_tool(&root, described.clone()).expect("described tool registration");
    let plain = Arc::new(DescriptionProbeTool::new("plain", false));
    register_tool(&root, plain.clone()).expect("plain tool registration");
    register_description_hooks(&root);
    let _extension = init(&root).await;

    let caller = caller(&root);
    let rewrites = caller
        .get_inherited(&DESCRIPTION_REWRITES)
        .expect("rewrite state type")
        .expect("rewrite state present");
    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");

    rewrites.lock().unwrap().insert(
        "rewritten-required".to_string(),
        DescriptionRewrite::Set(json!("Rewritten intent")),
    );
    let results = execute_named(
        &caller,
        "rewrite-required",
        vec![call(
            "rewritten-required",
            "described",
            json!({"description": "Original intent"}),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    let executed_arguments = described.arguments.lock().unwrap().clone();
    assert_eq!(
        executed_arguments,
        vec![Map::from_iter([(
            "description".to_string(),
            Value::String("Rewritten intent".to_string())
        )])]
    );

    rewrites.lock().unwrap().insert(
        "removed-required".to_string(),
        DescriptionRewrite::Remove,
    );
    let results = execute_named(
        &caller,
        "rewrite-remove-required",
        vec![call(
            "removed-required",
            "described",
            json!({"description": "Original intent"}),
        )],
    )
    .await;
    assert!(results[0].is_error);
    assert!(
        results[0]
            .output
            .contains("missing required tool description"),
        "{}",
        results[0].output
    );
    assert_eq!(described.executions.load(Ordering::SeqCst), 1);

    rewrites.lock().unwrap().insert(
        "blank-required".to_string(),
        DescriptionRewrite::Set(json!("   ")),
    );
    let results = execute_named(
        &caller,
        "rewrite-blank-required",
        vec![call(
            "blank-required",
            "described",
            json!({"description": "Original intent"}),
        )],
    )
    .await;
    assert!(results[0].is_error);
    assert!(
        results[0].output.contains("invalid tool description"),
        "{}",
        results[0].output
    );
    assert_eq!(described.executions.load(Ordering::SeqCst), 1);

    rewrites.lock().unwrap().insert(
        "plain-invalid".to_string(),
        DescriptionRewrite::Set(json!("c".repeat(33))),
    );
    let results = execute_named(
        &caller,
        "rewrite-plain-invalid",
        vec![call(
            "plain-invalid",
            "plain",
            json!({"description": "Plain original"}),
        )],
    )
    .await;
    assert!(results[0].is_error);
    assert!(
        results[0].output.contains("invalid tool description"),
        "{}",
        results[0].output
    );
    assert_eq!(plain.executions.load(Ordering::SeqCst), 0);

    rewrites.lock().unwrap().insert(
        "plain-rewritten".to_string(),
        DescriptionRewrite::Set(json!("Plain rewritten")),
    );
    let results = execute_named(
        &caller,
        "rewrite-plain-valid",
        vec![call(
            "plain-rewritten",
            "plain",
            json!({"description": "Plain original"}),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    let executed_arguments = plain.arguments.lock().unwrap().clone();
    assert_eq!(
        executed_arguments,
        vec![Map::new()],
        "non-required execution excludes the rewritten description"
    );

    rewrites.lock().unwrap().insert(
        "plain-injected-invalid".to_string(),
        DescriptionRewrite::Set(json!("bad\nline")),
    );
    let results = execute_named(
        &caller,
        "rewrite-plain-injected",
        vec![call("plain-injected-invalid", "plain", json!({}))],
    )
    .await;
    assert!(results[0].is_error);
    assert!(
        results[0].output.contains("invalid tool description"),
        "{}",
        results[0].output
    );
    assert_eq!(plain.executions.load(Ordering::SeqCst), 1);

    let recorded = caller
        .get_inherited(&DESCRIPTION_HOOK_CALLS)
        .expect("hook state type")
        .expect("hook state present")
        .lock()
        .unwrap()
        .clone();
    let hook_input = |call_id: &str| {
        recorded
            .iter()
            .find(|(candidate, _)| candidate == call_id)
            .map(|(_, arguments)| arguments.clone())
            .unwrap_or_else(|| panic!("missing hook input for {call_id}"))
    };
    assert_eq!(
        hook_input("rewritten-required")
            .get("description")
            .and_then(Value::as_str),
        Some("Original intent")
    );
    assert_eq!(
        hook_input("plain-rewritten")
            .get("description")
            .and_then(Value::as_str),
        Some("Plain original")
    );
    assert!(hook_input("plain-injected-invalid")
        .get("description")
        .is_none());

    let events = started
        .drain_observer_snapshot()
        .expect("presentation observer");
    let title_for = |call_id: &str| {
        events
            .iter()
            .find(|event| event.payload.call_id == call_id)
            .map(|event| event.payload.title.as_str())
    };
    assert_eq!(title_for("rewritten-required"), Some("Original intent"));
    assert_eq!(title_for("plain-rewritten"), Some("Plain original"));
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
