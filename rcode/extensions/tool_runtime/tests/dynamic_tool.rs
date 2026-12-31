//! `TOOL-API-01` / `TOOL-API-03` / `TOOL-ACC-16` / `SPM-API-02`: effective overlay resolution,
//! epoch membership, strict `dynamic_tool` bridge dispatch, single definition sampling, and the
//! workspace context prompt provider.

mod common;

use async_trait::async_trait;
use common::{
    call, caller, caller_with_allowed, config_document, execute, init, register_tool, section,
    section_with, workspace_policy, EchoTool,
};
use rcode_core::{ConfigSnapshot, CoreResult, EventReceiver, HookOutcome, Scope, ScopeFilter};
use rcode_protocol::{
    hooks, keys, topics, ParamType, ParameterSpec, Tool, ToolCacheEpoch, ToolCallRequest,
    ToolCallResult, ToolDefinition, ToolOverlay, ToolPresentationHints, ToolPresentationMode,
    ToolRegistry, ToolResultDisplay, WorkspacePolicy, DYNAMIC_TOOL_BRIDGE_NAME,
    TOOL_DESCRIPTION_ARGUMENT,
};
use rcode_system_prompt_contract::{
    PromptBudget, PromptContext, PromptOmissionReason, PromptPlacement, PromptSectionKind,
    SystemPromptRegistry,
};
use serde_json::{json, Map, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

fn drain<T: Clone + Send + Sync + 'static>(receiver: &mut EventReceiver<T>) -> Vec<T> {
    receiver
        .drain_observer_snapshot()
        .expect("observer subscription")
        .into_iter()
        .map(|envelope| (*envelope.payload).clone())
        .collect()
}

#[derive(Clone)]
struct ProbeTool {
    name: &'static str,
    output_prefix: &'static str,
    description_required: bool,
    executions: Arc<AtomicUsize>,
    definition_samples: Arc<AtomicUsize>,
    last_arguments: Arc<Mutex<Option<Map<String, Value>>>>,
    last_epoch: Arc<Mutex<Option<u64>>>,
    last_policy: Arc<Mutex<Option<WorkspacePolicy>>>,
    presentation_calls: Arc<Mutex<Vec<String>>>,
    render_calls: Arc<Mutex<Vec<String>>>,
}

impl ProbeTool {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            output_prefix: "probe",
            description_required: false,
            executions: Arc::new(AtomicUsize::new(0)),
            definition_samples: Arc::new(AtomicUsize::new(0)),
            last_arguments: Arc::new(Mutex::new(None)),
            last_epoch: Arc::new(Mutex::new(None)),
            last_policy: Arc::new(Mutex::new(None)),
            presentation_calls: Arc::new(Mutex::new(Vec::new())),
            render_calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn requiring_description(mut self, required: bool) -> Self {
        self.description_required = required;
        self
    }

    fn reset_samples(&self) {
        self.definition_samples.store(0, Ordering::SeqCst);
    }

    fn sample_count(&self) -> usize {
        self.definition_samples.load(Ordering::SeqCst)
    }

    fn execution_count(&self) -> usize {
        self.executions.load(Ordering::SeqCst)
    }

    fn arguments(&self) -> Map<String, Value> {
        self.last_arguments
            .lock()
            .expect("last arguments lock")
            .clone()
            .expect("target executed")
    }

    fn presentation_calls(&self) -> Vec<String> {
        self.presentation_calls
            .lock()
            .expect("presentation calls lock")
            .clone()
    }

    fn render_calls(&self) -> Vec<String> {
        self.render_calls.lock().expect("render calls lock").clone()
    }

    fn definition_data(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.to_string(),
            description: "test overlay probe".to_string(),
            parameters: vec![ParameterSpec {
                name: "tag".to_string(),
                description: "tag value".to_string(),
                param_type: ParamType::String,
                required: false,
                default: Some(Value::String("normalized".to_string())),
            }],
            raw_json_schema: None,
        }
    }
}

#[async_trait]
impl Tool for ProbeTool {
    fn definition(&self) -> ToolDefinition {
        self.definition_samples.fetch_add(1, Ordering::SeqCst);
        self.definition_data()
    }

    fn definition_scoped(&self, _scope: &Scope) -> ToolDefinition {
        self.definition_samples.fetch_add(1, Ordering::SeqCst);
        self.definition_data()
    }

    fn requires_description(&self) -> bool {
        self.description_required
    }

    fn presentation(&self, call: &ToolCallRequest) -> ToolPresentationHints {
        self.presentation_calls
            .lock()
            .expect("presentation calls lock")
            .push(call.name.clone());
        ToolPresentationHints {
            mode: ToolPresentationMode::Inline,
            title: Some(format!("Title {}", self.name)),
            summary: Some("target summary".to_string()),
            ..Default::default()
        }
    }

    fn render_result(
        &self,
        call: &ToolCallRequest,
        result: &ToolCallResult,
        _extra: Option<&Map<String, Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        self.render_calls
            .lock()
            .expect("render calls lock")
            .push(format!("{}:{}", call.name, result.name));
        None
    }

    async fn execute(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        *self.last_arguments.lock().expect("last arguments lock") = Some(arguments.clone());
        *self.last_epoch.lock().expect("last epoch lock") = scope
            .get_inherited(&keys::TOOL_CACHE_EPOCH)
            .expect("epoch state")
            .map(|epoch| epoch.epoch_id());
        *self.last_policy.lock().expect("last policy lock") = Some(workspace_policy.clone());
        let tag = arguments
            .get("tag")
            .and_then(Value::as_str)
            .unwrap_or("missing");
        Ok(format!("{}:{tag}", self.output_prefix))
    }
}

fn tool_arc(tool: ProbeTool) -> Arc<dyn Tool> {
    Arc::new(tool)
}

#[derive(Clone)]
struct ShrinkAuthTool {
    allowed_tools: Arc<Mutex<Vec<String>>>,
}

impl ShrinkAuthTool {
    fn new(allowed_tools: Vec<String>) -> Self {
        Self {
            allowed_tools: Arc::new(Mutex::new(allowed_tools)),
        }
    }

    fn set_allowed(&self, allowed_tools: Vec<String>) {
        *self.allowed_tools.lock().expect("allowed lock") = allowed_tools;
    }
}

#[async_trait]
impl Tool for ShrinkAuthTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "auth_shrink".to_string(),
            description: "narrows the caller allowlist during execution".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        let allowed = self.allowed_tools.lock().expect("allowed lock").clone();
        scope
            .update_local(&keys::AGENT_CONTEXT, |agent| {
                agent.allowed_tools = Some(allowed);
            })
            .expect("agent context update")
            .expect("local agent context present");
        Ok("shrunk".to_string())
    }
}

fn prompt_context<'a>(
    scope: &'a Scope,
    snapshot: &'a ConfigSnapshot,
    policy: Option<&'a WorkspacePolicy>,
) -> PromptContext<'a> {
    PromptContext {
        scope,
        session_id: None,
        session_meta: None,
        agent: None,
        turn: None,
        primary_model: None,
        active_model: None,
        workspace_policy: policy,
        pinned_config: snapshot,
        iteration: 1,
    }
}

fn install_overlay(scope: &Scope, tool: Arc<dyn Tool>, origin: &str) {
    scope.set_local(&keys::TOOL_OVERLAY, ToolOverlay::new());
    scope
        .update_local(&keys::TOOL_OVERLAY, |overlay| {
            overlay.insert(origin, tool).expect("overlay insert");
        })
        .expect("overlay update")
        .expect("local overlay present");
}

fn overlay_hide(scope: &Scope, name: &str) {
    if scope
        .get_local(&keys::TOOL_OVERLAY)
        .expect("local overlay state")
        .is_none()
    {
        scope.set_local(&keys::TOOL_OVERLAY, ToolOverlay::new());
    }
    scope
        .update_local(&keys::TOOL_OVERLAY, |overlay| overlay.hide(name))
        .expect("overlay hide")
        .expect("local overlay present");
}

fn bridge_only_epoch(registry: &ToolRegistry, epoch_id: u64) -> ToolCacheEpoch {
    let bridge = registry.get(DYNAMIC_TOOL_BRIDGE_NAME).expect("bridge visible");
    ToolCacheEpoch::new(epoch_id, registry.generation(), vec![bridge.definition()])
        .expect("valid epoch")
}

fn epoch_with_definitions(
    registry: &ToolRegistry,
    epoch_id: u64,
    definitions: Vec<ToolDefinition>,
) -> ToolCacheEpoch {
    ToolCacheEpoch::new(epoch_id, registry.generation(), definitions).expect("valid epoch")
}

fn epoch_caller(
    root: &Scope,
    allowed: Option<Vec<String>>,
    overlay: Option<Arc<dyn Tool>>,
    epoch: &ToolCacheEpoch,
) -> Scope {
    let caller = caller_with_allowed(root, allowed);
    if let Some(tool) = overlay {
        install_overlay(&caller, tool, "test-overlay");
    }
    caller.set_local(&keys::TOOL_CACHE_EPOCH, epoch.clone());
    caller
}

#[tokio::test]
async fn dynamic_tool_dispatches_live_overlay_addition_through_effective_pipeline() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));

    let before_log = Arc::new(Mutex::new(Vec::<String>::new()));
    let after_log = Arc::new(Mutex::new(Vec::<String>::new()));
    let before_capture = Arc::clone(&before_log);
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, move |_scope, payload| {
            let log = Arc::clone(&before_capture);
            Box::pin(async move {
                let tag = payload
                    .call
                    .arguments
                    .get("tag")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                log.lock()
                    .expect("before log")
                    .push(format!("{}:{tag}", payload.call.name));
                Ok(HookOutcome::Continue)
            })
        })
        .expect("before hook");
    let after_capture = Arc::clone(&after_log);
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, move |_scope, payload| {
            let log = Arc::clone(&after_capture);
            Box::pin(async move {
                log.lock()
                    .expect("after log")
                    .push(format!("{}:{}", payload.result.name, payload.result.output));
                payload.result.output.push_str(":after");
                Ok(HookOutcome::Continue)
            })
        })
        .expect("after hook");
    let _extension = init(&root).await;
    let registry = common::registry(&root);

    let probe = ProbeTool::new("overlay_target").requiring_description(true);
    let caller = caller_with_allowed(
        &root,
        Some(vec![
            DYNAMIC_TOOL_BRIDGE_NAME.to_string(),
            "overlay_target".to_string(),
        ]),
    );
    let tool: Arc<dyn Tool> = Arc::new(probe.clone());
    install_overlay(&caller, tool, "test-overlay");
    probe.reset_samples();
    caller.set_local(
        &keys::TOOL_CACHE_EPOCH,
        bridge_only_epoch(&registry, 7),
    );

    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");
    let results = execute(
        &caller,
        vec![call(
            "bridge-1",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({
                "name": "overlay_target",
                "arguments": { "tag": "explicit" },
                "description": "outer description"
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].call_id, "bridge-1");
    assert_eq!(results[0].name, DYNAMIC_TOOL_BRIDGE_NAME);
    assert_eq!(results[0].output, "probe:explicit:after");
    assert_eq!(probe.execution_count(), 1);
    assert_eq!(probe.sample_count(), 1, "target definition sampled once");
    assert_eq!(
        probe.arguments().get("tag").and_then(Value::as_str),
        Some("explicit")
    );
    assert_eq!(
        probe
            .arguments()
            .get(TOOL_DESCRIPTION_ARGUMENT)
            .and_then(Value::as_str),
        Some("outer description")
    );
    assert_eq!(*probe.last_epoch.lock().expect("epoch lock"), Some(7));
    let observed_policy = probe
        .last_policy
        .lock()
        .expect("policy lock")
        .clone()
        .expect("policy captured");
    assert_eq!(observed_policy.workspace_root, workspace);
    assert_eq!(observed_policy.default_timeout_ms, 5_000);
    assert_eq!(observed_policy.max_output_chars, 4_096);
    assert_eq!(
        *before_log.lock().expect("before log"),
        vec!["overlay_target:explicit".to_string()]
    );
    assert_eq!(
        *after_log.lock().expect("after log"),
        vec!["overlay_target:probe:explicit".to_string()]
    );
    let presentation_calls = probe.presentation_calls();
    assert!(!presentation_calls.is_empty());
    assert!(
        presentation_calls
            .iter()
            .all(|name| name == "overlay_target"),
        "presentation callbacks must see the resolved target name: {presentation_calls:?}"
    );
    assert_eq!(
        probe.render_calls(),
        vec!["overlay_target:overlay_target".to_string()]
    );

    let started = drain(&mut started);
    assert_eq!(started.len(), 1);
    assert_eq!(started[0].call_id, "bridge-1");
    assert_eq!(started[0].name, DYNAMIC_TOOL_BRIDGE_NAME);
    assert_eq!(started[0].title, "Title overlay_target");
    assert_eq!(started[0].summary, "target summary");
    assert_eq!(started[0].mode, ToolPresentationMode::Inline);

    // Calling the same live overlay addition again through the same epoch uses the target's
    // normalization defaults and still samples its current definition once.
    let second = execute(
        &caller,
        vec![call(
            "bridge-2",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({
                "name": "overlay_target",
                "arguments": {},
                "description": "second description"
            }),
        )],
    )
    .await;
    assert!(!second[0].is_error, "{}", second[0].output);
    assert_eq!(second[0].output, "probe:normalized:after");
    assert_eq!(probe.execution_count(), 2);
    assert_eq!(probe.sample_count(), 2);

    // A target already pinned in the epoch, and the bridge itself outside the epoch, are both
    // rejected before execution with value-free failures.
    let target_definition = probe.definition();
    probe.reset_samples();
    let pinned_epoch = epoch_with_definitions(
        &registry,
        8,
        vec![
            registry
                .get(DYNAMIC_TOOL_BRIDGE_NAME)
                .expect("bridge")
                .definition(),
            target_definition,
        ],
    );
    caller.set_local(&keys::TOOL_CACHE_EPOCH, pinned_epoch);
    let rejected = execute(
        &caller,
        vec![call(
            "bridge-3",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({
                "name": "overlay_target",
                "arguments": { "tag": "secret-value" }
            }),
        )],
    )
    .await;
    assert!(rejected[0].is_error);
    assert!(!rejected[0].output.contains("secret-value"));
    assert_eq!(probe.execution_count(), 2);
    assert_eq!(probe.sample_count(), 0, "pinned target rejected before resolve");

    let target_only_epoch =
        epoch_with_definitions(&registry, 9, vec![probe.definition_data()]);
    probe.reset_samples();
    caller.set_local(&keys::TOOL_CACHE_EPOCH, target_only_epoch);
    let missing_bridge = execute(
        &caller,
        vec![call(
            "bridge-4",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({ "name": "overlay_target", "arguments": {} }),
        )],
    )
    .await;
    assert!(missing_bridge[0].is_error);
    assert_eq!(probe.execution_count(), 2);
    assert_eq!(probe.sample_count(), 0);
}

#[tokio::test]
async fn dynamic_tool_hooks_and_rendering_use_target_identity_but_settle_outer() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));

    let before_names = Arc::new(Mutex::new(Vec::<String>::new()));
    let before_capture = Arc::clone(&before_names);
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, move |_scope, payload| {
            let names = Arc::clone(&before_capture);
            Box::pin(async move {
                names
                    .lock()
                    .expect("before names lock")
                    .push(payload.call.name.clone());
                Ok(HookOutcome::Continue)
            })
        })
        .expect("before hook");
    let after_names = Arc::new(Mutex::new(Vec::<String>::new()));
    let after_capture = Arc::clone(&after_names);
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, move |_scope, payload| {
            let names = Arc::clone(&after_capture);
            Box::pin(async move {
                names
                    .lock()
                    .expect("after names lock")
                    .push(payload.result.name.clone());
                Ok(HookOutcome::Continue)
            })
        })
        .expect("after hook");
    let _extension = init(&root).await;

    let probe = ProbeTool::new("overlay_target");
    let caller = caller_with_allowed(
        &root,
        Some(vec![
            DYNAMIC_TOOL_BRIDGE_NAME.to_string(),
            "overlay_target".to_string(),
        ]),
    );
    install_overlay(&caller, tool_arc(probe.clone()), "test-overlay");
    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");

    let results = execute(
        &caller,
        vec![call(
            "hook-target",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({ "name": "overlay_target", "arguments": {} }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].call_id, "hook-target");
    assert_eq!(results[0].name, DYNAMIC_TOOL_BRIDGE_NAME);
    assert_eq!(
        *before_names.lock().expect("before names lock"),
        vec!["overlay_target".to_string()]
    );
    assert_eq!(
        *after_names.lock().expect("after names lock"),
        vec!["overlay_target".to_string()]
    );
    let presentation_calls = probe.presentation_calls();
    assert!(
        !presentation_calls.is_empty()
            && presentation_calls
                .iter()
                .all(|name| name == "overlay_target"),
        "presentation callbacks must see the target identity: {presentation_calls:?}"
    );
    assert_eq!(
        probe.render_calls(),
        vec!["overlay_target:overlay_target".to_string()]
    );
    let started = drain(&mut started);
    assert_eq!(started.len(), 1);
    assert_eq!(started[0].call_id, "hook-target");
    assert_eq!(started[0].name, DYNAMIC_TOOL_BRIDGE_NAME);
}

#[tokio::test]
async fn batch_and_bridge_target_authorization_are_resampled_per_resolution() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({ "max_parallel_calls": 1 }),
    )));

    let base_probe = ProbeTool::new("auth_probe");
    register_tool(&root, Arc::new(base_probe.clone())).expect("auth probe registration");
    let shrink = ShrinkAuthTool::new(vec!["auth_shrink".to_string()]);
    register_tool(&root, Arc::new(shrink.clone())).expect("auth shrink registration");
    let _extension = init(&root).await;

    // A queued ordinary call must observe authorization changes made by an earlier call in the
    // same batch instead of a batch-start allowlist snapshot.
    let direct_caller = caller_with_allowed(
        &root,
        Some(vec!["auth_shrink".to_string(), "auth_probe".to_string()]),
    );
    base_probe.reset_samples();
    let direct = execute(
        &direct_caller,
        vec![
            call("auth-shrink-1", "auth_shrink", json!({})),
            call("auth-probe-1", "auth_probe", json!({ "tag": "stale" })),
        ],
    )
    .await;
    assert!(!direct[0].is_error, "{}", direct[0].output);
    assert_eq!(direct[0].name, "auth_shrink");
    assert!(direct[1].is_error);
    assert_eq!(direct[1].name, "auth_probe");
    assert!(
        direct[1]
            .output
            .contains("tool 'auth_probe' is not allowed for this agent"),
        "{}",
        direct[1].output
    );
    assert_eq!(base_probe.execution_count(), 0);
    assert_eq!(base_probe.sample_count(), 0);

    // The bridge target must resample its own authorization after an earlier queued call narrows
    // the allowlist while keeping `dynamic_tool` itself allowed.
    shrink.set_allowed(vec![
        "auth_shrink".to_string(),
        DYNAMIC_TOOL_BRIDGE_NAME.to_string(),
    ]);
    let bridge_probe = ProbeTool::new("overlay_target");
    let bridge_caller = caller_with_allowed(
        &root,
        Some(vec![
            "auth_shrink".to_string(),
            DYNAMIC_TOOL_BRIDGE_NAME.to_string(),
            "overlay_target".to_string(),
        ]),
    );
    install_overlay(
        &bridge_caller,
        tool_arc(bridge_probe.clone()),
        "test-overlay",
    );
    bridge_probe.reset_samples();
    let bridged = execute(
        &bridge_caller,
        vec![
            call("auth-shrink-2", "auth_shrink", json!({})),
            call(
                "auth-bridge-1",
                DYNAMIC_TOOL_BRIDGE_NAME,
                json!({ "name": "overlay_target", "arguments": { "tag": "secret-value" } }),
            ),
        ],
    )
    .await;
    assert!(!bridged[0].is_error, "{}", bridged[0].output);
    assert!(bridged[1].is_error);
    assert_eq!(bridged[1].name, DYNAMIC_TOOL_BRIDGE_NAME);
    assert!(
        bridged[1]
            .output
            .contains("dynamic_tool target is not allowed for this agent"),
        "{}",
        bridged[1].output
    );
    assert!(!bridged[1].output.contains("secret-value"));
    assert_eq!(bridge_probe.execution_count(), 0);
    assert_eq!(bridge_probe.sample_count(), 0);
}

#[tokio::test]
async fn dynamic_tool_rejects_restricted_targets_and_live_revocation() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(EchoTool::new("registry_only")))
        .expect("registry-only tool registration");
    let _extension = init(&root).await;
    let registry = common::registry(&root);
    let bridge_epoch = bridge_only_epoch(&registry, 20);

    let recursive_probe = ProbeTool::new("overlay_target");
    let recursive_caller = epoch_caller(
        &root,
        Some(vec![DYNAMIC_TOOL_BRIDGE_NAME.to_string()]),
        Some(tool_arc(recursive_probe.clone())),
        &bridge_epoch,
    );
    let recursive = execute(
        &recursive_caller,
        vec![call(
            "recursive",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({ "name": DYNAMIC_TOOL_BRIDGE_NAME, "arguments": {} }),
        )],
    )
    .await;
    assert!(recursive[0].is_error);
    assert_eq!(recursive_probe.execution_count(), 0);

    let reserved_caller = epoch_caller(&root, None, None, &bridge_epoch);
    let reserved = execute(
        &reserved_caller,
        vec![call(
            "reserved",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({ "name": "read", "arguments": { "path": "x" } }),
        )],
    )
    .await;
    assert!(reserved[0].is_error);

    let registry_only = execute(
        &reserved_caller,
        vec![call(
            "registry-only",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({ "name": "registry_only", "arguments": { "tag": "secret-value" } }),
        )],
    )
    .await;
    assert!(registry_only[0].is_error);
    assert!(!registry_only[0].output.contains("secret-value"));

    let disallowed_probe = ProbeTool::new("overlay_target");
    let disallowed_caller = epoch_caller(
        &root,
        Some(vec![DYNAMIC_TOOL_BRIDGE_NAME.to_string()]),
        Some(tool_arc(disallowed_probe.clone())),
        &bridge_epoch,
    );
    let disallowed = execute(
        &disallowed_caller,
        vec![call(
            "disallowed",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({ "name": "overlay_target", "arguments": {} }),
        )],
    )
    .await;
    assert!(disallowed[0].is_error);
    assert_eq!(disallowed_probe.execution_count(), 0);

    let malformed_probe = ProbeTool::new("overlay_target");
    let malformed_caller = epoch_caller(
        &root,
        None,
        Some(tool_arc(malformed_probe.clone())),
        &bridge_epoch,
    );
    for (id, arguments) in [
        ("missing-name", json!({ "arguments": {} })),
        ("blank-name", json!({ "name": "  ", "arguments": {} })),
        ("missing-args", json!({ "name": "overlay_target" })),
        (
            "non-object-args",
            json!({ "name": "overlay_target", "arguments": [] }),
        ),
        (
            "extra-key",
            json!({
                "name": "overlay_target",
                "arguments": {},
                "extra": "secret-value"
            }),
        ),
    ] {
        let rejected = execute(
            &malformed_caller,
            vec![call(id, DYNAMIC_TOOL_BRIDGE_NAME, arguments)],
        )
        .await;
        assert!(rejected[0].is_error, "{id}");
        assert!(!rejected[0].output.contains("secret-value"), "{id}");
    }
    assert_eq!(malformed_probe.execution_count(), 0);

    let hidden_probe = ProbeTool::new("overlay_target");
    let hidden_caller = caller(&root);
    install_overlay(
        &hidden_caller,
        tool_arc(hidden_probe.clone()),
        "test-overlay",
    );
    overlay_hide(&hidden_caller, "overlay_target");
    hidden_caller.set_local(&keys::TOOL_CACHE_EPOCH, bridge_epoch.clone());
    let hidden = execute(
        &hidden_caller,
        vec![call(
            "hidden",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({ "name": "overlay_target", "arguments": {} }),
        )],
    )
    .await;
    assert!(hidden[0].is_error);
    assert_eq!(hidden_probe.execution_count(), 0);

    // Live revocation removes dispatchability immediately without mutating the epoch.
    let live_probe = ProbeTool::new("overlay_target");
    let live_caller = epoch_caller(
        &root,
        None,
        Some(tool_arc(live_probe.clone())),
        &bridge_epoch,
    );
    live_probe.reset_samples();
    let live_first = execute(
        &live_caller,
        vec![call(
            "live-1",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({ "name": "overlay_target", "arguments": {} }),
        )],
    )
    .await;
    assert!(!live_first[0].is_error, "{}", live_first[0].output);
    assert_eq!(live_probe.execution_count(), 1);
    assert_eq!(live_probe.sample_count(), 1);
    live_caller
        .update_local(&keys::TOOL_OVERLAY, |overlay| {
            overlay.remove_local("overlay_target");
        })
        .expect("overlay removal")
        .expect("local overlay present");
    let live_second = execute(
        &live_caller,
        vec![call(
            "live-2",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({ "name": "overlay_target", "arguments": {} }),
        )],
    )
    .await;
    assert!(live_second[0].is_error);
    assert_eq!(live_probe.execution_count(), 1);
    assert_eq!(live_probe.sample_count(), 1);

    // An ancestor hide cannot be cleared by a descendant adding/unhiding the same name.
    root.set_local(&keys::TOOL_OVERLAY, ToolOverlay::new());
    root.update_local(&keys::TOOL_OVERLAY, |overlay| {
        overlay.hide("overlay_target");
    })
    .expect("root hide")
    .expect("root overlay present");
    let ancestor_probe = ProbeTool::new("overlay_target");
    let ancestor_caller = epoch_caller(
        &root,
        None,
        Some(tool_arc(ancestor_probe.clone())),
        &bridge_epoch,
    );
    ancestor_caller
        .update_local(&keys::TOOL_OVERLAY, |overlay| {
            overlay.unhide_local("overlay_target");
        })
        .expect("local unhide")
        .expect("local overlay present");
    let ancestor_hidden = execute(
        &ancestor_caller,
        vec![call(
            "ancestor-hidden",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({ "name": "overlay_target", "arguments": {} }),
        )],
    )
    .await;
    assert!(ancestor_hidden[0].is_error);
    assert_eq!(ancestor_probe.execution_count(), 0);
}

#[tokio::test]
async fn ordinary_calls_enforce_overlay_hides_epoch_membership_and_single_sampling() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let base_probe = ProbeTool::new("base_probe");
    register_tool(&root, Arc::new(base_probe.clone())).expect("base probe registration");
    let shadow_echo = Arc::new(EchoTool::new("read"));
    let _extension = init(&root).await;
    let registry = common::registry(&root);
    base_probe.reset_samples();

    let caller = caller(&root);
    let direct = execute(
        &caller,
        vec![call(
            "direct-1",
            "base_probe",
            json!({ "tag": "direct" }),
        )],
    )
    .await;
    assert!(!direct[0].is_error, "{}", direct[0].output);
    assert_eq!(direct[0].output, "probe:direct");
    assert_eq!(base_probe.sample_count(), 1);

    base_probe.reset_samples();
    caller.set_local(
        &keys::TOOL_CACHE_EPOCH,
        bridge_only_epoch(&registry, 30),
    );
    let missing_from_epoch = execute(
        &caller,
        vec![call(
            "direct-2",
            "base_probe",
            json!({ "tag": "secret-value" }),
        )],
    )
    .await;
    assert!(missing_from_epoch[0].is_error);
    assert!(!missing_from_epoch[0].output.contains("secret-value"));
    assert_eq!(base_probe.sample_count(), 0);

    let base_definition = base_probe.definition();
    base_probe.reset_samples();
    caller.set_local(
        &keys::TOOL_CACHE_EPOCH,
        epoch_with_definitions(&registry, 31, vec![base_definition]),
    );
    let pinned = execute(
        &caller,
        vec![call(
            "direct-3",
            "base_probe",
            json!({ "tag": "pinned" }),
        )],
    )
    .await;
    assert!(!pinned[0].is_error, "{}", pinned[0].output);
    assert_eq!(pinned[0].output, "probe:pinned");
    assert_eq!(base_probe.sample_count(), 1);

    let overlay_probe = ProbeTool::new("overlay_target");
    install_overlay(
        &caller,
        tool_arc(overlay_probe.clone()),
        "test-overlay",
    );
    overlay_probe.reset_samples();
    let overlay_missing = execute(
        &caller,
        vec![call(
            "overlay-1",
            "overlay_target",
            json!({ "tag": "secret-value" }),
        )],
    )
    .await;
    assert!(overlay_missing[0].is_error);
    assert!(!overlay_missing[0].output.contains("secret-value"));
    assert_eq!(overlay_probe.sample_count(), 0);

    let overlay_definition = overlay_probe.definition();
    overlay_probe.reset_samples();
    caller.set_local(
        &keys::TOOL_CACHE_EPOCH,
        epoch_with_definitions(&registry, 32, vec![overlay_definition]),
    );
    let overlay_direct = execute(
        &caller,
        vec![call(
            "overlay-2",
            "overlay_target",
            json!({ "tag": "overlay" }),
        )],
    )
    .await;
    assert!(!overlay_direct[0].is_error, "{}", overlay_direct[0].output);
    assert_eq!(overlay_direct[0].output, "probe:overlay");
    assert_eq!(overlay_probe.sample_count(), 1);

    // Hiding a pinned base tool rejects ordinary execution even when the epoch pins it.
    overlay_hide(&caller, "base_probe");
    caller.set_local(
        &keys::TOOL_CACHE_EPOCH,
        epoch_with_definitions(
            &registry,
            33,
            vec![
                base_probe.definition_data(),
                overlay_probe.definition_data(),
            ],
        ),
    );
    let hidden = execute(
        &caller,
        vec![call("direct-4", "base_probe", json!({}))],
    )
    .await;
    assert!(hidden[0].is_error);
    assert!(!hidden[0].output.contains("\"is_error\":false"));

    // An overlay entry cannot shadow a reserved built-in name.
    caller
        .remove_local(&keys::TOOL_CACHE_EPOCH)
        .expect("epoch removal");
    let echo_tool: Arc<dyn Tool> = shadow_echo.clone();
    caller
        .update_local(&keys::TOOL_OVERLAY, |overlay| {
            overlay.insert("shadow", echo_tool).expect("shadow insertion");
        })
        .expect("overlay update")
        .expect("local overlay present");
    let shadowed = execute(
        &caller,
        vec![call("shadow", "read", json!({ "tag": "shadow" }))],
    )
    .await;
    assert!(shadowed[0].is_error, "{}", shadowed[0].output);
    assert!(!shadowed[0].output.contains("echo:shadow"));
    assert_eq!(shadow_echo.executions.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn workspace_context_provider_is_registered_summarizes_policy_and_respects_budget() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({
            "edit_mode": "hashline",
            "shell": {
                "load_profile": false,
                "default_action": "deny",
                "execute_policy": [
                    {"kind": "builtin", "target": "secret-target", "action": "deny"},
                    {"kind": "builtin", "target": "allowed-target", "action": "allow"}
                ]
            },
            "file_policy": [
                {"path": "secret-dir", "operation": "read", "action": "deny"}
            ],
            "virtual_files": [
                {"path": "secret://hidden/path", "action": "ask"}
            ]
        }),
    )));
    let _extension = init(&root).await;
    let prompt_registry = root
        .require_service::<SystemPromptRegistry>()
        .expect("system prompt registry");
    assert_eq!(
        prompt_registry.provider_ids(),
        vec!["tool_runtime.workspace_context"]
    );

    let snapshot = root.config();
    let policy = workspace_policy(&root);
    let ctx = prompt_context(&root, snapshot.as_ref(), Some(&policy));
    let sections = prompt_registry
        .collect(&ctx, PromptPlacement::StaticPrefix)
        .expect("collect prompt sections");
    assert_eq!(sections.len(), 1);
    assert_eq!(sections[0].id, "tool_runtime.workspace_context");
    assert_eq!(sections[0].kind, PromptSectionKind::Context);
    assert_eq!(sections[0].placement, PromptPlacement::StaticPrefix);
    let content = &sections[0].content;
    assert!(content.contains(&format!("Workspace: {}", workspace.display())));
    assert!(content.contains("Edit mode: hashline"));
    assert!(content.contains("Shell: default deny, rules allow=1, deny=1, ask=0"));
    assert!(content.contains("Files: default allow inside workspace and ask outside, rules allow=0, deny=1, ask=0"));
    assert!(content.contains("Virtual files: provider default governs unmatched targets, rules allow=0, deny=0, ask=1"));
    for secret in [
        "secret-target",
        "allowed-target",
        "secret-dir",
        "secret://hidden/path",
    ] {
        assert!(!content.contains(secret), "prompt leaked {secret}: {content}");
    }

    let mut narrowed = policy.clone();
    narrowed.base_directory = Some(workspace.clone());
    narrowed.workspace_root = PathBuf::from("narrowed");
    let narrowed_ctx = prompt_context(&root, snapshot.as_ref(), Some(&narrowed));
    let narrowed_sections = prompt_registry
        .collect(&narrowed_ctx, PromptPlacement::StaticPrefix)
        .expect("collect narrowed prompt sections");
    assert!(narrowed_sections[0]
        .content
        .contains(&format!("Workspace: {}", workspace.join("narrowed").display())));

    let no_policy_ctx = prompt_context(&root, snapshot.as_ref(), None);
    assert!(prompt_registry
        .collect(&no_policy_ctx, PromptPlacement::StaticPrefix)
        .expect("collect without policy")
        .is_empty());

    let budget = PromptBudget {
        max_static_chars: Some(1),
        max_volatile_chars: Some(1),
    };
    let composed = SystemPromptRegistry::compose(sections, &budget);
    assert!(composed.static_prefix.is_none());
    assert_eq!(composed.omissions.len(), 1);
    assert_eq!(composed.omissions[0].id, "tool_runtime.workspace_context");
    assert_eq!(
        composed.omissions[0].reason,
        PromptOmissionReason::BudgetExceeded
    );
}
