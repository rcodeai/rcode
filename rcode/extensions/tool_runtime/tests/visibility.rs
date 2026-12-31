//! `TOOL-ACC-01` / `TOOL-ACC-06` / `TOOL-ACC-07`: reservation-only names, ordered
//! `post_init` spawner binding, collision rejection, hot visibility toggles, atomic flag-group
//! commits, and in-flight call survival.
//!
//! CTR-INV-07: isolated scopes, mock services, unique temp dirs, and deterministic
//! `tokio::sync` gates instead of sleeps or polling.

mod common;

use async_trait::async_trait;
use common::{
    call, caller, config_document, execute, init, init_only, post_init, register_tool, section,
    section_with, workspace_policy, EchoTool, LongOutputTool, PinnedRun, SpawnerMock,
};
use futures_util::FutureExt;
use rcode_core::{
    BoxFuture, ConfigPath, ConfigReloadOutcome, ConfigReloadStatus, CoreError, CoreResult,
    HookOutcome, Scope, ScopeFilter, StateKey,
};
use rcode_protocol::{
    hooks, topics, AgentId, ParamType, SubagentResult, SubagentSpawner, TokenUsage, Tool,
    ToolDefinition, ToolErrorHookPayload, ToolExecuteHookPayload, ToolExecutor, ToolRegistry,
    ToolResultHookPayload, TurnCompletionStatus, WorkspacePolicy,
};
use serde_json::{json, Map, Value};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tokio::sync::{Barrier, Notify};

const BUILTIN_NAMES: [&str; 7] = [
    "edit",
    "read",
    "resume_subagent",
    "shell",
    "spawn_custom_subagent",
    "spawn_subagent",
    "write",
];

fn builtin_names(mut names: Vec<String>) -> Vec<String> {
    names.retain(|name| BUILTIN_NAMES.contains(&name.as_str()));
    names
}

fn registered_builtins(registry: &ToolRegistry) -> Vec<String> {
    builtin_names(registry.list())
}

fn visible_builtin_definitions(registry: &ToolRegistry) -> Vec<String> {
    builtin_names(
        registry
            .definitions(None)
            .into_iter()
            .map(|definition| definition.name)
            .collect(),
    )
}

fn register_spawner(root: &Scope, spawner: Arc<SpawnerMock>) {
    let service: Arc<dyn SubagentSpawner> = spawner;
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
}

fn workspace(temp: &TempDir, name: &str) -> std::path::PathBuf {
    let path = temp.path().join(name);
    std::fs::create_dir(&path).expect("workspace dir");
    path
}

#[tokio::test]
async fn colliding_registration_before_init_fails_without_overwriting() {
    let temp = TempDir::new().expect("temp dir");
    let workspace_root = workspace(&temp, "workspace");

    let root = Scope::new_root(config_document(section(&workspace_root)));
    common::register_tool(&root, Arc::new(EchoTool::new("read")))
        .expect("pre-init colliding tool");
    let extension = rcode_tool_runtime::create_extension().expect("factory");
    let error = extension.init(&root).await.expect_err("collision must fail init");
    assert!(
        error.to_string().contains("duplicate tool name: read"),
        "unexpected init error: {error}"
    );

    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    let surviving = registry.get("read").expect("colliding tool survives");
    assert_eq!(surviving.definition().description, "test echo tool");
}

#[tokio::test]
async fn init_reserves_names_and_post_init_binds_a_spawner_registered_after_init() {
    let temp = TempDir::new().expect("temp dir");
    let workspace_root = workspace(&temp, "workspace");

    let root = Scope::new_root(config_document(section(&workspace_root)));
    // No spawner exists during `init`; every built-in name remains reservation-only.
    let extension = init_only(&root).await;
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");

    assert!(registered_builtins(&registry).is_empty());
    assert!(visible_builtin_definitions(&registry).is_empty());
    for name in BUILTIN_NAMES {
        assert!(registry.is_reserved(name));
        assert!(!registry.is_registered(name));
        assert!(registry.get(name).is_none());
    }
    assert!(root
        .get_inherited(&rcode_protocol::keys::WORKSPACE_POLICY)
        .expect("policy state")
        .is_none());
    assert!(root.require_service::<dyn ToolExecutor>().is_ok());

    let caller = caller(&root);
    let results = execute(
        &caller,
        vec![call(
            "before-post-init",
            "spawn_subagent",
            json!({ "task": "must remain unavailable" }),
        )],
    )
    .await;
    assert!(results[0].is_error);
    assert!(results[0].output.contains("unknown tool 'spawn_subagent'"));

    let spawner = Arc::new(SpawnerMock::default());
    *spawner.roles.lock().unwrap() = vec![rcode_protocol::AgentRoleInfo {
        name: "research".to_string(),
        description: "Research a topic".to_string(),
    }];
    // Simulate Agent registering the spawner during its `init`; it is visible at the later
    // topological `post_init` barrier without activating Agent settings.
    register_spawner(&root, spawner);
    assert!(registry.get("spawn_subagent").is_none());

    post_init(&extension, &root).await;
    assert!(registry.is_registered("read"));
    assert!(registry.is_registered("write"));
    assert!(registry.is_registered("shell"));
    assert!(registry.is_registered("spawn_subagent"));
    assert!(registry.get("spawn_subagent").is_some());
    assert!(registry.is_registered("spawn_custom_subagent"));
    assert!(registry.get("spawn_custom_subagent").is_none());
    assert!(registry.is_registered("resume_subagent"));
    assert!(registry.get("resume_subagent").is_some());
    let shell = registry.get("shell").expect("shell tool");
    assert!(
        shell.requires_description(),
        "the registered shell tool requires an invocation description"
    );
    assert!(!registry
        .get("read")
        .expect("read tool")
        .requires_description());
    let definitions = registry.definitions(None);
    let shell_definition = definitions
        .iter()
        .find(|definition| definition.name == "shell")
        .expect("shell definition");
    let projected = rcode_protocol::tool_json_schema(shell_definition);
    assert_eq!(projected["properties"]["description"]["type"], json!("string"));
    assert!(projected["required"]
        .as_array()
        .is_some_and(|required| required.contains(&json!("description"))));
    assert!(projected["properties"]["bgtask"].is_object());
    let role_schema = registry
        .get("spawn_subagent")
        .expect("subagent tool")
        .definition()
        .raw_json_schema
        .expect("role schema");
    assert_eq!(
        role_schema["properties"]["role"]["enum"][0],
        json!("research")
    );
    assert!(root
        .get_inherited(&rcode_protocol::keys::WORKSPACE_POLICY)
        .expect("policy state")
        .is_some());

    // A repeated barrier lookup never creates a second callable registration.
    post_init(&extension, &root).await;
    assert_eq!(
        registered_builtins(&registry),
        vec![
            "edit".to_string(),
            "read".to_string(),
            "resume_subagent".to_string(),
            "shell".to_string(),
            "spawn_subagent".to_string(),
            "write".to_string()
        ]
    );

    let results = execute(
        &caller,
        vec![call(
            "after-post-init",
            "spawn_subagent",
            json!({ "role": "research", "task": "run", "name": "post init child" }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].output.contains("subagent status: completed"));
}

#[tokio::test]
async fn missing_spawner_stays_reservation_only_across_reloads_and_late_registration() {
    let temp = TempDir::new().expect("temp dir");
    let workspace_root = workspace(&temp, "workspace");

    let (root, authority) =
        Scope::new_root_with_config_source(config_document(section(&workspace_root)));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;

    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    assert!(registry.is_reserved("spawn_subagent"));
    assert!(!registry.is_registered("spawn_subagent"));
    assert!(registry.get("spawn_subagent").is_none());
    assert_eq!(visible_builtin_definitions(&registry), registered_builtins(&registry));
    assert!(!visible_builtin_definitions(&registry).contains(&"spawn_subagent".to_string()));
    assert!(registry.is_reserved("spawn_custom_subagent"));
    assert!(!registry.is_registered("spawn_custom_subagent"));
    assert!(registry.get("spawn_custom_subagent").is_none());
    assert!(registry.is_reserved("resume_subagent"));
    assert!(!registry.is_registered("resume_subagent"));
    assert!(registry.get("resume_subagent").is_none());

    let mut run = PinnedRun::start(&extension, &root, &authority);

    // A committed enable reload must not synthesize the bridge.
    run.reload(config_document(section_with(
        &workspace_root,
        json!({ "enable_builtin_fs": false, "enable_custom_subagent": true }),
    )))
    .await;
    assert!(registry.get("read").is_none());
    assert!(registry.is_reserved("spawn_subagent"));
    assert!(!registry.is_registered("spawn_subagent"));
    assert!(!visible_builtin_definitions(&registry).contains(&"spawn_subagent".to_string()));
    assert!(registry.is_reserved("resume_subagent"));
    assert!(!registry.is_registered("resume_subagent"));
    assert!(registry.get("resume_subagent").is_none());

    // A spawner registered after the barrier still cannot revive the reservation-only name.
    register_spawner(&root, Arc::new(SpawnerMock::default()));
    run.reload(config_document(section_with(
        &workspace_root,
        json!({ "enable_builtin_subagent_tool": true, "enable_custom_subagent": true }),
    )))
    .await;
    assert!(registry.get("read").is_some());

    assert!(registry.is_reserved("spawn_subagent"));
    assert!(!registry.is_registered("spawn_subagent"));
    assert!(registry.get("spawn_subagent").is_none());
    assert!(!registered_builtins(&registry).contains(&"spawn_subagent".to_string()));
    assert!(!visible_builtin_definitions(&registry).contains(&"spawn_subagent".to_string()));
    assert!(registry.is_reserved("spawn_custom_subagent"));
    assert!(!registry.is_registered("spawn_custom_subagent"));
    assert!(registry.get("spawn_custom_subagent").is_none());
    assert!(registry.is_reserved("resume_subagent"));
    assert!(!registry.is_registered("resume_subagent"));
    assert!(registry.get("resume_subagent").is_none());
    assert!(!registered_builtins(&registry).contains(&"resume_subagent".to_string()));
    assert!(!visible_builtin_definitions(&registry).contains(&"resume_subagent".to_string()));

    let caller = caller(&root);
    let results = execute(
        &caller,
        vec![call("1", "spawn_subagent", json!({ "task": "late spawner" }))],
    )
    .await;
    assert!(results[0].is_error);
    assert!(results[0].output.contains("unknown tool 'spawn_subagent'"));

    let results = execute(
        &caller,
        vec![call("2", "resume_subagent", json!({ "agent_id": "child-1" }))],
    )
    .await;
    assert!(results[0].is_error);
    assert!(results[0].output.contains("unknown tool 'resume_subagent'"));

    run.stop().await;
}

/// Spec: TOOL-API-02, TOOL-DEC-04
#[tokio::test]
async fn custom_subagent_defaults_hidden_and_hot_toggles_when_spawner_is_bound() {
    assert!(!rcode_tool_runtime::ToolRuntimeConfig::default().enable_custom_subagent);

    let temp = TempDir::new().expect("temp dir");
    let workspace_root = workspace(&temp, "workspace");
    let mut configuration = section(&workspace_root);
    configuration
        .as_object_mut()
        .expect("tool_runtime section object")
        .remove("enable_custom_subagent")
        .expect("default custom subagent flag");
    let (root, authority) =
        Scope::new_root_with_config_source(config_document(configuration));
    register_spawner(&root, Arc::new(SpawnerMock::default()));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;

    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    assert!(registry.is_reserved("spawn_custom_subagent"));
    assert!(registry.is_registered("spawn_custom_subagent"));
    assert!(registry.get("spawn_custom_subagent").is_none());
    assert!(!visible_builtin_definitions(&registry)
        .contains(&"spawn_custom_subagent".to_string()));

    let mut run = PinnedRun::start(&extension, &root, &authority);
    run.reload(config_document(section_with(
        &workspace_root,
        json!({ "enable_custom_subagent": true }),
    )))
    .await;
    assert!(registry.get("spawn_custom_subagent").is_some());
    assert!(visible_builtin_definitions(&registry)
        .contains(&"spawn_custom_subagent".to_string()));

    run.reload(config_document(section_with(
        &workspace_root,
        json!({ "enable_custom_subagent": false }),
    )))
    .await;
    assert!(registry.is_registered("spawn_custom_subagent"));
    assert!(registry.get("spawn_custom_subagent").is_none());

    run.stop().await;
}

#[tokio::test]
async fn disabled_builtins_stay_reserved_hidden_and_toggle_without_rebinding() {
    let temp = TempDir::new().expect("temp dir");
    let workspace_root = workspace(&temp, "workspace");
    std::fs::write(workspace_root.join("hello.txt"), "hello").expect("fixture file");

    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &workspace_root,
        json!({
            "enable_builtin_fs": false,
            "shell": { "enabled": false },
            "enable_builtin_subagent_tool": false
        }),
    )));
    register_spawner(&root, Arc::new(SpawnerMock::default()));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;

    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    assert!(registered_builtins(&registry).is_empty());
    assert!(visible_builtin_definitions(&registry).is_empty());
    for name in BUILTIN_NAMES {
        assert!(registry.is_reserved(name), "{name} must stay reserved");
        assert!(
            registry.is_registered(name),
            "{name} must stay callable-registered while hidden"
        );
        assert!(registry.get(name).is_none(), "{name} must not be visible");
    }

    let caller = caller(&root);
    for (id, name) in [
        ("1", "read"),
        ("2", "shell"),
        ("3", "spawn_subagent"),
        ("4", "spawn_custom_subagent"),
        ("5", "resume_subagent"),
        ("6", "edit"),
    ] {
        let results = execute(&caller, vec![call(id, name, json!({}) )]).await;
        assert!(results[0].is_error, "{name} must not be callable while hidden");
        assert!(results[0].output.contains(&format!("unknown tool '{name}'")));
    }

    // Collisions against a reserved, disabled built-in fail without overwriting anything.
    assert!(registry.register(Arc::new(EchoTool::new("read"))).is_err());
    assert!(registry.reserve("read").is_err());
    assert!(registry.get("read").is_none());

    let mut run = PinnedRun::start(&extension, &root, &authority);

    // Enable only the fs tools: command and spawner stay hidden.
    run.reload(config_document(section_with(
        &workspace_root,
        json!({
            "enable_builtin_fs": true,
            "shell": { "enabled": false },
            "enable_builtin_subagent_tool": false
        }),
    )))
    .await;
    assert_eq!(
        registered_builtins(&registry),
        vec![
            "edit".to_string(),
            "read".to_string(),
            "write".to_string()
        ]
    );
    assert_eq!(
        visible_builtin_definitions(&registry),
        vec![
            "edit".to_string(),
            "read".to_string(),
            "write".to_string()
        ]
    );
    assert!(registry.get("shell").is_none());
    assert!(registry.get("spawn_subagent").is_none());
    assert!(registry.is_registered("shell"));
    assert!(registry.is_registered("spawn_subagent"));

    let read_definition = registry
        .get("read")
        .expect("visible read")
        .definition();
    assert_ne!(read_definition.description, "test echo tool");
    assert!(read_definition
        .parameters
        .iter()
        .any(|parameter| parameter.name == "path" && parameter.param_type == ParamType::String));
    // Resident reservations are never released and never rebound by a second registration.
    assert!(registry.register(Arc::new(EchoTool::new("read"))).is_err());
    assert!(registry.reserve("read").is_err());

    let results = execute(
        &caller,
        vec![call("4", "read", json!({ "path": "hello.txt" }))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "hello");

    // A rejected candidate leaves the active policy and every visibility unchanged.
    assert!(authority
        .propose_reload(
            &root,
            config_document(section_with(
                &workspace_root,
                json!({
                    "default_timeout_ms": 10,
                    "enable_builtin_fs": false,
                    "shell": { "enabled": true },
                    "enable_builtin_subagent_tool": true
                }),
            )),
        )
        .await
        .is_err());
    assert_eq!(
        registered_builtins(&registry),
        vec![
            "edit".to_string(),
            "read".to_string(),
            "write".to_string()
        ]
    );
    assert!(registry.get("shell").is_none());
    assert!(registry.get("spawn_subagent").is_none());
    assert_eq!(workspace_policy(&root).default_timeout_ms, 5_000);

    // Enable the command tool without revealing the spawner bridge.
    run.reload(config_document(section_with(
        &workspace_root,
        json!({
            "enable_builtin_fs": true,
            "shell": { "enabled": true },
            "enable_builtin_subagent_tool": false
        }),
    )))
    .await;
    assert!(registry.get("shell").is_some());
    assert!(registry.get("spawn_subagent").is_none());
    assert!(registry.is_registered("spawn_subagent"));

    // Finally reveal the bridge that `post_init` bound while it was hidden.
    run.reload(config_document(section_with(
        &workspace_root,
        json!({
            "enable_builtin_fs": true,
            "shell": { "enabled": true },
            "enable_builtin_subagent_tool": true
        }),
    )))
    .await;
    assert_eq!(registered_builtins(&registry).len(), 6);

    assert_eq!(
        registered_builtins(&registry),
        vec![
            "edit".to_string(),
            "read".to_string(),
            "resume_subagent".to_string(),
            "shell".to_string(),
            "spawn_subagent".to_string(),
            "write".to_string()
        ]
    );
    assert_eq!(visible_builtin_definitions(&registry), registered_builtins(&registry));
    assert!(registry.register(Arc::new(EchoTool::new("read"))).is_err());
    assert!(registry.reserve("read").is_err());

    run.reload(config_document(section_with(
        &workspace_root,
        json!({
            "enable_builtin_fs": false,
            "shell": { "enabled": false },
            "enable_builtin_subagent_tool": false
        }),
    )))
    .await;
    assert!(registered_builtins(&registry).is_empty());
    assert!(visible_builtin_definitions(&registry).is_empty());
    for name in BUILTIN_NAMES {
        assert!(registry.is_reserved(name));
        assert!(registry.is_registered(name));
        assert!(registry.get(name).is_none());
    }

    run.stop().await;
}

#[tokio::test]
async fn in_flight_spawn_subagent_survives_a_disable_and_narrowing_reload() {
    let temp = TempDir::new().expect("temp dir");
    let first_root = workspace(&temp, "first");
    let second_root = workspace(&temp, "second");

    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let spawner = Arc::new(SpawnerMock {
        started: Some(Arc::clone(&started)),
        release: Some(Arc::clone(&release)),
        ..SpawnerMock::default()
    });
    *spawner.result.lock().unwrap() = Some(SubagentResult {
        child_agent_id: AgentId::new("child-1"),
        status: TurnCompletionStatus::Completed,
        output: "z".repeat(1_000),
        total_usage: TokenUsage::default(),
    });

    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &first_root,
        json!({ "max_output_chars": 4_096 }),
    )));
    register_spawner(&root, spawner);
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    let mut run = PinnedRun::start(&extension, &root, &authority);

    let caller = caller(&root);
    let task_caller = caller.clone();
    let batch = tokio::spawn(async move {
        execute(
            &task_caller,
            vec![call(
                "inflight",
                "spawn_subagent",
                json!({ "role": "general", "task": "gated", "name": "gated child" }),
            )],
        )
        .await
    });

    started.notified().await;

    run.reload(config_document(section_with(
        &second_root,
        json!({
            "max_output_chars": 256,
            "shell": { "default_action": "deny" },
            "enable_builtin_subagent_tool": false
        }),
    )))
    .await;
    assert!(registry.get("spawn_subagent").is_none());
    assert_eq!(workspace_policy(&root).max_output_chars, 256);

    release.notify_one();
    let results = batch.await.expect("in-flight batch");
    assert!(!results[0].is_error, "{}", results[0].output);
    // The spawned child and the 4 KiB cap were captured before the narrowing reload.
    assert!(!results[0].truncated, "{}", results[0].output);
    assert!(results[0].output.len() > 1_000);
    assert!(results[0].output.contains("subagent status: completed"));
    assert!(results[0].output.contains(&"z".repeat(1_000)));

    // A call started after the reload observes the new hidden visibility.
    let results = execute(
        &caller,
        vec![call("after", "spawn_subagent", json!({ "task": "too late" }))],
    )
    .await;
    assert!(results[0].is_error);
    assert!(results[0].output.contains("unknown tool 'spawn_subagent'"));

    run.stop().await;
}

const GATE_STARTED: StateKey<Arc<Notify>> = StateKey::new("test.visibility.gate.started");
const GATE_RELEASE: StateKey<Arc<Notify>> = StateKey::new("test.visibility.gate.release");

fn gate_before_execute<'a>(
    scope: &'a Scope,
    _payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(started) = scope.get_inherited(&GATE_STARTED)? {
            started.notify_one();
        }
        if let Some(release) = scope.get_inherited(&GATE_RELEASE)? {
            release.notified().await;
        }
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn in_flight_builtin_call_survives_a_disable_reload() {
    let temp = TempDir::new().expect("temp dir");
    let workspace_root = workspace(&temp, "workspace");
    std::fs::write(workspace_root.join("hello.txt"), "hello").expect("fixture file");

    let (root, authority) =
        Scope::new_root_with_config_source(config_document(section(&workspace_root)));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");

    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    root.set_local(&GATE_STARTED, Arc::clone(&started));
    root.set_local(&GATE_RELEASE, Arc::clone(&release));
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, gate_before_execute)
        .expect("gate hook registration");

    let mut run = PinnedRun::start(&extension, &root, &authority);
    let caller = caller(&root);
    let task_caller = caller.clone();
    let batch = tokio::spawn(async move {
        execute(
            &task_caller,
            vec![call("inflight", "read", json!({ "path": "hello.txt" }))],
        )
        .await
    });

    started.notified().await;

    run.reload(config_document(section_with(
        &workspace_root,
        json!({ "enable_builtin_fs": false }),
    )))
    .await;
    assert!(registry.get("read").is_none());

    release.notify_one();
    let results = batch.await.expect("in-flight batch");
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "hello");

    let results = execute(
        &caller,
        vec![call("after", "read", json!({ "path": "hello.txt" }))],
    )
    .await;
    assert!(results[0].is_error);
    assert!(results[0].output.contains("unknown tool 'read'"));

    run.stop().await;
}

/// Tool that captures the passed policy snapshot before parking on a deterministic gate.
struct GatedCaptureTool {
    started: Arc<Notify>,
    release: Arc<Notify>,
    captured: Arc<Mutex<Option<WorkspacePolicy>>>,
}

#[async_trait]
impl Tool for GatedCaptureTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "gated_capture".to_string(),
            description: "captures the passed policy snapshot then parks".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        *self.captured.lock().unwrap() = Some(workspace_policy.clone());
        self.started.notify_one();
        self.release.notified().await;
        Ok("x".repeat(1_000))
    }
}

#[tokio::test]
async fn in_flight_call_keeps_its_captured_policy_while_future_calls_use_the_new_one() {
    let temp = TempDir::new().expect("temp dir");
    let first_root = workspace(&temp, "first");
    let second_root = workspace(&temp, "second");
    std::fs::write(second_root.join("new.txt"), "new").expect("fixture file");

    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &first_root,
        json!({ "max_output_chars": 4_096 }),
    )));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");

    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let captured = Arc::new(Mutex::new(None));
    registry
        .register(Arc::new(GatedCaptureTool {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            captured: Arc::clone(&captured),
        }))
        .expect("gated tool registration");
    registry
        .register(Arc::new(LongOutputTool))
        .expect("long output tool registration");

    let mut run = PinnedRun::start(&extension, &root, &authority);
    let caller = caller(&root);
    let task_caller = caller.clone();
    let batch = tokio::spawn(async move {
        execute(&task_caller, vec![call("inflight", "gated_capture", json!({}))]).await
    });

    started.notified().await;

    run.reload(config_document(section_with(
        &second_root,
        json!({
            "max_output_chars": 256,
            "shell": { "default_action": "deny" }
        }),
    )))
    .await;
    assert_eq!(workspace_policy(&root).max_output_chars, 256);

    release.notify_one();
    let results = batch.await.expect("in-flight batch");
    assert!(!results[0].is_error, "{}", results[0].output);
    // The call captured the 4,096-character cap before the reload; the new cap is not retroactive.
    assert!(!results[0].truncated, "{}", results[0].output);
    assert_eq!(results[0].output.len(), 1_000);

    let captured = captured
        .lock()
        .unwrap()
        .clone()
        .expect("captured workspace policy");
    assert_eq!(captured.workspace_root, first_root);
    assert_eq!(captured.max_output_chars, 4_096);
    assert_eq!(captured.shell, rcode_protocol::ShellPolicy::default());

    // Future calls resolve the new workspace root and shell policy.
    let target = second_root.join("new.txt").to_string_lossy().into_owned();
    let results = execute(
        &caller,
        vec![call("after-root", "read", json!({ "path": target }))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "new");

    assert_eq!(workspace_policy(&root).shell.default_action, rcode_protocol::ShellAction::Deny);

    // A call started after the reload observes the new 256-character cap.
    let results = execute(
        &caller,
        vec![call("after", "long_output", json!({ "size": 1_000 }))],
    )
    .await;
    assert_eq!(results[0].output.len(), 256);
    assert!(results[0].truncated);

    run.stop().await;
}

const RECORDED_TOOL_ERROR: StateKey<Arc<Mutex<Option<ToolErrorHookPayload>>>> =
    StateKey::new("test.visibility.recorded.tool.error");
const AFTER_GATE_STARTED: StateKey<Arc<Notify>> =
    StateKey::new("test.visibility.after.gate.started");
const AFTER_GATE_RELEASE: StateKey<Arc<Notify>> =
    StateKey::new("test.visibility.after.gate.release");

fn record_tool_error<'a>(
    scope: &'a Scope,
    payload: &'a mut ToolErrorHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(recorded) = scope.get_inherited(&RECORDED_TOOL_ERROR)? {
            *recorded.lock().unwrap() = Some(payload.clone());
        }
        Ok(HookOutcome::Continue)
    })
}

fn tool_failure_error() -> CoreError {
    CoreError::External {
        extension: "tool-runtime-test".to_string(),
        message: "E".repeat(1_000),
    }
}

struct GatedFailingTool {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl Tool for GatedFailingTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "gated_failing".to_string(),
            description: "captures the call policy, parks, then fails".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.started.notify_one();
        self.release.notified().await;
        Err(tool_failure_error())
    }
}

async fn run_post_capture_tool_error(
    initial_cap: usize,
    reloaded_cap: usize,
    expect_truncated: bool,
) {
    let temp = TempDir::new().expect("temp dir");
    let workspace_root = workspace(&temp, "workspace");

    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &workspace_root,
        json!({ "max_output_chars": initial_cap }),
    )));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");

    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    registry
        .register(Arc::new(GatedFailingTool {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
        }))
        .expect("gated failing tool registration");

    let recorded = Arc::new(Mutex::new(None));
    root.set_local(&RECORDED_TOOL_ERROR, Arc::clone(&recorded));
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, record_tool_error)
        .expect("error hook registration");

    let mut run = PinnedRun::start(&extension, &root, &authority);
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("completion subscription");

    let task_caller = caller.clone();
    let batch = tokio::spawn(async move {
        execute(
            &task_caller,
            vec![call("gated-failure", "gated_failing", json!({}))],
        )
        .await
    });
    started.notified().await;

    run.reload(config_document(section_with(
        &workspace_root,
        json!({ "max_output_chars": reloaded_cap }),
    )))
    .await;
    assert_eq!(workspace_policy(&root).max_output_chars, reloaded_cap);
    release.notify_one();

    let results = batch.await.expect("in-flight batch");
    assert_eq!(results.len(), 1);
    let expected = tool_failure_error().to_string();
    let expected_output = if expect_truncated {
        expected[..initial_cap].to_string()
    } else {
        expected.clone()
    };
    assert_eq!(results[0].call_id, "gated-failure");
    assert_eq!(results[0].name, "gated_failing");
    assert!(results[0].is_error);
    assert_eq!(results[0].truncated, expect_truncated);
    assert_eq!(results[0].output, expected_output);

    let completed = completed
        .recv()
        .now_or_never()
        .expect("completion event")
        .expect("completion envelope");
    assert_eq!(completed.payload.result, results[0]);

    let recorded = recorded
        .lock()
        .unwrap()
        .clone()
        .expect("on-error hook payload");
    assert_eq!(recorded.call_id, results[0].call_id);
    assert_eq!(recorded.tool_name, results[0].name);
    assert_eq!(recorded.error, results[0].output);

    run.stop().await;
}

fn after_hook_failure() -> CoreError {
    CoreError::External {
        extension: "tool-runtime-test".to_string(),
        message: "A".repeat(1_000),
    }
}

fn gate_and_fail_after_execute<'a>(
    scope: &'a Scope,
    _payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(started) = scope.get_inherited(&AFTER_GATE_STARTED)? {
            started.notify_one();
        }
        if let Some(release) = scope.get_inherited(&AFTER_GATE_RELEASE)? {
            release.notified().await;
        }
        Err(after_hook_failure())
    })
}

async fn run_post_capture_after_hook_error(
    initial_cap: usize,
    reloaded_cap: usize,
    expect_truncated: bool,
) {
    let temp = TempDir::new().expect("temp dir");
    let workspace_root = workspace(&temp, "workspace");

    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &workspace_root,
        json!({ "max_output_chars": initial_cap }),
    )));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    register_tool(&root, Arc::new(EchoTool::new("after_fail"))).expect("after-hook tool");

    let recorded = Arc::new(Mutex::new(None));
    root.set_local(&RECORDED_TOOL_ERROR, Arc::clone(&recorded));
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, record_tool_error)
        .expect("error hook registration");

    let after_started = Arc::new(Notify::new());
    let after_release = Arc::new(Notify::new());
    root.set_local(&AFTER_GATE_STARTED, Arc::clone(&after_started));
    root.set_local(&AFTER_GATE_RELEASE, Arc::clone(&after_release));
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, gate_and_fail_after_execute)
        .expect("after hook registration");

    let mut run = PinnedRun::start(&extension, &root, &authority);
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("completion subscription");

    let task_caller = caller.clone();
    let batch = tokio::spawn(async move {
        execute(
            &task_caller,
            vec![call("after-hook-failure", "after_fail", json!({}))],
        )
        .await
    });
    after_started.notified().await;

    run.reload(config_document(section_with(
        &workspace_root,
        json!({ "max_output_chars": reloaded_cap }),
    )))
    .await;
    assert_eq!(workspace_policy(&root).max_output_chars, reloaded_cap);
    after_release.notify_one();

    let results = batch.await.expect("in-flight batch");
    assert_eq!(results.len(), 1);
    let expected = format!(
        "tool.after_execute hook failed: {}",
        after_hook_failure()
    );
    let expected_output = if expect_truncated {
        expected[..initial_cap].to_string()
    } else {
        expected.clone()
    };
    assert_eq!(results[0].call_id, "after-hook-failure");
    assert_eq!(results[0].name, "after_fail");
    assert!(results[0].is_error);
    assert_eq!(results[0].truncated, expect_truncated);
    assert_eq!(results[0].output, expected_output);

    let completed = completed
        .recv()
        .now_or_never()
        .expect("completion event")
        .expect("completion envelope");
    assert_eq!(completed.payload.result, results[0]);

    let recorded = recorded
        .lock()
        .unwrap()
        .clone()
        .expect("on-error hook payload");
    assert_eq!(recorded.call_id, results[0].call_id);
    assert_eq!(recorded.tool_name, results[0].name);
    assert_eq!(recorded.error, results[0].output);

    run.stop().await;
}

#[tokio::test]
async fn post_capture_tool_error_keeps_original_cap_across_widening_reload() {
    run_post_capture_tool_error(256, 4_096, true).await;
}

#[tokio::test]
async fn post_capture_tool_error_keeps_original_cap_across_narrowing_reload() {
    run_post_capture_tool_error(4_096, 256, false).await;
}

#[tokio::test]
async fn post_capture_after_hook_error_keeps_original_cap_across_narrowing_reload() {
    run_post_capture_after_hook_error(4_096, 256, false).await;
}

#[tokio::test]
async fn partial_reload_with_pending_unrelated_field_applies_hot_tool_flags() {
    let temp = TempDir::new().expect("temp dir");
    let workspace_root = workspace(&temp, "workspace");

    let mut initial = config_document(section_with(
        &workspace_root,
        json!({ "shell": { "enabled": false } }),
    ));
    initial.insert(
        "unrelated".to_string(),
        json!({ "restart_field": "startup" }),
    );
    let (root, authority) = Scope::new_root_with_config_source(initial);

    let restart_path =
        ConfigPath::new(["unrelated", "restart_field"]).expect("restart-required path");
    root.config_store()
        .declare_restart_required(restart_path.clone())
        .expect("declare restart-required path");

    register_spawner(&root, Arc::new(SpawnerMock::default()));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");

    let old_group = vec![
        "edit".to_string(),
        "read".to_string(),
        "resume_subagent".to_string(),
        "spawn_subagent".to_string(),
        "write".to_string(),
    ];
    assert_eq!(registered_builtins(&registry), old_group);

    let mut run = PinnedRun::start(&extension, &root, &authority);

    let mut desired = config_document(section_with(
        &workspace_root,
        json!({
            "enable_builtin_fs": false,
            "shell": { "enabled": true },
            "enable_builtin_subagent_tool": false
        }),
    ));
    desired.insert(
        "unrelated".to_string(),
        json!({ "restart_field": "changed" }),
    );
    let outcome: ConfigReloadOutcome = authority
        .propose_reload(&root, desired)
        .await
        .expect("partial reload");
    run.drive();
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.pending_paths, vec![restart_path]);

    // The unrelated restart-required value stays at its active value while the hot tool flags
    // from the same candidate take effect.
    let snapshot = root.config();
    assert_eq!(
        snapshot.raw_section("unrelated"),
        Some(&json!({ "restart_field": "startup" }))
    );
    assert_eq!(
        registered_builtins(&registry),
        vec!["shell".to_string()]
    );
    assert!(registry.get("write").is_none());
    assert!(registry.get("spawn_subagent").is_none());

    run.stop().await;
}

#[derive(Default)]
struct Observations {
    lists: Vec<Vec<String>>,
    definitions: Vec<Vec<String>>,
}

fn observed(observations: &Arc<Mutex<Observations>>, expected: &[String]) -> bool {
    let observations = observations.lock().unwrap();
    observations.lists.iter().any(|list| list == expected)
        && observations
            .definitions
            .iter()
            .any(|definitions| definitions == expected)
}

#[tokio::test]
async fn concurrent_readers_observe_complete_old_or_new_visibility_groups() {
    let temp = TempDir::new().expect("temp dir");
    let workspace_root = workspace(&temp, "workspace");

    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &workspace_root,
        json!({ "shell": { "enabled": false } }),
    )));
    register_spawner(&root, Arc::new(SpawnerMock::default()));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");

    let old_group = vec![
        "edit".to_string(),
        "read".to_string(),
        "resume_subagent".to_string(),
        "spawn_subagent".to_string(),
        "write".to_string(),
    ];
    let new_group = vec!["shell".to_string()];
    assert_eq!(registered_builtins(&registry), old_group);

    let mut run = PinnedRun::start(&extension, &root, &authority);

    let reader_count = 4;
    let start_gate = Arc::new(Barrier::new(reader_count + 1));
    let old_sampled = Arc::new(Barrier::new(reader_count + 1));
    let resume = Arc::new(Barrier::new(reader_count + 1));
    let observations = Arc::new(Mutex::new(Observations::default()));
    let mut readers = Vec::with_capacity(reader_count);

    for _ in 0..reader_count {
        let registry = Arc::clone(&registry);
        let start_gate = Arc::clone(&start_gate);
        let old_sampled = Arc::clone(&old_sampled);
        let resume = Arc::clone(&resume);
        let observations = Arc::clone(&observations);
        readers.push(tokio::spawn(async move {
            start_gate.wait().await;
            {
                let list = registered_builtins(&registry);
                let definitions = visible_builtin_definitions(&registry);
                let mut observed = observations.lock().unwrap();
                observed.lists.push(list);
                observed.definitions.push(definitions);
            }
            old_sampled.wait().await;
            resume.wait().await;
            {
                let list = registered_builtins(&registry);
                let definitions = visible_builtin_definitions(&registry);
                let mut observed = observations.lock().unwrap();
                observed.lists.push(list);
                observed.definitions.push(definitions);
            }
        }));
    }

    start_gate.wait().await;
    old_sampled.wait().await;
    assert!(observed(&observations, &old_group));
    {
        let observations = observations.lock().unwrap();
        assert_eq!(observations.lists.len(), reader_count);
        for list in &observations.lists {
            assert_eq!(list, &old_group);
        }
        for definitions in &observations.definitions {
            assert_eq!(definitions, &old_group);
        }
    }

    run.reload(config_document(section_with(
        &workspace_root,
        json!({
            "enable_builtin_fs": false,
            "shell": { "enabled": true },
            "enable_builtin_subagent_tool": false
        }),
    )))
    .await;

    // The reload handler's single `set_visibility_batch` commit is the only transition.
    assert!(registry.get("shell").is_some() && registry.get("read").is_none());

    resume.wait().await;
    for reader in readers {
        reader.await.expect("reader task");
    }

    {
        let observations = observations.lock().unwrap();
        assert_eq!(
            observations.lists.iter().filter(|list| *list == &old_group).count(),
            reader_count
        );
        assert_eq!(
            observations.lists.iter().filter(|list| *list == &new_group).count(),
            reader_count
        );
        assert_eq!(
            observations
                .definitions
                .iter()
                .filter(|definitions| *definitions == &old_group)
                .count(),
            reader_count
        );
        assert_eq!(
            observations
                .definitions
                .iter()
                .filter(|definitions| *definitions == &new_group)
                .count(),
            reader_count
        );
        for list in &observations.lists {
            assert!(
                list == &old_group || list == &new_group,
                "partially applied list: {list:?}"
            );
        }
        for definitions in &observations.definitions {
            assert!(
                definitions == &old_group || definitions == &new_group,
                "partially applied definitions: {definitions:?}"
            );
        }
    }

    run.stop().await;
}
