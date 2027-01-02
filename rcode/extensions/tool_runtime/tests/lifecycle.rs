//! `TOOL-ACC-01` / `TOOL-ACC-05`: extension lifecycle, registry contents, shell policy, subagent
//! bridging, short-circuit hooks, and hot-reload policy updates.
//!
//! CTR-INV-07: isolated scopes, mock spawner, unique temp dirs, and no global state.

mod common;

use common::{
    call, caller, caller_with_allowed, config_document, execute, init, register_tool,
    section, section_with, workspace_policy, EchoTool, LongOutputTool, PinnedRun, SpawnerMock,
};
use rcode_core::{BoxFuture, ConfigDocument, CoreResult, HookOutcome, Scope};
use rcode_protocol::{
    hooks, ContextMode, SubagentSpawner, ToolCallResult, ToolExecuteHookPayload, ToolExecutor,
    ToolRegistry, ToolResultHookPayload,
};
use serde_json::json;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tempfile::TempDir;

#[test]
fn factory_identity_and_ordering_match_contract() {
    let extension = rcode_tool_runtime::create_extension().expect("factory");
    assert_eq!(extension.name(), "tool_runtime");
    assert!(extension.depends_on().is_empty());
    assert_eq!(extension.after().len(), 1);
    assert_eq!(extension.after()[0], "config_loader");
}

#[tokio::test]
async fn init_defers_policy_and_callable_tools_until_post_init() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    let extension = common::init_only(&root).await;
    assert!(root
        .get_inherited(&rcode_protocol::keys::WORKSPACE_POLICY)
        .expect("policy state")
        .is_none());

    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    assert!(registry.list().is_empty());
    for name in [
        "bgtask_get",
        "bgtask_list",
        "bgtask_stop",
        "bgtask_wait",
        "dynamic_tool",
        "edit",
        "read",
        "resume_subagent",
        "shell",
        "spawn_custom_subagent",
        "spawn_subagent",
        "write",
    ] {
        assert!(registry.is_reserved(name), "{name} must be reserved during init");
        assert!(!registry.is_registered(name), "{name} must not be bound during init");
    }
    assert!(root.require_service::<dyn ToolExecutor>().is_ok());

    common::post_init(&extension, &root).await;
    let installed = workspace_policy(&root);
    assert!(installed.ancestor_roots.is_empty());
    assert_eq!(installed.workspace_root, workspace);
    assert_eq!(installed.default_timeout_ms, 5_000);
    assert_eq!(installed.max_output_chars, 4_096);
    assert_eq!(installed.shell, rcode_protocol::ShellPolicy::default());
    assert_eq!(installed.files, rcode_protocol::FilePolicy::default());
    assert_eq!(
        registry.list(),
        vec![
            "bgtask_get".to_string(),
            "bgtask_list".to_string(),
            "bgtask_stop".to_string(),
            "bgtask_wait".to_string(),
            "dynamic_tool".to_string(),
            "edit".to_string(),
            "read".to_string(),
            "shell".to_string(),
            "write".to_string()
        ]
    );
    assert!(registry.is_reserved("spawn_subagent"));
    assert!(!registry.is_registered("spawn_subagent"));
    assert!(registry.get("spawn_subagent").is_none());
    assert!(registry.is_reserved("resume_subagent"));
    assert!(!registry.is_registered("resume_subagent"));
    assert!(registry.get("resume_subagent").is_none());
}

#[tokio::test]
async fn absent_section_uses_fallback_defaults() {
    let shell = rcode_tool_runtime::ShellConfig::default();
    assert!(shell.enabled);
    assert_eq!(shell.backend, "managed");
    assert!(shell.native_executable.is_none());
    assert!(shell.load_profile && shell.load_bashrc);
    assert_eq!(shell.default_action, rcode_protocol::ShellAction::Ask);
    assert!(shell.execute_policy.is_empty());
    let root = Scope::new_root(ConfigDocument::new());
    let _extension = init(&root).await;

    let policy = workspace_policy(&root);
    assert!(policy.ancestor_roots.is_empty());
    assert_eq!(policy.workspace_root, std::path::PathBuf::from("."));
    assert_eq!(policy.default_timeout_ms, 1_800_000);
    assert_eq!(policy.max_output_chars, 64 * 1024);
    assert_eq!(policy.shell, rcode_protocol::ShellPolicy::default());

    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    assert_eq!(
        registry.list(),
        vec![
            "bgtask_get".to_string(),
            "bgtask_list".to_string(),
            "bgtask_stop".to_string(),
            "bgtask_wait".to_string(),
            "dynamic_tool".to_string(),
            "edit".to_string(),
            "read".to_string(),
            "shell".to_string(),
            "write".to_string()
        ]
    );
    assert!(registry.is_reserved("spawn_subagent"));
    assert!(!registry.is_registered("spawn_subagent"));
}

#[tokio::test]
async fn partial_section_fills_defaults_and_rejects_unknown_keys() {
    let root = Scope::new_root(config_document(json!({
        "shell": { "enabled": false },
        "bgtask_auto_after_ms": "2s",
    })));
    let _extension = init(&root).await;

    let policy = workspace_policy(&root);
    assert_eq!(policy.workspace_root, std::path::PathBuf::from("."));
    assert_eq!(policy.default_timeout_ms, 1_800_000);
    assert_eq!(policy.max_output_chars, 64 * 1024);
    assert_eq!(policy.shell, rcode_protocol::ShellPolicy::default());
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    assert_eq!(
        registry.list(),
        vec![
            "bgtask_get".to_string(),
            "bgtask_list".to_string(),
            "bgtask_stop".to_string(),
            "bgtask_wait".to_string(),
            "dynamic_tool".to_string(),
            "edit".to_string(),
            "read".to_string(),
            "write".to_string()
        ]
    );

    let unknown_root = Scope::new_root(config_document(json!({
        "enable_builtin_fs": false,
        "unexpected": true,
    })));
    let extension = rcode_tool_runtime::create_extension().expect("factory");
    extension
        .init(&unknown_root)
        .await
        .expect("init installs stable services");
    match common::validate_startup(&unknown_root)
        .await
        .expect_err("unknown keys must reject startup")
    {
        rcode_core::CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "tool_runtime");
            assert_eq!(reason.field(), "");
            assert_eq!(reason.code(), "unknown_field");
            assert!(!reason.to_string().contains("unexpected"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert!(unknown_root
        .get_inherited(&rcode_protocol::keys::WORKSPACE_POLICY)
        .expect("policy state")
        .is_none());
    let registry = unknown_root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    assert!(registry.is_reserved("read"));
    assert!(!registry.is_registered("read"));

    let null_root = Scope::new_root(config_document(serde_json::Value::Null));
    let extension = rcode_tool_runtime::create_extension().expect("factory");
    extension
        .init(&null_root)
        .await
        .expect("init installs stable services");
    match common::validate_startup(&null_root)
        .await
        .expect_err("null section must reject startup")
    {
        rcode_core::CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "tool_runtime");
            assert_eq!(reason.field(), "");
            assert_eq!(reason.code(), "invalid_type");
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[tokio::test]
async fn invalid_startup_configuration_is_rejected_before_activation() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({ "max_parallel_calls": 0 }),
    )));
    let extension = rcode_tool_runtime::create_extension().expect("factory");
    extension
        .init(&root)
        .await
        .expect("init installs stable services before validation");
    let error = common::validate_startup(&root)
        .await
        .expect_err("invalid configuration rejects startup");
    match error {
        rcode_core::CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "tool_runtime");
            assert_eq!(reason.field(), "max_parallel_calls");
            assert_eq!(reason.code(), "range");
            assert!(!reason.to_string().contains('0'));
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert!(root
        .get_inherited(&rcode_protocol::keys::WORKSPACE_POLICY)
        .expect("policy state")
        .is_none());

    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    assert!(registry.is_reserved("read"));
    assert!(!registry.is_registered("read"));
    assert!(root.require_service::<dyn ToolExecutor>().is_ok());
}

#[tokio::test]
async fn builtin_tool_groups_can_be_disabled() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({
            "enable_builtin_fs": false,
            "shell": { "enabled": false },
            "enable_builtin_subagent_tool": false
        }),
    )));
    let _extension = init(&root).await;

    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    assert_eq!(
        registry.list(),
        vec![
            "bgtask_get".to_string(),
            "bgtask_list".to_string(),
            "bgtask_stop".to_string(),
            "bgtask_wait".to_string(),
            "dynamic_tool".to_string()
        ],
        "management built-ins remain available while configurable groups are disabled"
    );
    assert!(registry.get("read").is_none());
    assert!(registry.get("shell").is_none());
    assert!(registry.get("spawn_subagent").is_none());
    assert!(root.require_service::<dyn ToolExecutor>().is_ok());
}

#[tokio::test]
async fn registry_shares_custom_tools_and_rejects_duplicates() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("custom tool registration");
    let _extension = init(&root).await;

    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    assert!(registry.get("echo").is_some());
    assert!(registry.get("read").is_some());
    assert!(registry.register(Arc::new(EchoTool::new("read"))).is_err());
    assert!(register_tool(&root, Arc::new(EchoTool::new("echo"))).is_err());
}

#[tokio::test]
async fn allowed_tools_filters_calls_without_aborting_siblings() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("custom tool registration");
    let _extension = init(&root).await;

    let caller = caller_with_allowed(&root, Some(vec!["echo".to_string()]));
    let results = execute(
        &caller,
        vec![
            call("1", "read", json!({ "path": "file.txt" })),
            call("2", "echo", json!({ "tag": "ok" })),
            call("3", "missing_tool", json!({})),
        ],
    )
    .await;

    assert_eq!(results.len(), 3);
    assert!(results[0].is_error);
    assert!(results[0].output.contains("not allowed"));
    assert!(!results[1].is_error);
    assert_eq!(results[1].output, "echo:ok");
    assert!(results[2].is_error);
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn spawn_subagent_bridge_passes_the_caller_scope() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    let spawner = Arc::new(SpawnerMock::default());
    let service: Arc<dyn SubagentSpawner> = spawner.clone();
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;

    let caller = caller(&root);
    let results = execute(
        &caller,
        vec![call(
            "1",
            "spawn_subagent",
            json!({
                "role": "general",
                "task": "inspect the workspace",
                "context_mode": "shared_workspace",
                "allowed_tools": ["read"],
                "name": "helper"
            }),
        )],
    )
    .await;

    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(!results[0].truncated);
    assert_eq!(
        results[0].output,
        "child agent id: child-1\nsubagent status: completed\nsubagent output"
    );

    let parent_id = spawner
        .parent_scope
        .lock()
        .unwrap()
        .expect("recorded parent scope");
    let parent_lineage = spawner
        .parent_lineage
        .lock()
        .unwrap()
        .clone()
        .expect("recorded parent lineage");
    assert_ne!(parent_id, caller.id());
    assert_eq!(parent_lineage.last(), Some(&parent_id));
    assert!(parent_lineage.contains(&caller.id()));
    let spec = spawner
        .last_spec
        .lock()
        .unwrap()
        .clone()
        .expect("recorded subagent spec");
    assert_eq!(spec.task, "inspect the workspace");
    assert_eq!(spec.context_mode, ContextMode::SharedWorkspace);
    assert_eq!(spec.allowed_tools, Some(vec!["read".to_string()]));
    assert_eq!(spec.name, "helper");
    assert_eq!(
        *spawner.last_launch_kind.lock().unwrap(),
        Some("builtin")
    );
}

fn short_circuit_with_result<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.short_circuit_result = Some(ToolCallResult {
            call_id: payload.call.id.clone(),
            name: payload.call.name.clone(),
            output: "blocked by hook".to_string(),
            is_error: true,
            truncated: false,
            images: Vec::new(),
        });
        Ok(HookOutcome::ShortCircuit)
    })
}

fn short_circuit_without_result<'a>(
    _scope: &'a Scope,
    _payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move { Ok(HookOutcome::ShortCircuit) })
}

fn rewrite_after_execute<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.result.output.push_str(":after");
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn after_execute_hook_rewrites_the_returned_result() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(EchoTool::new("echo"))).expect("custom tool registration");
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, rewrite_after_execute)
        .expect("after_execute hook registration");
    let _extension = init(&root).await;

    let caller = caller(&root);
    let results = execute(&caller, vec![call("1", "echo", json!({ "tag": "value" }))]).await;

    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "echo:value:after");
}

#[tokio::test]
async fn before_execute_short_circuit_uses_hook_result() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("custom tool registration");
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, short_circuit_with_result)
        .expect("hook registration");
    let _extension = init(&root).await;

    let caller = caller(&root);
    let results = execute(&caller, vec![call("1", "echo", json!({}))]).await;

    assert!(results[0].is_error);
    assert_eq!(results[0].output, "blocked by hook");
    assert_eq!(results[0].call_id, "1");
    assert_eq!(results[0].name, "echo");
    assert_eq!(echo.executions.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn before_execute_short_circuit_without_result_denies_by_default() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("custom tool registration");
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, short_circuit_without_result)
        .expect("hook registration");
    let _extension = init(&root).await;

    let caller = caller(&root);
    let results = execute(&caller, vec![call("1", "echo", json!({}))]).await;

    assert!(results[0].is_error);
    assert!(results[0].output.contains("denied"));
    assert_eq!(echo.executions.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn hot_reload_updates_policy_and_rejects_invalid_candidates() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &workspace,
        json!({ "max_output_chars": 4_096 }),
    )));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    register_tool(&root, Arc::new(LongOutputTool)).expect("long output tool");
    let caller = caller(&root);

    let before = execute(
        &caller,
        vec![call("1", "long_output", json!({ "size": 1_000 }))],
    )
    .await;
    assert!(!before[0].is_error, "{}", before[0].output);
    assert!(!before[0].truncated);
    assert_eq!(before[0].output.len(), 1_000);

    let mut run = PinnedRun::start(&extension, &root, &authority);

    let invalid = config_document(section_with(
        &workspace,
        json!({ "default_timeout_ms": 10 }),
    ));
    match authority
        .propose_reload(&root, invalid)
        .await
        .expect_err("invalid timeout must reject reload")
    {
        rcode_core::CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "tool_runtime");
            assert_eq!(reason.field(), "default_timeout_ms");
            assert_eq!(reason.code(), "range");
            assert!(!reason.to_string().contains("10"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert_eq!(workspace_policy(&root).max_output_chars, 4_096);

    let valid = config_document(section_with(
        &workspace,
        json!({ "max_output_chars": 256 }),
    ));
    run.reload(valid).await;
    assert_eq!(workspace_policy(&root).max_output_chars, 256);

    let after = execute(
        &caller,
        vec![call("2", "long_output", json!({ "size": 1_000 }))],
    )
    .await;
    assert_eq!(after[0].output.len(), 256);
    assert!(after[0].truncated);

    run.stop().await;
}

#[tokio::test]
async fn default_read_chars_hot_reload_zero_count_strings_and_rejections() {
    assert_eq!(
        rcode_tool_runtime::ToolRuntimeConfig::default().default_read_chars,
        8_000
    );
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let content: String = (0..100)
        .map(|line| format!("L{line:03}-{}\n", "x".repeat(135)))
        .collect();
    assert_eq!(content.chars().count(), 14_100);
    std::fs::write(workspace.join("big.txt"), &content).expect("write fixture");

    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &workspace,
        json!({ "max_output_chars": 30_000 }),
    )));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    let definition = root
        .require_service::<ToolRegistry>()
        .expect("registry")
        .get("read")
        .expect("read tool")
        .definition();
    assert!(
        definition.parameters.iter().all(|p| p.name != "default_read_chars"),
        "default_read_chars must never be injected into model parameters"
    );

    let caller = caller(&root);
    async fn read_big(caller: &Scope) -> Vec<rcode_protocol::ToolCallResult> {
        execute(caller, vec![call("r", "read", json!({ "path": "big.txt" }))]).await
    }
    let initial = read_big(&caller).await;
    assert!(!initial[0].is_error, "{}", initial[0].output);
    assert!(initial[0].truncated);
    let prefix_8000: String = content.chars().take(8_000).collect();
    assert!(initial[0].output.starts_with(&prefix_8000));
    assert!(!initial[0].output.contains("L071-"));

    let policy_before = serde_json::to_value(workspace_policy(&root)).expect("policy json");
    assert!(policy_before.get("default_read_chars").is_none());

    let mut run = PinnedRun::start(&extension, &root, &authority);
    for invalid in [
        json!(-1),
        json!(null),
        json!("8KiB"),
        json!("8000"),
        json!("+8k"),
        json!("1e3k"),
        json!("0.0001k"),
        json!("18446744073709551616k"),
    ] {
        let candidate = config_document(section_with(
            &workspace,
            json!({ "max_output_chars": 30_000, "default_read_chars": invalid }),
        ));
        let error = authority
            .propose_reload(&root, candidate)
            .await
            .expect_err("invalid default_read_chars must reject before commit");
        let rcode_core::CoreError::ConfigReloadRejected { reason } = &error else {
            panic!("expected ConfigReloadRejected, got {error:?}");
        };
        assert_eq!(reason.field(), "default_read_chars");
        assert!(!reason.to_string().contains("8KiB"));
        assert!(!reason.to_string().contains("18446744073709551616"));
    }

    let after_rejected = read_big(&caller).await;
    assert!(after_rejected[0].output.starts_with(&prefix_8000));

    run.reload(config_document(section_with(
        &workspace,
        json!({ "max_output_chars": 30_000, "default_read_chars": "12k" }),
    )))
    .await;
    let twelve_k = read_big(&caller).await;
    assert!(twelve_k[0].output.starts_with(&content.chars().take(12_000).collect::<String>()));
    assert!(twelve_k[0].output.contains("L071-"));
    assert!(!twelve_k[0].output.contains("L099-"));

    run.reload(config_document(section_with(
        &workspace,
        json!({ "max_output_chars": 30_000, "default_read_chars": 0 }),
    )))
    .await;
    let unlimited_default = read_big(&caller).await;
    assert!(unlimited_default[0].output.contains("L099-"));
    assert!(!unlimited_default[0].truncated, "{}", unlimited_default[0].output);
    assert!(!unlimited_default[0].output.contains("14100 characters"));
    let policy_after = serde_json::to_value(workspace_policy(&root)).expect("policy json");
    assert!(policy_after.get("default_read_chars").is_none());
    assert_eq!(policy_after["max_output_chars"], json!(30_000));

    let explicit = execute(
        &caller,
        vec![call("e", "read", json!({ "path": "big.txt", "start_char": 13000, "end_char": 13050 }))],
    )
    .await;
    let expected_slice: String = content.chars().skip(12_999).take(51).collect();
    assert!(explicit[0].output.starts_with(&expected_slice));

    run.stop().await;
}

struct HookCaptureState {
    started_tx: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    gate: tokio::sync::Notify,
    nested_out: std::sync::Mutex<String>,
    policy: rcode_protocol::WorkspacePolicy,
    read_tool: Arc<dyn rcode_protocol::Tool>,
}

const HOOK_CAPTURE_STATE: rcode_core::StateKey<Arc<HookCaptureState>> =
    rcode_core::StateKey::new("test.lifecycle.default_read_hook_state");

fn nested_direct_read_hook<'a>(
    scope: &'a Scope,
    _payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let state = scope
            .get_local::<Arc<HookCaptureState>>(&HOOK_CAPTURE_STATE)
            .expect("hook state key")
            .expect("hook state installed");
        if let Some(tx) = state.started_tx.lock().unwrap().take() {
            let _ = tx.send(());
        }
        state.gate.notified().await;
        let serde_json::Value::Object(args) = json!({ "path": "big.txt" }) else {
            unreachable!()
        };
        let direct = state
            .read_tool
            .execute(scope, &state.policy, args)
            .await
            .expect("nested direct Tool::execute succeeds");
        *state.nested_out.lock().unwrap() = direct;
        Ok(HookOutcome::Continue)
    })
}

struct InlineForegroundOwner;

#[async_trait::async_trait]
impl rcode_protocol::BgTaskOwner for InlineForegroundOwner {
    fn delay(&self, duration: std::time::Duration) -> rcode_protocol::BgTaskDelay {
        Box::pin(tokio::time::sleep(duration))
    }
    fn admit(
        &self,
        _: &Scope,
        _: &rcode_protocol::BgTaskInvocation,
    ) -> CoreResult<rcode_protocol::BgTaskAdmission> {
        Err(rcode_core::CoreError::External {
            extension: "test-owner".to_string(),
            message: "admission not used for foreground".to_string(),
        })
    }
    fn abandon_pending(&self, _: &rcode_protocol::BgTaskAdmission) {}
    fn transfer(
        &self,
        _: rcode_protocol::BgTaskAdmission,
        _: rcode_protocol::BgTaskInvocation,
        _: rcode_protocol::BgTaskWork,
    ) -> CoreResult<rcode_protocol::BgTaskAck> {
        Err(rcode_core::CoreError::External {
            extension: "test-owner".to_string(),
            message: "transfer not used".to_string(),
        })
    }
    async fn state(
        &self,
        _: &Scope,
        _: &rcode_protocol::BgTaskId,
    ) -> CoreResult<Option<rcode_protocol::BgTaskStatus>> {
        Ok(None)
    }
    async fn list(
        &self,
        _: &Scope,
    ) -> CoreResult<Vec<rcode_protocol::BgTaskSummary>> {
        Ok(Vec::new())
    }
    async fn get(
        &self,
        _: &Scope,
        _: &rcode_protocol::BgTaskId,
    ) -> CoreResult<Option<rcode_protocol::BgTaskSnapshot>> {
        Ok(None)
    }
    async fn stop(
        &self,
        _: &Scope,
        _: &rcode_protocol::BgTaskId,
    ) -> CoreResult<Option<rcode_protocol::BgTaskStopOutcome>> {
        Ok(None)
    }
    async fn wait(
        &self,
        _: &Scope,
        _: rcode_protocol::BgTaskWaitRequest,
    ) -> CoreResult<rcode_protocol::BgTaskWaitOutcome> {
        Ok(rcode_protocol::BgTaskWaitOutcome {
            matched: false,
            timed_out: false,
            tasks: Vec::new(),
        })
    }
}

#[tokio::test]
async fn default_read_chars_pin_is_scoped_to_builtin_read_for_foreground_and_managed() {
    let content: String = (0..100)
        .map(|line| format!("L{line:03}-{}\n", "x".repeat(135)))
        .collect();
    let prefix_12000: String = content.chars().take(12_000).collect();

    for managed in [false, true] {
        let temp = TempDir::new().expect("temp dir");
        let workspace = temp.path().join("workspace");
        std::fs::create_dir(&workspace).expect("workspace dir");
        std::fs::write(workspace.join("big.txt"), &content).expect("write fixture");

        let (root, authority) =
            Scope::new_root_with_config_source(config_document(section_with(
                &workspace,
                json!({ "max_output_chars": 30_000, "default_read_chars": 12_000 }),
            )));
        let extension = init(&root).await;
        root.config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        let read_tool = root
            .require_service::<ToolRegistry>()
            .expect("registry")
            .get("read")
            .expect("read tool");

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let state = Arc::new(HookCaptureState {
            started_tx: std::sync::Mutex::new(Some(started_tx)),
            gate: tokio::sync::Notify::new(),
            nested_out: std::sync::Mutex::new(String::new()),
            policy: workspace_policy(&root),
            read_tool,
        });
        let caller_scope = caller(&root);
        if managed {
            let owner: Arc<dyn rcode_protocol::BgTaskOwner> =
                Arc::new(InlineForegroundOwner);
            caller_scope
                .register_service::<dyn rcode_protocol::BgTaskOwner>(owner)
                .expect("owner service");
        }
        caller_scope
            .set_local(&HOOK_CAPTURE_STATE, Arc::clone(&state));
        root.hooks()
            .register(&hooks::TOOL_BEFORE_EXECUTE, 0, nested_direct_read_hook)
            .expect("before hook");

        let mut run = PinnedRun::start(&extension, &root, &authority);
        let task_caller = caller_scope;
        let outer_task = tokio::spawn(async move {
            let args = json!({ "path": "big.txt", "bgtask": { "mode": "foreground" } });
            execute(&task_caller, vec![call("outer", "read", args)]).await
        });
        started_rx.await.expect("outer read entered before hook");

        run.reload(config_document(section_with(
            &workspace,
            json!({ "max_output_chars": 30_000, "default_read_chars": 0 }),
        )))
        .await;
        state.gate.notify_one();

        let outer = outer_task.await.expect("outer task joined");
        assert!(!outer[0].is_error, "{}", outer[0].output);
        assert!(
            outer[0].output.starts_with(&prefix_12000),
            "managed={managed} outer must keep admission-captured 12000: {}",
            outer[0].output.len()
        );
        assert!(
            !outer[0].output.contains("L099-"),
            "managed={managed} outer must not see reloaded 0"
        );
        let nested = state.nested_out.lock().unwrap().clone();
        assert!(
            nested.contains("L099-"),
            "managed={managed} nested direct Tool::execute inside hook must sample live 0 independently: {}",
            nested.len()
        );

        run.stop().await;
    }
}

#[tokio::test]
async fn hot_reload_widens_and_narrows_workspace_root() {
    let temp = TempDir::new().expect("temp dir");
    let outer = temp.path().join("outer");
    let inner = outer.join("inner");
    std::fs::create_dir_all(&inner).expect("workspace dirs");
    std::fs::write(outer.join("wide.txt"), "wide").expect("fixture file");

    let (root, authority) =
        Scope::new_root_with_config_source(config_document(section(&inner)));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    let mut run = PinnedRun::start(&extension, &root, &authority);
    let caller = caller(&root);
    let target = outer.join("wide.txt").to_string_lossy().into_owned();

    let outside = execute(
        &caller,
        vec![call("1", "read", json!({ "path": target.clone() }))],
    )
    .await;
    assert!(outside[0].is_error, "{}", outside[0].output);
    assert!(
        outside[0].output.contains("file operation approval unavailable"),
        "{}",
        outside[0].output
    );

    run.reload(config_document(section(&outer))).await;
    assert_eq!(workspace_policy(&root).workspace_root, outer);
    let widened = execute(
        &caller,
        vec![call("2", "read", json!({ "path": target.clone() }))],
    )
    .await;
    assert!(!widened[0].is_error, "{}", widened[0].output);
    assert_eq!(widened[0].output, "wide");

    run.reload(config_document(section(&inner))).await;
    assert_eq!(workspace_policy(&root).workspace_root, inner);
    let narrowed = execute(
        &caller,
        vec![call("3", "read", json!({ "path": target }))],
    )
    .await;
    assert!(narrowed[0].is_error, "{}", narrowed[0].output);
    assert!(
        narrowed[0].output.contains("file operation approval unavailable"),
        "{}",
        narrowed[0].output
    );

    run.stop().await;
}

#[tokio::test]
async fn edit_mode_and_rules_reload_without_restart_and_reject_invalid_rules() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let (root, authority) = Scope::new_root_with_config_source(config_document(section(&workspace)));
    let _extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");

    let changed = config_document(section_with(
        &workspace,
        json!({
            "edit_mode": "hashline",
            "edit_rules": [{ "mode": "replace", "agent": "main" }]
        }),
    ));
    let outcome = authority
        .propose_reload(&root, changed)
        .await
        .expect("edit session fields reload without a restart");
    assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Applied);
    assert!(outcome.pending_paths.is_empty());
    let snapshot = root.config();
    let section = snapshot
        .raw_section("tool_runtime")
        .expect("tool_runtime section");
    assert_eq!(section.get("edit_mode"), Some(&json!("hashline")));
    assert_eq!(
        section.get("edit_rules"),
        Some(&json!([{ "mode": "replace", "agent": "main" }]))
    );

    let policy_before = workspace_policy(&root);
    let invalid = config_document(section_with(
        &workspace,
        json!({
            "edit_mode": "patch",
            "edit_rules": [{ "mode": "sloppy", "agent": "other" }]
        }),
    ));
    match authority
        .propose_reload(&root, invalid)
        .await
        .expect_err("invalid edit rules reject the candidate")
    {
        rcode_core::CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "tool_runtime");
            assert_eq!(reason.field(), "edit_rules");
            assert_eq!(reason.code(), "invalid_value");
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert_eq!(workspace_policy(&root), policy_before);
    let snapshot = root.config();
    assert_eq!(
        snapshot
            .raw_section("tool_runtime")
            .and_then(|section| section.get("edit_mode")),
        Some(&json!("hashline"))
    );
}

#[tokio::test]
async fn hot_reload_updates_shell_policy() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, authority) =
        Scope::new_root_with_config_source(config_document(section(&workspace)));
    let extension = init(&root).await;
    root.config_store().freeze_startup().expect("freeze configuration");
    let mut run = PinnedRun::start(&extension, &root, &authority);
    assert_eq!(workspace_policy(&root).shell, rcode_protocol::ShellPolicy::default());
    run.reload(config_document(section_with(&workspace, json!({
        "shell": {
            "load_profile": false,
            "default_action": "deny",
            "execute_policy": [{"kind": "builtin", "target": "echo", "action": "deny"}]
        }
    })))).await;
    let shell = workspace_policy(&root).shell;
    assert!(!shell.load_profile);
    assert_eq!(shell.default_action, rcode_protocol::ShellAction::Deny);
    assert_eq!(shell.execute_policy.len(), 1);
    run.reload(config_document(section(&workspace))).await;
    assert_eq!(workspace_policy(&root).shell, rcode_protocol::ShellPolicy::default());
    run.stop().await;
}
