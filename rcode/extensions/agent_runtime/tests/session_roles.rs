//! `AGT-API-02`, `AGT-API-03`, `AGT-API-05`, `AGT-ACC-15`, `AGT-ACC-16`: main-role
//! creation, discovery, frozen permissions, reload/reset, and attach behavior.

mod common;

use common::{
    as_executor, as_provider, as_store, config_document, execute_command, ok_results, text_response,
    tool_call, tool_response, within, FakeExecutor, FakeProvider, Harness, MemoryStore, NamedTool,
    Respond,
};
use rcode_agent_runtime::{AgentRoleConfig, AgentRuntimeConfig, RoleScope, SelectedRole};
use rcode_core::{BoxFuture, ConfigReloadStatus, CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, session_metadata_keys, topics, AgentContextState, CommandContext, CommandRegistry,
    LlmRequest, LlmResponse, ModelFieldPatch, ModelSpec, Role, SessionId, SessionMeta,
    SessionModelPatch, SessionStore, StatusBarRegistry, StatusDisplayInput, ToolCallRequest,
    ToolCallResult, TurnCompletedEvent, TurnCompletionStatus, TurnId,
};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

fn base_role(description: &str) -> AgentRoleConfig {
    AgentRoleConfig {
        description: description.to_string(),
        ..AgentRoleConfig::default()
    }
}

fn ok_executor() -> Arc<FakeExecutor> {
    FakeExecutor::new(Arc::new(
        |_scope: Scope,
         _batch_id: String,
         calls: Vec<ToolCallRequest>|
         -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
            Box::pin(async move { Ok(ok_results(&calls)) })
        },
    ))
}

fn last_user(request: &LlmRequest) -> String {
    request
        .messages
        .iter()
        .rev()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.clone())
        .unwrap_or_default()
}

fn request_index(provider: &FakeProvider, input: &str) -> usize {
    provider
        .requests()
        .iter()
        .position(|request| last_user(request) == input)
        .unwrap_or_else(|| panic!("missing provider request for {input:?}"))
}

fn tool_names(request: &LlmRequest) -> Vec<String> {
    let mut names: Vec<String> = request
        .tools
        .iter()
        .map(|definition| definition.name.clone())
        .collect();
    names.sort();
    names
}

fn agent_context(scope: &Scope) -> AgentContextState {
    scope
        .get_inherited(&keys::AGENT_CONTEXT)
        .expect("agent context lookup")
        .expect("agent context")
}

fn role_setting(meta: &SessionMeta) -> Value {
    meta.extra
        .get(session_metadata_keys::SESSION_SETTINGS)
        .and_then(Value::as_object)
        .and_then(|settings| settings.get("agent_runtime.roles"))
        .cloned()
        .expect("session role selection is materialized")
}

fn selected_role_value(name: &str, config: &AgentRoleConfig) -> Value {
    serde_json::to_value(SelectedRole {
        name: name.to_string(),
        config: config.clone(),
    })
    .expect("selected role serialization")
}

async fn active_session(harness: &Harness, session_id: &SessionId) -> SessionMeta {
    harness
        .controller
        .list_active_sessions()
        .await
        .expect("list active sessions")
        .into_iter()
        .find(|meta| &meta.session_id == session_id)
        .expect("session remains active")
}

async fn create_roled(harness: &Harness, title: &str, role: &str) -> SessionMeta {
    harness
        .controller
        .create_session(
            common::operation_context(),
            Some(title.to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            Some(role.to_string()),
        )
        .await
        .expect("create session with role")
        .outcome.meta
}

async fn run_turn(
    harness: &Harness,
    session_id: &SessionId,
    turn: &str,
    input: &str,
) -> TurnCompletedEvent {
    let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
    harness.submit(session_id, turn, input).await;
    Harness::next_completion(&mut completed, &TurnId::new(turn)).await
}

async fn status_role(harness: &Harness, session_id: &SessionId) -> String {
    let statuses = harness
        .root
        .require_service::<StatusBarRegistry>()
        .expect("shared status registry");
    let selection = statuses.select(["{role}"]);
    let status = harness
        .controller
        .read_live_session_status(session_id, false)
        .await
        .expect("live session status");
    let paths = harness.controller.live_status_paths(session_id);
    let input = StatusDisplayInput {
        session_id: Some(session_id),
        title: status.as_ref().and_then(|status| status.title.as_deref()),
        role: status.as_ref().and_then(|status| status.role.as_deref()),
        created_at_ms: status.as_ref().map(|status| status.created_at_ms),
        busy: status.as_ref().map(|status| status.busy),
        turn_active: status.as_ref().map(|status| status.turn_active),
        primary_model: status
            .as_ref()
            .and_then(|status| status.primary_model.as_ref()),
        background_busy_count: status
            .as_ref()
            .and_then(|status| status.background_busy_count),
        paths: paths.as_ref(),
        ..StatusDisplayInput::default()
    };
    selection
        .values(&input)
        .get("role")
        .cloned()
        .unwrap_or_default()
}

async fn set_explicit_model(harness: &Harness, session_id: &SessionId) {
    let updated = harness
        .controller
        .patch_session_model(
            common::operation_context(),
            session_id,
            SessionModelPatch {
                primary: ModelFieldPatch::Set(
                    ModelSpec::parse("explicit/override:high").expect("explicit primary"),
                ),
                fallbacks: ModelFieldPatch::Set(vec![
                    ModelSpec::parse("explicit-fb/override:low").expect("explicit fallback"),
                ]),
            },
        )
        .await
        .expect("override session model")
        .outcome;
    assert!(updated.changed);
    assert_eq!(
        updated.meta.metadata.get("model").map(String::as_str),
        Some("explicit/override:high")
    );
    assert_eq!(
        updated
            .meta
            .metadata
            .get("model_fallbacks")
            .map(String::as_str),
        Some("explicit-fb/override:low")
    );
}

#[tokio::test]
async fn new_command_accepts_role_options_and_rejects_ineligible_roles() {
    within(async {
        let mut roles = BTreeMap::new();
        let reviewer = AgentRoleConfig {
            scope: RoleScope::All,
            description: "Reviews code changes".to_string(),
            model: Some("role/role-model:high".to_string()),
            fallback_models: vec!["role-fallback/role-backup:low".to_string()],
            system_prompt: Some("Review carefully".to_string()),
            allowed_tools: Some(vec!["read".to_string()]),
            max_iterations: Some(1),
            temperature: Some(0.4),
            max_tokens: Some(64),
        };
        roles.insert("reviewer".to_string(), reviewer.clone());
        roles.insert(
            "main-only".to_string(),
            AgentRoleConfig {
                scope: RoleScope::Main,
                ..base_role("Main-only helper")
            },
        );
        roles.insert(
            "child-only".to_string(),
            AgentRoleConfig {
                scope: RoleScope::Subagent,
                ..base_role("Child-only helper")
            },
        );
        let config = AgentRuntimeConfig {
            default_provider: "role".to_string(),
            default_model: "base-model".to_string(),
            default_thinking_level: "auto".to_string(),
            fallback_models: vec!["base-fallback/base:auto".to_string()],
            roles,
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |_root, _providers, tools| {
            tools
                .register(NamedTool::new("read"))
                .expect("register read tool");
            tools
                .register(NamedTool::new("write"))
                .expect("register write tool");
        })
        .await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent command registry");

        let available = harness.controller.available_main_roles();
        assert_eq!(available.len(), 2);
        assert_eq!(
            available
                .iter()
                .find(|role| role.name == "reviewer")
                .map(|role| role.description.as_str()),
            Some("Reviews code changes")
        );
        assert_eq!(
            available
                .iter()
                .find(|role| role.name == "main-only")
                .map(|role| role.description.as_str()),
            Some("Main-only helper")
        );
        assert!(!available.iter().any(|role| role.name == "child-only"));
        let child_available = harness.spawner.available_roles();
        assert!(child_available.iter().any(|role| role.name == "reviewer"));
        assert!(child_available
            .iter()
            .any(|role| role.name == "child-only"));
        assert!(!child_available.iter().any(|role| role.name == "main-only"));
        assert!(!child_available.iter().any(|role| role.name == "task"));

        let first = execute_command(
            &registry,
            &harness.root,
            &CommandContext::default(),
            "/new --role reviewer first role session",
        )
        .await
        .expect("/new accepts --role before the title");
        assert!(!first.is_error);
        let first_id = SessionId::new(
            first
                .extra
                .get("created_session_id")
                .and_then(Value::as_str)
                .expect("created session id"),
        );
        let first_meta = active_session(&harness, &first_id).await;
        assert_eq!(first_meta.title.as_deref(), Some("first role session"));
        assert_eq!(
            first_meta.metadata.get("model").map(String::as_str),
            Some("role/role-model:high")
        );
        assert_eq!(
            first_meta
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("role-fallback/role-backup:low")
        );
        assert_eq!(role_setting(&first_meta), selected_role_value("reviewer", &reviewer));
        assert_eq!(first_meta.main_role(), Some("reviewer"));
        assert_eq!(status_role(&harness, &first_id).await, "reviewer");
        let live_status = harness
            .controller
            .read_live_session_status(&first_id, false)
            .await
            .expect("read live status")
            .expect("roled session is live");
        assert_eq!(live_status.role.as_deref(), Some("reviewer"));

        let second = execute_command(
            &registry,
            &harness.root,
            &CommandContext::default(),
            "/new -r main-only second role session",
        )
        .await
        .expect("/new accepts -r before the title");
        assert!(!second.is_error);
        let second_id = SessionId::new(
            second
                .extra
                .get("created_session_id")
                .and_then(Value::as_str)
                .expect("created session id"),
        );
        let second_meta = active_session(&harness, &second_id).await;
        assert_eq!(second_meta.title.as_deref(), Some("second role session"));
        assert_eq!(
            second_meta.metadata.get("model").map(String::as_str),
            Some("role/base-model:default")
        );
        assert_eq!(
            second_meta
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("base-fallback/base:default")
        );
        assert_eq!(second_meta.main_role(), Some("main-only"));
        assert_eq!(
            role_setting(&second_meta),
            selected_role_value(
                "main-only",
                &config.roles["main-only"],
            )
        );

        let expected_directory = std::fs::canonicalize(".").expect("canonical current directory");
        let third = execute_command(
            &registry,
            &harness.root,
            &CommandContext::default(),
            "/new third role session --role reviewer -d .",
        )
        .await
        .expect("/new accepts --role and -d after the title");
        assert!(!third.is_error);
        let third_id = SessionId::new(
            third
                .extra
                .get("created_session_id")
                .and_then(Value::as_str)
                .expect("created session id"),
        );
        let third_meta = active_session(&harness, &third_id).await;
        assert_eq!(third_meta.title.as_deref(), Some("third role session"));
        assert_eq!(third_meta.directory.as_deref(), Some(expected_directory.as_path()));
        assert_eq!(third_meta.main_role(), Some("reviewer"));

        let untitled = execute_command(
            &registry,
            &harness.root,
            &CommandContext::default(),
            "/new --role reviewer",
        )
        .await
        .expect("/new accepts a role without a title");
        assert!(!untitled.is_error);
        let untitled_id = SessionId::new(
            untitled
                .extra
                .get("created_session_id")
                .and_then(Value::as_str)
                .expect("created session id"),
        );
        let untitled_meta = active_session(&harness, &untitled_id).await;
        assert_eq!(untitled_meta.title, None);
        assert_eq!(untitled_meta.main_role(), Some("reviewer"));

        let unroled_output = execute_command(
            &registry,
            &harness.root,
            &CommandContext::default(),
            "/new unroled session",
        )
        .await
        .expect("/new without a role keeps the session unroled");
        assert!(!unroled_output.is_error);
        let unroled_id = SessionId::new(
            unroled_output
                .extra
                .get("created_session_id")
                .and_then(Value::as_str)
                .expect("created session id"),
        );
        let unroled = active_session(&harness, &unroled_id).await;
        assert_eq!(role_setting(&unroled), Value::Null);
        assert_eq!(unroled.main_role(), None);
        assert_eq!(status_role(&harness, &unroled_id).await, "");
        assert_eq!(
            harness
                .controller
                .read_live_session_status(&unroled_id, false)
                .await
                .expect("read unroled live status")
                .expect("unroled session is live")
                .role,
            None
        );

        let explicit = harness
            .controller
            .create_session(
                common::operation_context(),
                Some("explicit metadata".to_string()),
                Vec::new(),
                BTreeMap::from([(
                    "model".to_string(),
                    "explicit/chosen:high".to_string(),
                )]),
                None,
                Some("reviewer".to_string()),
            )
            .await
            .expect("explicit creation model metadata wins over the role model")
            .outcome.meta;
        assert_eq!(
            explicit.metadata.get("model").map(String::as_str),
            Some("explicit/chosen:high")
        );
        assert_eq!(
            explicit
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("role-fallback/role-backup:low")
        );
        assert_eq!(role_setting(&explicit), selected_role_value("reviewer", &reviewer));

        let before_rejections = harness
            .controller
            .list_active_sessions()
            .await
            .expect("active sessions")
            .len();
        for input in [
            "/new --role missing rejected",
            "/new --role child-only rejected",
            "/new -r child-only rejected",
        ] {
            match execute_command(&registry, &harness.root, &CommandContext::default(), input).await
            {
                Err(CoreError::Config(_)) => {}
                other => panic!("{input}: expected role rejection, got {other:?}"),
            }
        }
        assert_eq!(
            harness
                .controller
                .list_active_sessions()
                .await
                .expect("active sessions")
                .len(),
            before_rejections,
            "rejected role selections must not create session state"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn main_role_freezes_prompt_limits_and_tool_ceiling_across_reload() {
    within(async {
        let mut roles = BTreeMap::new();
        let reviewer = AgentRoleConfig {
            scope: RoleScope::All,
            description: "Reviews code changes".to_string(),
            model: Some("role/role-model:high".to_string()),
            fallback_models: vec!["role-fallback/role-backup:low".to_string()],
            system_prompt: Some("Frozen prompt".to_string()),
            allowed_tools: Some(vec!["read".to_string()]),
            max_iterations: Some(3),
            temperature: Some(0.4),
            max_tokens: Some(64),
        };
        roles.insert("reviewer".to_string(), reviewer.clone());
        roles.insert(
            "empty_tools".to_string(),
            AgentRoleConfig {
                allowed_tools: Some(Vec::new()),
                ..base_role("No visible tools")
            },
        );
        roles.insert("wide".to_string(), base_role("All visible tools"));
        let config = AgentRuntimeConfig {
            default_provider: "role".to_string(),
            default_model: "base-model".to_string(),
            default_thinking_level: "default".to_string(),
            roles,
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             request: LlmRequest,
             index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let input = last_user(&request);
                Box::pin(async move {
                    if input.starts_with("use tool") {
                        let call_id = format!("call-{index}");
                        Ok(tool_response(
                            "calling read",
                            vec![tool_call(&call_id, "read", &[])],
                        ))
                    } else {
                        Ok(text_response("done"))
                    }
                })
            },
        );
        let provider = FakeProvider::new("role", responder);
        let executor = ok_executor();
        let provider_for_setup = Arc::clone(&provider);
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            tools
                .register(NamedTool::new("read"))
                .expect("register read tool");
            tools
                .register(NamedTool::new("write"))
                .expect("register write tool");
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                executor_for_setup,
            ))
            .expect("register tool executor");
        })
        .await;

        let reviewer_session = create_roled(&harness, "reviewer", "reviewer").await;
        let reviewer_turn = run_turn(
            &harness,
            &reviewer_session.session_id,
            "reviewer-tool",
            "use tool",
        )
        .await;
        assert_eq!(
            reviewer_turn.status,
            TurnCompletionStatus::MaxIterationsReached
        );
        let reviewer_index = request_index(&provider, "use tool");
        let reviewer_request = provider.request(reviewer_index);
        assert_eq!(reviewer_request.provider, "role");
        assert_eq!(reviewer_request.model, "role-model");
        assert_eq!(
            reviewer_request.thinking_level,
            Some(rcode_protocol::ThinkingLevel::High)
        );
        common::assert_legacy_prompt_composed(
            reviewer_request.system_prompt.as_deref(),
            "Frozen prompt",
            "role/role-model:high",
        );
        assert_eq!(reviewer_request.temperature, Some(0.4));
        assert_eq!(reviewer_request.max_tokens, Some(64));
        assert_eq!(tool_names(&reviewer_request), vec!["read"]);
        let reviewer_context = agent_context(&provider.scope(reviewer_index));
        assert_eq!(reviewer_context.role.as_deref(), Some("reviewer"));
        assert_eq!(reviewer_context.allowed_tools, Some(vec!["read".to_string()]));
        let execution_context = agent_context(&executor.scopes()[0]);
        assert_eq!(execution_context.role.as_deref(), Some("reviewer"));
        assert_eq!(
            execution_context.allowed_tools,
            Some(vec!["read".to_string()])
        );
        assert_eq!(executor.batches().len(), 3);
        assert_eq!(
            provider
                .requests()
                .iter()
                .filter(|request| last_user(request) == "use tool")
                .count(),
            3
        );

        let empty_tools_session = create_roled(&harness, "empty tools", "empty_tools").await;
        let empty_turn = run_turn(
            &harness,
            &empty_tools_session.session_id,
            "empty-tools",
            "empty tools turn",
        )
        .await;
        assert_eq!(empty_turn.status, TurnCompletionStatus::Completed);
        let empty_index = request_index(&provider, "empty tools turn");
        assert!(tool_names(&provider.request(empty_index)).is_empty());
        let empty_context = agent_context(&provider.scope(empty_index));
        assert_eq!(empty_context.role.as_deref(), Some("empty_tools"));
        assert_eq!(empty_context.allowed_tools, Some(Vec::new()));

        let wide_session = create_roled(&harness, "wide", "wide").await;
        let wide_turn = run_turn(
            &harness,
            &wide_session.session_id,
            "wide-tools",
            "wide tools turn",
        )
        .await;
        assert_eq!(wide_turn.status, TurnCompletionStatus::Completed);
        let wide_index = request_index(&provider, "wide tools turn");
        assert_eq!(
            tool_names(&provider.request(wide_index)),
            vec!["read".to_string(), "write".to_string()]
        );
        let wide_context = agent_context(&provider.scope(wide_index));
        assert_eq!(wide_context.role.as_deref(), Some("wide"));
        assert_eq!(wide_context.allowed_tools, None);

        let mut reloaded = config.clone();
        reloaded.max_tool_iterations = 1;
        let reloaded_reviewer = reloaded
            .roles
            .get_mut("reviewer")
            .expect("configured reviewer role");
        reloaded_reviewer.model = Some("role/reloaded-model:max".to_string());
        reloaded_reviewer.fallback_models = vec!["role-fallback/reloaded-backup:low".to_string()];
        reloaded_reviewer.system_prompt = Some("Reloaded prompt".to_string());
        reloaded_reviewer.allowed_tools = Some(vec!["write".to_string()]);
        reloaded_reviewer.max_iterations = Some(5);
        reloaded_reviewer.temperature = Some(0.8);
        reloaded_reviewer.max_tokens = Some(99);
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("reload changed role configuration");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);

        let frozen_turn = run_turn(
            &harness,
            &reviewer_session.session_id,
            "reviewer-after-reload",
            "plain after reload",
        )
        .await;
        assert_eq!(frozen_turn.status, TurnCompletionStatus::Completed);
        let frozen_index = request_index(&provider, "plain after reload");
        let frozen_request = provider.request(frozen_index);
        assert_eq!(frozen_request.provider, "role");
        assert_eq!(frozen_request.model, "role-model");
        assert_eq!(
            frozen_request.thinking_level,
            Some(rcode_protocol::ThinkingLevel::High)
        );
        common::assert_legacy_prompt_composed(
            frozen_request.system_prompt.as_deref(),
            "Frozen prompt",
            "role/role-model:high",
        );
        assert_eq!(frozen_request.temperature, Some(0.4));
        assert_eq!(frozen_request.max_tokens, Some(64));
        assert_eq!(tool_names(&frozen_request), vec!["read"]);
        let frozen_context = agent_context(&provider.scope(frozen_index));
        assert_eq!(frozen_context.role.as_deref(), Some("reviewer"));
        assert_eq!(frozen_context.allowed_tools, Some(vec!["read".to_string()]));
        let frozen_meta = active_session(&harness, &reviewer_session.session_id).await;
        assert_eq!(
            frozen_meta.metadata.get("model").map(String::as_str),
            Some("role/role-model:high")
        );
        assert_eq!(
            frozen_meta
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("role-fallback/role-backup:low")
        );
        assert_eq!(role_setting(&frozen_meta), selected_role_value("reviewer", &reviewer));

        let batches_before_frozen_tool_turn = executor.batches().len();
        let frozen_tool_turn = run_turn(
            &harness,
            &reviewer_session.session_id,
            "reviewer-tool-after-reload",
            "use tool after reload",
        )
        .await;
        assert_eq!(
            frozen_tool_turn.status,
            TurnCompletionStatus::MaxIterationsReached
        );
        assert_eq!(
            executor.batches().len(),
            batches_before_frozen_tool_turn + 3,
            "existing session keeps its frozen role iteration limit despite reloaded global cap 1 and role cap 5"
        );
        assert_eq!(
            provider
                .requests()
                .iter()
                .filter(|request| last_user(request) == "use tool after reload")
                .count(),
            3,
            "frozen role limit controls provider iterations, not reloaded global max_tool_iterations"
        );

        let reloaded_session = create_roled(&harness, "reloaded reviewer", "reviewer").await;
        let new_turn = run_turn(
            &harness,
            &reloaded_session.session_id,
            "reviewer-new",
            "plain new",
        )
        .await;
        assert_eq!(new_turn.status, TurnCompletionStatus::Completed);
        let new_index = request_index(&provider, "plain new");
        let new_request = provider.request(new_index);
        assert_eq!(new_request.provider, "role");
        assert_eq!(new_request.model, "reloaded-model");
        assert_eq!(
            new_request.thinking_level,
            Some(rcode_protocol::ThinkingLevel::Max)
        );
        common::assert_legacy_prompt_composed(
            new_request.system_prompt.as_deref(),
            "Reloaded prompt",
            "role/reloaded-model:max",
        );
        assert_eq!(new_request.temperature, Some(0.8));
        assert_eq!(new_request.max_tokens, Some(99));
        assert_eq!(tool_names(&new_request), vec!["write"]);
        assert_eq!(
            role_setting(&reloaded_session),
            selected_role_value(
                "reviewer",
                reloaded.roles.get("reviewer").expect("reloaded reviewer role")
            )
        );

        let mut removed = reloaded.clone();
        removed.roles.remove("reviewer");
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&removed))
            .await
            .expect("reload removed the reviewer role");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        assert!(!harness
            .controller
            .available_main_roles()
            .iter()
            .any(|role| role.name == "reviewer"));
        assert_eq!(
            status_role(&harness, &reviewer_session.session_id).await,
            "reviewer"
        );

        let after_removal_turn = run_turn(
            &harness,
            &reviewer_session.session_id,
            "reviewer-after-removal",
            "plain after removal",
        )
        .await;
        assert_eq!(after_removal_turn.status, TurnCompletionStatus::Completed);
        let removal_index = request_index(&provider, "plain after removal");
        let removal_request = provider.request(removal_index);
        assert_eq!(removal_request.provider, "role");
        assert_eq!(removal_request.model, "role-model");
        assert_eq!(
            removal_request.thinking_level,
            Some(rcode_protocol::ThinkingLevel::High)
        );
        common::assert_legacy_prompt_composed(
            removal_request.system_prompt.as_deref(),
            "Frozen prompt",
            "role/role-model:high",
        );
        assert_eq!(removal_request.temperature, Some(0.4));
        assert_eq!(removal_request.max_tokens, Some(64));
        assert_eq!(tool_names(&removal_request), vec!["read"]);
        assert_eq!(
            agent_context(&provider.scope(removal_index)).role.as_deref(),
            Some("reviewer")
        );
        let active_before_rejected = harness
            .controller
            .list_active_sessions()
            .await
            .expect("active sessions")
            .len();
        match execute_command(
            &harness.root
                .require_service::<CommandRegistry>()
                .expect("agent command registry"),
            &harness.root,
            &CommandContext::default(),
            "/new --role reviewer after removal",
        )
        .await
        {
            Err(CoreError::Config(_)) => {}
            other => panic!("removed role must reject new creation, got {other:?}"),
        }
        assert_eq!(
            harness
                .controller
                .list_active_sessions()
                .await
                .expect("active sessions")
                .len(),
            active_before_rejected
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn role_model_resets_use_frozen_role_or_captured_defaults_via_both_apis() {
    within(async {
        let mut roles = BTreeMap::new();
        let reviewer = AgentRoleConfig {
            scope: RoleScope::All,
            description: "Reviews code changes".to_string(),
            model: Some("role/role-model:max".to_string()),
            fallback_models: vec!["role-fb/role-fallback:minimal".to_string()],
            ..AgentRoleConfig::default()
        };
        let plain = base_role("Plain main role");
        let model_only = AgentRoleConfig {
            scope: RoleScope::All,
            description: "Model only role".to_string(),
            model: Some("role/model-only:high".to_string()),
            ..AgentRoleConfig::default()
        };
        roles.insert("reviewer".to_string(), reviewer.clone());
        roles.insert("plain".to_string(), plain.clone());
        roles.insert("model_only".to_string(), model_only.clone());
        let config = AgentRuntimeConfig {
            default_provider: "initial".to_string(),
            default_model: "base-model".to_string(),
            default_thinking_level: "low".to_string(),
            fallback_models: vec!["initial-fb/base-fallback:default".to_string()],
            roles,
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let harness =
            Harness::start(&config, |_root, _providers, _tools| {}).await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent command registry");

        let reviewer_session = create_roled(&harness, "reviewer reset", "reviewer").await;
        let model_only_session = create_roled(&harness, "model only reset", "model_only").await;
        let plain_session = create_roled(&harness, "plain reset", "plain").await;
        assert_eq!(
            reviewer_session.metadata.get("model").map(String::as_str),
            Some("role/role-model:max")
        );
        assert_eq!(
            reviewer_session
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("role-fb/role-fallback:minimal")
        );
        assert_eq!(
            model_only_session.metadata.get("model").map(String::as_str),
            Some("role/model-only:high")
        );
        assert_eq!(
            model_only_session
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("initial-fb/base-fallback:default")
        );
        assert_eq!(
            plain_session.metadata.get("model").map(String::as_str),
            Some("initial/base-model:low")
        );
        assert_eq!(
            plain_session
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("initial-fb/base-fallback:default")
        );

        let mut reloaded = config.clone();
        reloaded.default_provider = "reloaded".to_string();
        reloaded.default_model = "reloaded-model".to_string();
        reloaded.default_thinking_level = "high".to_string();
        reloaded.fallback_models = vec!["reloaded-fb/reloaded-fallback:max".to_string()];
        let reloaded_reviewer = reloaded
            .roles
            .get_mut("reviewer")
            .expect("configured reviewer role");
        reloaded_reviewer.model = Some("role/reloaded-role:minimal".to_string());
        reloaded_reviewer.fallback_models = vec!["role-fb/reloaded-fallback:high".to_string()];
        reloaded_reviewer.system_prompt = Some("Reloaded prompt".to_string());
        let reloaded_model_only = reloaded
            .roles
            .get_mut("model_only")
            .expect("configured model-only role");
        reloaded_model_only.model = Some("role/changed-model:low".to_string());
        reloaded_model_only.fallback_models = vec!["role-fb/new-fallback:high".to_string()];
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("reload changed role and default models");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);

        // Reset through the shared `/model reset` command.
        set_explicit_model(&harness, &reviewer_session.session_id).await;
        let context = CommandContext {
            session_id: Some(reviewer_session.session_id.clone()),
            ..CommandContext::default()
        };
        let reset = execute_command(&registry, &harness.root, &context, "/model reset")
            .await
            .expect("/model reset succeeds");
        assert!(!reset.is_error);
        let after_command = active_session(&harness, &reviewer_session.session_id).await;
        assert_eq!(
            after_command.metadata.get("model").map(String::as_str),
            Some("role/role-model:max")
        );
        assert_eq!(
            after_command
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("role-fb/role-fallback:minimal")
        );
        assert_eq!(role_setting(&after_command), selected_role_value("reviewer", &reviewer));

        // Reset through direct `patch_session_model`.
        set_explicit_model(&harness, &reviewer_session.session_id).await;
        let patched = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &reviewer_session.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Clear,
                    fallbacks: ModelFieldPatch::Clear,
                },
            )
            .await
            .expect("patch reset succeeds")
            .outcome;
        assert!(patched.changed);
        assert_eq!(
            patched.meta.metadata.get("model").map(String::as_str),
            Some("role/role-model:max")
        );
        assert_eq!(
            patched
                .meta
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("role-fb/role-fallback:minimal")
        );
        assert_eq!(role_setting(&patched.meta), selected_role_value("reviewer", &reviewer));

        // Null model fields in `update_session_metadata` share the same reset defaults.
        set_explicit_model(&harness, &reviewer_session.session_id).await;
        let updated = harness
            .controller
            .update_session_metadata(
                common::operation_context(),
                &reviewer_session.session_id,
                BTreeMap::from([
                    (session_metadata_keys::MODEL.to_string(), None),
                    (session_metadata_keys::MODEL_FALLBACKS.to_string(), None),
                ]),
            )
            .await
            .expect("metadata reset succeeds")
            .outcome;
        assert_eq!(
            updated.metadata.get("model").map(String::as_str),
            Some("role/role-model:max")
        );
        assert_eq!(
            updated
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("role-fb/role-fallback:minimal")
        );
        assert_eq!(role_setting(&updated), selected_role_value("reviewer", &reviewer));

        for (name, session, frozen_role, expected_model, expected_fallbacks, label) in [
            (
                "model_only",
                &model_only_session,
                &model_only,
                "role/model-only:high",
                "initial-fb/base-fallback:default",
                "model-only role keeps its frozen model and captured default fallback",
            ),
            (
                "plain",
                &plain_session,
                &plain,
                "initial/base-model:low",
                "initial-fb/base-fallback:default",
                "plain roled session keeps its captured session defaults",
            ),
        ] {
            set_explicit_model(&harness, &session.session_id).await;
            let reset = harness
                .controller
                .patch_session_model(
                    common::operation_context(),
                    &session.session_id,
                    SessionModelPatch {
                        primary: ModelFieldPatch::Clear,
                        fallbacks: ModelFieldPatch::Clear,
                    },
                )
                .await
                .expect("patch reset succeeds")
                .outcome;
            assert!(reset.changed);
            assert_eq!(
                reset.meta.metadata.get("model").map(String::as_str),
                Some(expected_model),
                "{label}"
            );
            assert_eq!(
                reset
                    .meta
                    .metadata
                    .get("model_fallbacks")
                    .map(String::as_str),
                Some(expected_fallbacks),
                "{label}"
            );
            assert_eq!(
                role_setting(&reset.meta),
                selected_role_value(name, frozen_role),
                "{label}"
            );
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn attach_restores_frozen_role_and_rejects_malformed_stored_role() {
    within(async {
        let stored_role = AgentRoleConfig {
            scope: RoleScope::All,
            description: "Frozen attach role".to_string(),
            model: Some("role/role-model:high".to_string()),
            fallback_models: vec!["role-fallback/role-backup:low".to_string()],
            system_prompt: Some("Frozen attach prompt".to_string()),
            allowed_tools: Some(vec!["read".to_string()]),
            max_iterations: Some(2),
            temperature: Some(0.3),
            max_tokens: Some(50),
        };
        let stored_meta = SessionMeta {
            session_id: SessionId::new("stored-roled"),
            title: Some("stored roled".to_string()),
            directory: None,
            created_at_ms: 7,
            tags: vec!["stored".to_string()],
            metadata: BTreeMap::from([
                (
                    session_metadata_keys::MODEL.to_string(),
                    "role/role-model:high".to_string(),
                ),
                (
                    session_metadata_keys::MODEL_FALLBACKS.to_string(),
                    "role-fallback/role-backup:low".to_string(),
                ),
            ]),
            extra: {
                let mut extra = Map::new();
                extra.insert(
                    session_metadata_keys::SESSION_SETTINGS.to_string(),
                    serde_json::json!({
                        "agent_runtime.roles":
                            selected_role_value("reviewer", &stored_role),
                    }),
                );
                extra
            },
        };
        let malformed_shape = SessionMeta {
            session_id: SessionId::new("malformed-role-shape"),
            title: Some("malformed role shape".to_string()),
            directory: None,
            created_at_ms: 7,
            tags: Vec::new(),
            metadata: BTreeMap::from([
                (
                    session_metadata_keys::MODEL.to_string(),
                    "role/role-model:high".to_string(),
                ),
                (
                    session_metadata_keys::MODEL_FALLBACKS.to_string(),
                    "role-fallback/role-backup:low".to_string(),
                ),
            ]),
            extra: {
                let mut extra = Map::new();
                extra.insert(
                    session_metadata_keys::SESSION_SETTINGS.to_string(),
                    serde_json::json!({ "agent_runtime.roles": "not-a-selection" }),
                );
                extra
            },
        };
        let malformed_config = SessionMeta {
            session_id: SessionId::new("malformed-role-config"),
            title: Some("malformed role config".to_string()),
            directory: None,
            created_at_ms: 7,
            tags: Vec::new(),
            metadata: BTreeMap::from([
                (
                    session_metadata_keys::MODEL.to_string(),
                    "role/role-model:high".to_string(),
                ),
                (
                    session_metadata_keys::MODEL_FALLBACKS.to_string(),
                    "role-fallback/role-backup:low".to_string(),
                ),
            ]),
            extra: {
                let mut extra = Map::new();
                extra.insert(
                    session_metadata_keys::SESSION_SETTINGS.to_string(),
                    serde_json::json!({
                        "agent_runtime.roles": {
                            "name": "reviewer",
                            "config": { "scope": "invalid", "description": "Invalid scope" },
                        },
                    }),
                );
                extra
            },
        };
        let store = MemoryStore::new();
        for meta in [
            stored_meta.clone(),
            malformed_shape.clone(),
            malformed_config.clone(),
        ] {
            store
                .create_session(meta)
                .await
                .expect("seed stored session");
        }
        let config = AgentRuntimeConfig {
            default_provider: "role".to_string(),
            default_model: "default-model".to_string(),
            default_thinking_level: "default".to_string(),
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             _request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async move { Ok(text_response("attached done")) })
            },
        );
        let provider = FakeProvider::new("role", responder);
        let executor = ok_executor();
        let provider_for_setup = Arc::clone(&provider);
        let executor_for_setup = Arc::clone(&executor);
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            tools
                .register(NamedTool::new("read"))
                .expect("register read tool");
            tools
                .register(NamedTool::new("write"))
                .expect("register write tool");
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                executor_for_setup,
            ))
            .expect("register tool executor");
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .expect("register session store");
        })
        .await;
        assert!(harness.controller.available_main_roles().is_empty());

        for malformed in [&malformed_shape, &malformed_config] {
            let before = store.initialize_session_settings_calls();
            let error = harness
                .controller
                .attach_session(common::operation_context(), &malformed.session_id)
                .await
                .expect_err("malformed stored role must reject attach");
            assert!(
                matches!(error, CoreError::Config(_)),
                "unexpected error: {error:?}"
            );
            assert_eq!(
                store
                    .load_session(&malformed.session_id)
                    .await
                    .expect("load stored malformed session"),
                malformed.clone(),
                "rejected attach must not mutate stored metadata"
            );
            assert_eq!(
                store.initialize_session_settings_calls(),
                before,
                "rejected attach must not initialize settings"
            );
        }
        assert!(harness
            .controller
            .list_active_sessions()
            .await
            .expect("active sessions")
            .is_empty());

        let attached = harness
            .controller
            .attach_session(common::operation_context(), &stored_meta.session_id)
            .await
            .expect("attach frozen role without live catalog")
            .outcome;
        assert_eq!(attached.session_id, stored_meta.session_id);
        assert_eq!(attached.title, stored_meta.title);
        assert_eq!(
            attached.metadata.get("model").map(String::as_str),
            Some("role/role-model:high")
        );
        assert_eq!(
            attached
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("role-fallback/role-backup:low")
        );
        assert_eq!(role_setting(&attached), selected_role_value("reviewer", &stored_role));
        assert_eq!(attached.main_role(), Some("reviewer"));
        assert_eq!(
            status_role(&harness, &attached.session_id).await,
            "reviewer"
        );
        assert_eq!(
            harness
                .controller
                .read_live_session_status(&attached.session_id, false)
                .await
                .expect("read attached live status")
                .expect("attached session is live")
                .role
                .as_deref(),
            Some("reviewer")
        );
        assert_eq!(
            store
                .load_session(&stored_meta.session_id)
                .await
                .expect("stored metadata after attach"),
            attached
        );

        let completion = run_turn(
            &harness,
            &attached.session_id,
            "attached-role",
            "hello attached",
        )
        .await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        assert_eq!(completion.final_content.as_deref(), Some("attached done"));
        let index = request_index(&provider, "hello attached");
        let request = provider.request(index);
        assert_eq!(request.provider, "role");
        assert_eq!(request.model, "role-model");
        assert_eq!(
            request.thinking_level,
            Some(rcode_protocol::ThinkingLevel::High)
        );
        common::assert_legacy_prompt_composed(
            request.system_prompt.as_deref(),
            "Frozen attach prompt",
            "role/role-model:high",
        );
        assert_eq!(request.temperature, Some(0.3));
        assert_eq!(request.max_tokens, Some(50));
        assert_eq!(tool_names(&request), vec!["read"]);
        let context = agent_context(&provider.scope(index));
        assert_eq!(context.role.as_deref(), Some("reviewer"));
        assert_eq!(context.allowed_tools, Some(vec!["read".to_string()]));
        harness.stop().await;
    })
    .await;
}
