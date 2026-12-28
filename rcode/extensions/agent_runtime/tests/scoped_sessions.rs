//! `AGT-API-02`, `AGT-API-03`, `AGT-API-04`, `TOOL-API-04`, `CQC-INV-90`: captured NewSession
//! defaults, reload retention, attach initialization, model overrides/resets, per-turn primary
//! model binding, and scoped definition discovery agreed by execution.

mod common;

use async_trait::async_trait;
use common::{
    agent_session_settings, as_provider, as_executor, as_store, config_document, subagent_spec,
    text_response, tool_call, tool_response, within, ExecuteBatch, FakeExecutor, FakeProvider,
    Harness, MemoryStore, Respond,
};
use rcode_agent_runtime::{AgentRoleConfig, AgentRuntimeConfig, RoleScope};
use rcode_core::{BoxFuture, ConfigReloadStatus, CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, session_metadata_keys, topics, AgentContextState, ContextMode, FilePolicy, LlmRequest,
    LlmResponse, ModelFieldPatch, ModelSpec, Role, SessionId, SessionMeta, SessionModelPatch,
    SessionStore, ShellPolicy, SubagentSpawner, ThinkingLevel, Tool, ToolCallRequest,
    ToolCallResult, ToolDefinition, ToolExecutor, ToolRegistry, TurnCompletionStatus, TurnId,
    WorkspacePolicy,
};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

fn success_responder() -> Respond {
    Arc::new(
        |_scope: Scope,
         _request: LlmRequest,
         _index: usize|
         -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async move { Ok(text_response("ok")) })
        },
    )
}

fn has_tool_result(request: &LlmRequest) -> bool {
    request.messages.iter().any(|message| message.role == Role::Tool)
}

fn settings_value(config: &AgentRuntimeConfig) -> Value {
    Value::Object(agent_session_settings(config))
}

fn session_settings(meta: &SessionMeta) -> &Value {
    meta.extra
        .get(session_metadata_keys::SESSION_SETTINGS)
        .expect("runtime-owned session settings")
}

fn legacy_meta(id: &str) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(id),
        title: Some(format!("{id} title")),
        directory: None,
        created_at_ms: 7,
        tags: vec!["legacy".to_string()],
        metadata: BTreeMap::from([("origin".to_string(), "other-process".to_string())]),
        extra: Map::new(),
    }
}

/// Scope-aware probe tool whose definition and execution both read the same inherited
/// primary-model/role attributes; disagreement is visible in the returned output.
struct ModeProbeTool;

impl ModeProbeTool {
    fn mode(scope: &Scope) -> String {
        let role = scope
            .get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT)
            .ok()
            .flatten()
            .and_then(|context| context.role);
        if role.as_deref() == Some("reviewer") {
            return "role-reviewer".to_string();
        }
        match scope
            .get_inherited::<ModelSpec>(&keys::TOOL_PRIMARY_MODEL)
            .ok()
            .flatten()
        {
            Some(spec) => format!("model:{}:{}", spec.provider, spec.model),
            None => "default".to_string(),
        }
    }

    fn definition_for(mode: &str) -> ToolDefinition {
        ToolDefinition {
            name: "mode_probe".to_string(),
            description: format!("mode:{mode}"),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }
}

#[async_trait]
impl Tool for ModeProbeTool {
    fn definition(&self) -> ToolDefinition {
        Self::definition_for("default")
    }

    fn definition_scoped(&self, scope: &Scope) -> ToolDefinition {
        Self::definition_for(&Self::mode(scope))
    }

    async fn execute(
        &self,
        scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        Ok(Self::mode(scope))
    }
}

fn workspace_policy_or_default(scope: &Scope) -> WorkspacePolicy {
    scope
        .get_inherited::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
        .ok()
        .flatten()
        .unwrap_or_else(|| WorkspacePolicy {
            ancestor_roots: Arc::from(Vec::<PathBuf>::new()),
            base_directory: None,
            workspace_root: PathBuf::from("."),
            default_timeout_ms: 0,
            max_output_bytes: 0,
            shell: ShellPolicy::default(),
            files: FilePolicy::default(),
            virtual_files: Default::default(),
        })
}

async fn execute_probe_calls(
    scope: &Scope,
    calls: Vec<ToolCallRequest>,
    observed: &Mutex<Vec<(String, String)>>,
) -> CoreResult<Vec<ToolCallResult>> {
    let registry = scope.require_service::<ToolRegistry>()?;
    let policy = workspace_policy_or_default(scope);
    let mut results = Vec::new();
    for call in calls {
        let (tool, definition) = registry
            .get_with_definition_scoped(scope, &call.name)
            .ok_or_else(|| CoreError::External {
                extension: "scoped-session-tests".to_string(),
                message: format!("missing scoped tool '{}'", call.name),
            })?;
        let output = tool.execute(scope, &policy, call.arguments.clone()).await?;
        observed
            .lock()
            .unwrap()
            .push((definition.description.clone(), output.clone()));
        results.push(ToolCallResult {
            call_id: call.id,
            name: call.name,
            output,
            is_error: false,
            truncated: false,
        });
    }
    Ok(results)
}

fn probe_definition<'a>(request: &'a LlmRequest) -> &'a ToolDefinition {
    request
        .tools
        .iter()
        .find(|definition| definition.name == "mode_probe")
        .expect("mode_probe discovery definition")
}

fn scope_primary_model(scope: &Scope) -> Option<ModelSpec> {
    scope
        .get_inherited::<ModelSpec>(&keys::TOOL_PRIMARY_MODEL)
        .expect("primary model state lookup")
}

#[tokio::test]
async fn creation_captures_new_session_settings_and_reload_preserves_old_sessions() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "initial".to_string(),
            default_model: "model-a".to_string(),
            default_thinking_level: "high".to_string(),
            fallback_models: vec!["fallback-a/backup:low".to_string()],
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let initial = FakeProvider::new("initial", success_responder());
        let reloaded = FakeProvider::new("reloaded", success_responder());
        let override_provider = FakeProvider::new("override", success_responder());
        let initial_for_setup = Arc::clone(&initial);
        let reloaded_for_setup = Arc::clone(&reloaded);
        let override_for_setup = Arc::clone(&override_provider);
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers.declare_provider(as_provider(initial_for_setup));
            providers.declare_provider(as_provider(reloaded_for_setup));
            providers.declare_provider(as_provider(override_for_setup));
        })
        .await;

        let meta = harness.create_session().await;
        assert_eq!(session_settings(&meta), &settings_value(&config));
        assert_eq!(
            meta.metadata.get("model").map(String::as_str),
            Some("initial/model-a:high")
        );
        assert_eq!(
            meta.metadata.get("model_fallbacks").map(String::as_str),
            Some("fallback-a/backup:low")
        );
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "initial-turn", "hello")
            .await;
        let completion =
            Harness::next_completion(&mut completed, &TurnId::new("initial-turn")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        assert_eq!(initial.request(0).provider, "initial");
        assert_eq!(initial.request(0).model, "model-a");
        assert_eq!(initial.request(0).thinking_level, Some(ThinkingLevel::High));

        let mut reloaded_config = config.clone();
        reloaded_config.default_provider = "reloaded".to_string();
        reloaded_config.default_model = "model-b".to_string();
        reloaded_config.default_thinking_level = "low".to_string();
        reloaded_config.fallback_models = vec!["fallback-b/backup:max".to_string()];
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reloaded_config))
            .await
            .expect("valid session-settings reload");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);

        // Existing sessions retain their captured settings and materialized selection.
        assert_eq!(
            harness
                .controller
                .list_active_sessions()
                .await
                .expect("active sessions"),
            vec![meta.clone()]
        );
        harness
            .submit(&meta.session_id, "old-after-reload", "hello again")
            .await;
        let old_after = Harness::next_completion(
            &mut completed,
            &TurnId::new("old-after-reload"),
        )
        .await;
        assert_eq!(old_after.status, TurnCompletionStatus::Completed);
        assert_eq!(initial.request(1).provider, "initial");
        assert_eq!(initial.request(1).model, "model-a");
        assert_eq!(initial.request(1).thinking_level, Some(ThinkingLevel::High));

        let new_meta = harness.create_session().await;
        assert_eq!(
            session_settings(&new_meta),
            &settings_value(&reloaded_config)
        );
        assert_eq!(
            new_meta.metadata.get("model").map(String::as_str),
            Some("reloaded/model-b:low")
        );
        assert_eq!(
            new_meta
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("fallback-b/backup:max")
        );
        harness
            .submit(&new_meta.session_id, "new-turn", "hello")
            .await;
        let new_done =
            Harness::next_completion(&mut completed, &TurnId::new("new-turn")).await;
        assert_eq!(new_done.status, TurnCompletionStatus::Completed);
        assert_eq!(reloaded.request(0).provider, "reloaded");
        assert_eq!(reloaded.request(0).model, "model-b");
        assert_eq!(reloaded.request(0).thinking_level, Some(ThinkingLevel::Low));

        // An explicit model override on an old session takes effect next turn without
        // rewriting the captured NewSession settings.
        let override_spec =
            ModelSpec::parse("override/override-model:max").expect("override model");
        let overridden = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &meta.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(override_spec),
                    fallbacks: ModelFieldPatch::Preserve,
                },
            )
            .await
            .expect("set explicit override")
            .outcome;
        assert!(overridden.changed);
        assert_eq!(
            overridden.meta.metadata.get("model").map(String::as_str),
            Some("override/override-model:max")
        );
        assert_eq!(session_settings(&overridden.meta), session_settings(&meta));
        harness
            .submit(&meta.session_id, "override-turn", "hello")
            .await;
        let override_done =
            Harness::next_completion(&mut completed, &TurnId::new("override-turn")).await;
        assert_eq!(override_done.status, TurnCompletionStatus::Completed);
        assert_eq!(override_provider.request(0).provider, "override");
        assert_eq!(override_provider.request(0).model, "override-model");
        assert_eq!(
            override_provider.request(0).thinking_level,
            Some(ThinkingLevel::Max)
        );

        // Resetting reads current configuration defaults, not the session's captured settings.
        let reset = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &meta.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Clear,
                    fallbacks: ModelFieldPatch::Preserve,
                },
            )
            .await
            .expect("reset primary to current defaults")
            .outcome;
        assert!(reset.changed);
        assert_eq!(
            reset.meta.metadata.get("model").map(String::as_str),
            Some("reloaded/model-b:low")
        );
        assert_eq!(session_settings(&reset.meta), session_settings(&meta));
        harness
            .submit(&meta.session_id, "reset-turn", "hello")
            .await;
        let reset_done =
            Harness::next_completion(&mut completed, &TurnId::new("reset-turn")).await;
        assert_eq!(reset_done.status, TurnCompletionStatus::Completed);
        assert_eq!(reloaded.request(1).provider, "reloaded");
        assert_eq!(reloaded.request(1).model, "model-b");
        assert_eq!(reloaded.request(1).thinking_level, Some(ThinkingLevel::Low));

        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn turn_binds_first_candidate_before_scoped_discovery_and_fallback_keeps_binding() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "primary".to_string(),
            default_model: "m-primary".to_string(),
            default_thinking_level: "high".to_string(),
            fallback_models: vec!["fallback/m-fb:low".to_string()],
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let primary_error: Respond = Arc::new(
            |_scope: Scope,
             _request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async move {
                    Err(CoreError::External {
                        extension: "scoped-session-tests".to_string(),
                        message: "primary unavailable before streaming".to_string(),
                    })
                })
            },
        );
        let primary = FakeProvider::new("primary", primary_error);
        let fallback = FakeProvider::new(
            "fallback",
            Arc::new(
                |_scope: Scope,
                 request: LlmRequest,
                 _index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    Box::pin(async move {
                        if has_tool_result(&request) {
                            Ok(text_response("done"))
                        } else {
                            Ok(tool_response(
                                "calling probe",
                                vec![tool_call("probe-1", "mode_probe", &[])],
                            ))
                        }
                    })
                },
            ),
        );
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_for_executor = Arc::clone(&observed);
        let responder: ExecuteBatch = Arc::new(move |scope, _batch_id, calls| {
            let observed = Arc::clone(&observed_for_executor);
            Box::pin(async move { execute_probe_calls(&scope, calls, &observed).await })
        });
        let executor = FakeExecutor::new(responder);
        let primary_for_setup = Arc::clone(&primary);
        let fallback_for_setup = Arc::clone(&fallback);
        let executor_for_setup = Arc::clone(&executor);
        let mode_tool: Arc<dyn Tool> = Arc::new(ModeProbeTool);
        let harness = Harness::start(&config, move |root, providers, tools| {
            providers.declare_provider(as_provider(primary_for_setup));
            providers.declare_provider(as_provider(fallback_for_setup));
            tools
                .register(mode_tool)
                .expect("register scoped mode probe tool");
            root.register_service::<dyn ToolExecutor>(as_executor(executor_for_setup))
                .expect("tool executor service");
        })
        .await;

        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "fallback-turn", "use the probe")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("fallback-turn")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("done"));
        assert_eq!(primary.call_count(), 2);
        assert_eq!(fallback.call_count(), 2);
        let first_request = fallback.request(0);
        assert_eq!(first_request.provider, "fallback");
        assert_eq!(first_request.model, "m-fb");
        assert_eq!(first_request.thinking_level, Some(ThinkingLevel::Low));
        assert_eq!(
            probe_definition(&first_request).description.as_str(),
            "mode:model:primary:m-primary",
            "scoped discovery binds the first ordered candidate before fallback routing"
        );
        let expected_primary = ModelSpec::parse("primary/m-primary:high").expect("primary model");
        assert_eq!(
            scope_primary_model(&fallback.scope(0)),
            Some(expected_primary.clone())
        );
        assert_eq!(
            scope_primary_model(&executor.scopes()[0]),
            Some(expected_primary.clone())
        );
        assert_eq!(
            observed.lock().unwrap().clone(),
            vec![(
                "mode:model:primary:m-primary".to_string(),
                "model:primary:m-primary".to_string()
            )]
        );
        let active = harness
            .controller
            .list_active_sessions()
            .await
            .expect("active sessions");
        assert_eq!(
            active[0].metadata.get("model").map(String::as_str),
            Some("primary/m-primary:high"),
            "fallback routing must not rewrite the session selection"
        );
        assert_eq!(
            active[0]
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("fallback/m-fb:low")
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn two_agents_bind_distinct_models_and_scoped_discovery_agrees_during_execution() {
    within(async {
        let mut roles = BTreeMap::new();
        roles.insert(
            "reviewer".to_string(),
            AgentRoleConfig {
                scope: RoleScope::All,
                description: "Scoped reviewer".to_string(),
                model: Some("worker/role-model:high".to_string()),
                fallback_models: Vec::new(),
                system_prompt: None,
                allowed_tools: Some(vec!["mode_probe".to_string()]),
                max_iterations: Some(2),
                temperature: None,
                max_tokens: None,
            },
        );
        let config = AgentRuntimeConfig {
            default_provider: "parent".to_string(),
            default_model: "parent-model".to_string(),
            default_thinking_level: "low".to_string(),
            max_retries: 0,
            roles,
            ..AgentRuntimeConfig::default()
        };
        let parent_provider = FakeProvider::new(
            "parent",
            Arc::new(
                |_scope: Scope,
                 request: LlmRequest,
                 _index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    Box::pin(async move {
                        if has_tool_result(&request) {
                            Ok(text_response("parent done"))
                        } else {
                            Ok(tool_response(
                                "delegating",
                                vec![
                                    tool_call("probe-parent", "mode_probe", &[]),
                                    tool_call("delegate-1", "delegate", &[]),
                                ],
                            ))
                        }
                    })
                },
            ),
        );
        let child_provider = FakeProvider::new(
            "worker",
            Arc::new(
                |_scope: Scope,
                 request: LlmRequest,
                 _index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    Box::pin(async move {
                        if has_tool_result(&request) {
                            Ok(text_response("child done"))
                        } else {
                            Ok(tool_response(
                                "child probing",
                                vec![tool_call("probe-child", "mode_probe", &[])],
                            ))
                        }
                    })
                },
            ),
        );
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_for_executor = Arc::clone(&observed);
        let responder: ExecuteBatch = Arc::new(move |scope, _batch_id, calls| {
            let observed = Arc::clone(&observed_for_executor);
            Box::pin(async move {
                let mut results = Vec::new();
                for call in calls {
                    if call.name == "delegate" {
                        let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                        let mut spec = subagent_spec(
                            "Scoped Child",
                            "child task",
                            ContextMode::Isolated,
                        );
                        spec.role = Some("reviewer".to_string());
                        let result = spawner.run_subagent(&scope, None, spec).await?;
                        results.push(ToolCallResult {
                            call_id: call.id,
                            name: call.name,
                            output: result.output,
                            is_error: false,
                            truncated: false,
                        });
                    } else {
                        let mut nested =
                            execute_probe_calls(&scope, vec![call], &observed).await?;
                        results.append(&mut nested);
                    }
                }
                Ok(results)
            })
        });
        let executor = FakeExecutor::new(responder);
        let parent_for_setup = Arc::clone(&parent_provider);
        let child_for_setup = Arc::clone(&child_provider);
        let executor_for_setup = Arc::clone(&executor);
        let mode_tool: Arc<dyn Tool> = Arc::new(ModeProbeTool);
        let harness = Harness::start(&config, move |root, providers, tools| {
            providers.declare_provider(as_provider(parent_for_setup));
            providers.declare_provider(as_provider(child_for_setup));
            tools
                .register(mode_tool)
                .expect("register scoped mode probe tool");
            root.register_service::<dyn ToolExecutor>(as_executor(executor_for_setup))
                .expect("tool executor service");
        })
        .await;

        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "two-agents", "delegate and probe")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("two-agents")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        let parent_request = parent_provider.request(0);
        assert_eq!(parent_request.provider, "parent");
        assert_eq!(parent_request.model, "parent-model");
        assert_eq!(
            probe_definition(&parent_request).description.as_str(),
            "mode:model:parent:parent-model"
        );
        let child_request = child_provider.request(0);
        assert_eq!(child_request.provider, "worker");
        assert_eq!(child_request.model, "role-model");
        assert_eq!(child_request.thinking_level, Some(ThinkingLevel::High));
        assert_eq!(
            probe_definition(&child_request).description.as_str(),
            "mode:role-reviewer"
        );
        assert_eq!(
            scope_primary_model(&parent_provider.scope(0)),
            ModelSpec::parse("parent/parent-model:low").ok()
        );
        assert_eq!(
            scope_primary_model(&child_provider.scope(0)),
            ModelSpec::parse("worker/role-model:high").ok()
        );
        let records = observed.lock().unwrap().clone();
        assert!(records.contains(&(
            "mode:model:parent:parent-model".to_string(),
            "model:parent:parent-model".to_string()
        )));
        assert!(records.contains(&(
            "mode:role-reviewer".to_string(),
            "role-reviewer".to_string()
        )));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn attach_initializes_missing_session_settings_and_preserves_old_captured_defaults() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "initial".to_string(),
            default_model: "model-a".to_string(),
            default_thinking_level: "high".to_string(),
            fallback_models: vec!["fallback-a/backup:low".to_string()],
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let legacy_plain = legacy_meta("legacy-plain");
        let mut legacy_override = legacy_meta("legacy-override");
        legacy_override.metadata.insert(
            session_metadata_keys::MODEL.to_string(),
            "pinned/p-model:max".to_string(),
        );
        let mut legacy_partial = legacy_meta("legacy-partial");
        legacy_partial.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            serde_json::json!({
                "agent_runtime.default_provider": "manual",
                "agent_runtime.default_model": "manual-model",
                "custom.unknown": { "kept": true }
            }),
        );
        let mut legacy_invalid = legacy_meta("legacy-invalid");
        legacy_invalid.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            serde_json::json!({ "agent_runtime.default_model": "" }),
        );
        for meta in [
            legacy_plain.clone(),
            legacy_override.clone(),
            legacy_partial.clone(),
            legacy_invalid.clone(),
        ] {
            store
                .create_session(meta)
                .await
                .expect("seed stored legacy session");
        }
        let store_for_setup = Arc::clone(&store);
        let reloaded_provider = FakeProvider::new("reloaded", success_responder());
        let reloaded_for_setup = Arc::clone(&reloaded_provider);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(reloaded_for_setup));
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .expect("register seeded session store");
        })
        .await;

        let attached_plain = harness
            .controller
            .attach_session(common::operation_context(), &legacy_plain.session_id)
            .await
            .expect("attach plain legacy session")
            .outcome;
        let mut expected_plain = legacy_plain.clone();
        expected_plain
            .metadata
            .insert("model".to_string(), "initial/model-a:high".to_string());
        expected_plain.metadata.insert(
            "model_fallbacks".to_string(),
            "fallback-a/backup:low".to_string(),
        );
        expected_plain.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            settings_value(&config),
        );
        assert_eq!(attached_plain, expected_plain);
        assert_eq!(
            store
                .load_session(&legacy_plain.session_id)
                .await
                .expect("authoritative plain legacy metadata"),
            expected_plain
        );

        let attached_override = harness
            .controller
            .attach_session(common::operation_context(), &legacy_override.session_id)
            .await
            .expect("attach legacy session with explicit model override")
            .outcome;
        let mut expected_override = legacy_override.clone();
        expected_override.metadata.insert(
            "model_fallbacks".to_string(),
            "fallback-a/backup:low".to_string(),
        );
        expected_override.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            settings_value(&config),
        );
        assert_eq!(attached_override, expected_override);
        assert_eq!(
            attached_override.metadata.get("model").map(String::as_str),
            Some("pinned/p-model:max"),
            "explicit stored model metadata must be preserved"
        );

        let attached_partial = harness
            .controller
            .attach_session(common::operation_context(), &legacy_partial.session_id)
            .await
            .expect("attach legacy session with partial settings")
            .outcome;
        let mut expected_partial_settings = agent_session_settings(&config);
        expected_partial_settings.insert(
            "agent_runtime.default_provider".to_string(),
            Value::String("manual".to_string()),
        );
        expected_partial_settings.insert(
            "agent_runtime.default_model".to_string(),
            Value::String("manual-model".to_string()),
        );
        expected_partial_settings.insert(
            "custom.unknown".to_string(),
            serde_json::json!({ "kept": true }),
        );
        assert_eq!(
            attached_partial.extra.get(session_metadata_keys::SESSION_SETTINGS),
            Some(&Value::Object(expected_partial_settings)),
            "missing setting paths fill while unknown and present paths are preserved"
        );
        assert_eq!(
            attached_partial.metadata.get("model").map(String::as_str),
            Some("manual/manual-model:high"),
            "missing model metadata derives from the merged session settings"
        );
        assert_eq!(
            attached_partial
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("fallback-a/backup:low")
        );
        assert_eq!(
            attached_partial
                .metadata
                .get("origin")
                .map(String::as_str),
            Some("other-process")
        );

        let initializations_before_invalid = store.initialize_session_settings_calls();
        let error = harness
            .controller
            .attach_session(common::operation_context(), &legacy_invalid.session_id)
            .await
            .expect_err("invalid stored session settings must reject attach");
        assert!(matches!(error, CoreError::Config(_)), "unexpected error: {error:?}");
        assert_eq!(
            store
                .load_session(&legacy_invalid.session_id)
                .await
                .expect("invalid stored metadata read"),
            legacy_invalid,
            "rejected attach must not mutate stored metadata"
        );
        assert_eq!(
            store.initialize_session_settings_calls(),
            initializations_before_invalid,
            "validation rejects before the atomic initialization call"
        );

        let live = harness.create_session().await;
        assert_eq!(session_settings(&live), &settings_value(&config));
        let overridden_outcome = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &live.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(
                        ModelSpec::parse("pinned/override-model:max").expect("override model"),
                    ),
                    fallbacks: ModelFieldPatch::Preserve,
                },
            )
            .await
            .expect("pin explicit model before reload")
            .outcome;
        assert!(overridden_outcome.changed);
        let overridden = overridden_outcome.meta;
        assert_eq!(
            overridden.metadata.get("model").map(String::as_str),
            Some("pinned/override-model:max")
        );
        assert_eq!(session_settings(&overridden), session_settings(&live));
        harness
            .controller
            .close_session(
                common::operation_context(),
                &live.session_id,
                "close before reloaded attach".to_string(),
            )
            .await
            .expect("close session before reload");

        let reloaded = AgentRuntimeConfig {
            default_provider: "reloaded".to_string(),
            default_model: "model-b".to_string(),
            default_thinking_level: "low".to_string(),
            fallback_models: vec!["fallback-b/backup:max".to_string()],
            ..config.clone()
        };
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("valid reloaded defaults");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);

        let legacy_after_reload = legacy_meta("legacy-after-reload");
        store
            .create_session(legacy_after_reload.clone())
            .await
            .expect("seed legacy session after reload");
        let attached_after_reload = harness
            .controller
            .attach_session(
                common::operation_context(),
                &legacy_after_reload.session_id,
            )
            .await
            .expect("attach legacy session under reloaded configuration")
            .outcome;
        let mut expected_after_reload = legacy_after_reload.clone();
        expected_after_reload
            .metadata
            .insert("model".to_string(), "reloaded/model-b:low".to_string());
        expected_after_reload.metadata.insert(
            "model_fallbacks".to_string(),
            "fallback-b/backup:max".to_string(),
        );
        expected_after_reload.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            settings_value(&reloaded),
        );
        assert_eq!(attached_after_reload, expected_after_reload);

        let initializations_before_live_attach = store.initialize_session_settings_calls();
        let reattached = harness
            .controller
            .attach_session(common::operation_context(), &live.session_id)
            .await
            .expect("reattach session with old captured settings")
            .outcome;
        assert_eq!(
            reattached, overridden,
            "old captured settings and the explicit override survive attach after reload"
        );
        assert_eq!(
            session_settings(&reattached),
            &settings_value(&config),
            "attach must not replace old captured NewSession settings with reloaded defaults"
        );
        assert_eq!(
            store.initialize_session_settings_calls(),
            initializations_before_live_attach,
            "already-initialized session attach performs no settings initialization"
        );

        let reset_primary = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &live.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Clear,
                    fallbacks: ModelFieldPatch::Preserve,
                },
            )
            .await
            .expect("reset primary to reloaded defaults")
            .outcome
            .meta;
        assert_eq!(
            reset_primary.metadata.get("model").map(String::as_str),
            Some("reloaded/model-b:low")
        );
        assert_eq!(
            reset_primary
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("fallback-a/backup:low")
        );
        assert_eq!(session_settings(&reset_primary), session_settings(&live));
        let reset_fallbacks = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &live.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Preserve,
                    fallbacks: ModelFieldPatch::Clear,
                },
            )
            .await
            .expect("reset fallbacks to reloaded defaults")
            .outcome
            .meta;
        assert_eq!(
            reset_fallbacks
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("fallback-b/backup:max")
        );
        assert_eq!(session_settings(&reset_fallbacks), session_settings(&live));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&live.session_id, "reloaded-turn", "hello")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("reloaded-turn")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(reloaded_provider.request(0).provider, "reloaded");
        assert_eq!(reloaded_provider.request(0).model, "model-b");
        assert_eq!(
            reloaded_provider.request(0).thinking_level,
            Some(ThinkingLevel::Low)
        );
        harness.stop().await;
    })
    .await;
}
