//! Focused W09 unit checks for `NewSession` edit-settings consumer isolation (`TOOL-ACC-23`).

use crate::config::{self, EditMode};
use crate::prompt::{WorkspaceContextProvider, WORKSPACE_CONTEXT_PROVIDER_ID};
use crate::EditModeSampler;
use rcode_protocol::{
    keys, session_metadata_keys, AgentContextState, AgentId, ContextMode, ModelSpec, SessionId,
    SessionMeta, ThinkingLevel, WorkspacePolicy,
};
use rcode_system_prompt_contract::{PromptContext, SystemPromptProvider};
use rcode_core::{ConfigDocument, ConfigSnapshot, Scope};
use serde_json::{json, Value};
use std::sync::Arc;

fn session_scope_with_settings(
    root: &Scope,
    session: &str,
    directory: &std::path::Path,
    settings: Value,
    model_thinking: Option<ThinkingLevel>,
) -> Scope {
    let scope = root.fork();
    let mut extra = serde_json::Map::new();
    if !settings.is_null() {
        extra.insert(session_metadata_keys::SESSION_SETTINGS.to_string(), settings);
    }
    scope.set_local(
        &keys::SESSION_META,
        SessionMeta {
            session_id: SessionId::new(format!("session-{session}")),
            title: None,
            directory: Some(directory.to_path_buf()),
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: Default::default(),
            extra,
        },
    );
    scope.set_local(
        &keys::AGENT_CONTEXT,
        AgentContextState {
            session_id: SessionId::new(format!("session-{session}")),
            agent_id: AgentId::new(format!("agent-{session}")),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        },
    );
    scope.set_local(
        &keys::TOOL_PRIMARY_MODEL,
        ModelSpec {
            provider: "mock".to_string(),
            model: "gpt-4o".to_string(),
            thinking_level: model_thinking,
        },
    );
    scope
}

fn render_edit_mode_line(
    provider: &WorkspaceContextProvider,
    scope: &Scope,
    pinned_config: &ConfigSnapshot,
    policy: &WorkspacePolicy,
) -> String {
    let rendered = provider
        .render(&PromptContext {
            scope,
            session_id: None,
            session_meta: None,
            agent: None,
            turn: None,
            primary_model: None,
            active_model: None,
            workspace_policy: Some(policy),
            pinned_config,
            iteration: 0,
        })
        .expect("workspace context renders")
        .expect("workspace context present");
    rendered
        .lines()
        .find(|line| line.starts_with("Edit mode: "))
        .expect("edit mode line")
        .to_string()
}

#[test]
fn w09_session_edit_settings_pinned_isolated_and_workspace_context_consistent() {
    let root = Scope::new_root(ConfigDocument::new());
    let dir_a = std::path::PathBuf::from("/w09-unit-a");
    let dir_b = std::path::PathBuf::from("/w09-unit-b");
    let settings_a = json!({
        "tool_runtime.edit_mode": "patch",
        "tool_runtime.edit_rules": [
            { "mode": "hashline", "model": "gpt-4o", "thinking_level": "default" }
        ]
    });
    let settings_b = json!({
        "tool_runtime.edit_mode": "replace",
        "tool_runtime.edit_rules": [
            { "mode": "sloppy", "model": "other-model" }
        ]
    });
    let scope_a = session_scope_with_settings(&root, "a", &dir_a, settings_a, None);
    let scope_b = session_scope_with_settings(&root, "b", &dir_b, settings_b, None);
    let scope_legacy = session_scope_with_settings(&root, "legacy", &dir_a, Value::Null, None);

    let sampler = Arc::new(EditModeSampler::default());
    let mut global_cfg = config::ToolRuntimeConfig::default();
    global_cfg.edit_mode = EditMode::ApplyPatch;
    sampler.apply(&global_cfg);

    assert_eq!(
        config::effective_edit_mode(&scope_a, sampler.sample()),
        EditMode::Hashline,
        "A rule matches default thinking token over captured patch default"
    );
    assert_eq!(
        config::effective_edit_mode(&scope_b, sampler.sample()),
        EditMode::Replace,
        "B falls through non-matching rule to only B's captured replace default"
    );

    // Sampler changes and even an absent captured key never overwrite an already captured key.
    let mut updated_cfg = config::ToolRuntimeConfig::default();
    updated_cfg.edit_mode = EditMode::Sloppy;
    sampler.apply(&updated_cfg);
    assert_eq!(
        config::effective_edit_mode(&scope_a, sampler.sample()),
        EditMode::Hashline
    );
    let scope_b_fallback = session_scope_with_settings(
        &root,
        "b2",
        &dir_b,
        json!({ "tool_runtime.edit_rules": [] }),
        None,
    );
    assert_eq!(
        config::effective_edit_mode(&scope_b_fallback, sampler.sample()),
        EditMode::Sloppy,
        "missing captured edit_mode falls back to current sampler default"
    );
    assert_eq!(
        config::effective_edit_mode(&scope_legacy, sampler.sample()),
        EditMode::Sloppy,
        "legacy session without SESSION_SETTINGS uses EditModeSampler fallback"
    );

    let policy = WorkspacePolicy {
        ancestor_roots: Vec::new().into(),
        base_directory: None,
        workspace_root: dir_a.clone(),
        default_timeout_ms: 5_000,
        max_output_chars: 30_000,
        shell: Default::default(),
        files: Default::default(),
        virtual_files: Default::default(),
    };
    let pinned = root.config();
    let provider = WorkspaceContextProvider::new(Arc::clone(&sampler));
    assert_eq!(provider.id(), WORKSPACE_CONTEXT_PROVIDER_ID);
    assert_eq!(
        render_edit_mode_line(&provider, &scope_a, &pinned, &policy),
        "Edit mode: hashline"
    );
    assert_eq!(
        render_edit_mode_line(&provider, &scope_b, &pinned, &policy),
        "Edit mode: replace"
    );
    assert_eq!(
        render_edit_mode_line(&provider, &scope_legacy, &pinned, &policy),
        "Edit mode: sloppy"
    );
}
