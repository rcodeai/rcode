//! `TOOL-API-02`, `TOOL-API-04`, `CQC-INV-90`: session-scoped edit rules, scoped definition
//! discovery agreeing with execution, agent isolation, and reload snapshot retention.
//!
//! CTR-INV-07: every test owns a unique `TempDir`, root scope, and caller scopes.

mod common;

use common::{
    call, caller, config_document, execute, init, initialized, section_with, PinnedRun,
};
use rcode_config_contract::{session_setting, BindingRegistry, FieldPath};
use rcode_core::{ConfigDocument, CoreResult, Scope, StateKey};
use rcode_protocol::{
    keys, session_metadata_keys, AgentContextState, AgentId, ContextMode, ModelSpec, SessionId,
    SessionMeta, ThinkingLevel, Tool, ToolDefinition, ToolRegistry, TurnId, TurnState,
    WorkspacePolicy,
};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

fn workspace_dir(temp: &TempDir) -> std::path::PathBuf {
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    workspace.canonicalize().expect("canonical workspace dir")
}

fn write(path: &std::path::Path, contents: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create fixture parent");
    }
    std::fs::write(path, contents).expect("write fixture file");
}

fn capture_session_settings(root: &Scope) -> ConfigDocument {
    let registry = root
        .require_service::<BindingRegistry>()
        .expect("config binding registry service");
    let graph = registry.verify().expect("verified binding graph");
    let settings = graph
        .capture_session_settings(root.config())
        .expect("capture session settings");
    graph
        .validate_session_settings(&settings)
        .expect("captured session settings validate");
    settings
}

fn session_meta(session: &str, settings: &ConfigDocument) -> SessionMeta {
    let mut extra = Map::new();
    extra.insert(
        session_metadata_keys::SESSION_SETTINGS.to_string(),
        Value::Object(settings.clone()),
    );
    SessionMeta {
        session_id: SessionId::new(session),
        title: None,
        directory: None,
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra,
    }
}

fn model(provider: &str, name: &str, thinking: Option<ThinkingLevel>) -> ModelSpec {
    ModelSpec {
        provider: provider.to_string(),
        model: name.to_string(),
        thinking_level: thinking,
    }
}

struct ScopeSpec<'a> {
    session: &'a SessionMeta,
    agent: &'a str,
    parent: Option<&'a str>,
    depth: u32,
    role: Option<&'a str>,
    primary: Option<ModelSpec>,
}

fn scoped_caller(root: &Scope, spec: ScopeSpec<'_>) -> Scope {
    let scope = root.fork();
    scope.set_local(&keys::SESSION_META, spec.session.clone());
    scope.set_local(
        &keys::AGENT_CONTEXT,
        AgentContextState {
            session_id: spec.session.session_id.clone(),
            agent_id: AgentId::new(spec.agent),
            parent_agent_id: spec.parent.map(AgentId::new),
            depth: spec.depth,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: spec.role.map(str::to_string),
        },
    );
    scope.set_local(
        &keys::TURN_STATE,
        TurnState {
            session_id: spec.session.session_id.clone(),
            agent_id: AgentId::new(spec.agent),
            turn_id: TurnId::new("turn-1"),
            iteration: 1,
            provider: "mock".to_string(),
            model: "mock".to_string(),
            started_at_ms: 1,
        },
    );
    if let Some(primary) = spec.primary {
        scope.set_local(&keys::TOOL_PRIMARY_MODEL, primary);
    }
    scope
}

fn parameter_names(definition: &ToolDefinition) -> Vec<&str> {
    definition
        .parameters
        .iter()
        .map(|parameter| parameter.name.as_str())
        .collect()
}

fn scoped_definitions(scope: &Scope) -> (ToolDefinition, ToolDefinition) {
    let registry = scope
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    let definitions = registry.definitions_scoped(scope, None);
    let read = definitions
        .iter()
        .find(|definition| definition.name == "read")
        .expect("scoped read definition")
        .clone();
    let edit = definitions
        .iter()
        .find(|definition| definition.name == "edit")
        .expect("scoped edit definition")
        .clone();
    let (_, scoped_edit) = registry
        .get_with_definition_scoped(scope, "edit")
        .expect("scoped edit lookup");
    assert_eq!(
        scoped_edit, edit,
        "get_with_definition_scoped must return the same definition as definitions_scoped"
    );
    (read, edit)
}

fn hashline_tag(output: &str) -> String {
    let header = output.lines().next().expect("hashline header line");
    let (_, tag) = header
        .split_once('#')
        .unwrap_or_else(|| panic!("hashline header: {header}"));
    let tag = tag
        .strip_suffix(']')
        .unwrap_or_else(|| panic!("hashline tag separator: {header}"));
    assert_eq!(tag.len(), 4, "hashline tag length: {header}");
    tag.to_string()
}

fn assert_replace_definition(definition: &ToolDefinition) {
    assert_eq!(
        parameter_names(definition),
        vec!["path", "old_string", "new_string", "replace_all", "edits"]
    );
}

fn assert_patch_definition(definition: &ToolDefinition) {
    assert_eq!(parameter_names(definition), vec!["path", "edits"]);
}

fn assert_input_definition(definition: &ToolDefinition) {
    assert_eq!(parameter_names(definition), vec!["input", "_input"]);
}

#[tokio::test]
async fn scoped_discovery_and_edit_read_agree_for_model_role_subagent_and_default_rules() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    for name in ["default.txt", "model.txt", "role.txt", "sub.txt"] {
        write(&workspace.join(name), "one\ntwo\nthree\n");
    }
    let rules = json!([
        { "mode": "hashline", "agent": "main", "model": "gpt-*" },
        { "mode": "replace", "role": "worker" },
        { "mode": "apply_patch", "agent": "subagent", "provider": "alt", "thinking_level": "default" }
    ]);
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "patch", "edit_rules": rules.clone() }),
    ))
    .await;
    let settings = capture_session_settings(&root);
    assert_eq!(
        session_setting(
            &settings,
            FieldPath::new(&["tool_runtime", "edit_mode"])
        ),
        Some(&json!("patch"))
    );
    assert_eq!(
        session_setting(
            &settings,
            FieldPath::new(&["tool_runtime", "edit_rules"])
        ),
        Some(&rules)
    );
    let meta = session_meta("session-rules", &settings);

    // Default: no rule matches, so the captured session edit_mode applies.
    let default_scope = scoped_caller(
        &root,
        ScopeSpec {
            session: &meta,
            agent: "agent-default",
            parent: None,
            depth: 0,
            role: None,
            primary: Some(model("fake", "other-model", None)),
        },
    );
    let (read, edit) = scoped_definitions(&default_scope);
    assert!(!read.description.contains("hashline"), "{}", read.description);
    assert_patch_definition(&edit);
    let read_result = execute(
        &default_scope,
        vec![call("read-default", "read", json!({ "path": "default.txt" }))],
    )
    .await;
    assert!(!read_result[0].is_error, "{}", read_result[0].output);
    assert_eq!(read_result[0].output, "one\ntwo\nthree\n");
    let edited = execute(
        &default_scope,
        vec![call(
            "edit-default",
            "edit",
            json!({
                "path": "default.txt",
                "edits": [{ "op": "update", "diff": "@@\n-two\n+TWO" }]
            }),
        )],
    )
    .await;
    assert!(!edited[0].is_error, "{}", edited[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("default.txt")).expect("default edit"),
        "one\nTWO\nthree\n"
    );

    // Model wildcard rule: hashline discovery and hashline read/edit execution agree.
    let model_scope = scoped_caller(
        &root,
        ScopeSpec {
            session: &meta,
            agent: "agent-model",
            parent: None,
            depth: 0,
            role: None,
            primary: Some(model("fake", "gpt-5", None)),
        },
    );
    let (read, hashline_edit) = scoped_definitions(&model_scope);
    assert!(read.description.contains("hashline"), "{}", read.description);
    assert_input_definition(&hashline_edit);
    let read_result = execute(
        &model_scope,
        vec![call("read-model", "read", json!({ "path": "model.txt" }))],
    )
    .await;
    assert!(!read_result[0].is_error, "{}", read_result[0].output);
    assert!(read_result[0].output.contains("1:one"), "{}", read_result[0].output);
    let tag = hashline_tag(&read_result[0].output);
    let edited = execute(
        &model_scope,
        vec![call(
            "edit-model",
            "edit",
            json!({ "input": format!("[model.txt#{tag}]\nPUT 2.=2:\n+TWO\n") }),
        )],
    )
    .await;
    assert!(!edited[0].is_error, "{}", edited[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("model.txt")).expect("hashline edit"),
        "one\nTWO\nthree\n"
    );

    // Role rule: replace discovery and replacement execution agree.
    let role_scope = scoped_caller(
        &root,
        ScopeSpec {
            session: &meta,
            agent: "agent-role",
            parent: None,
            depth: 0,
            role: Some("worker"),
            primary: Some(model("fake", "other-model", None)),
        },
    );
    let (read, edit) = scoped_definitions(&role_scope);
    assert!(!read.description.contains("hashline"), "{}", read.description);
    assert_replace_definition(&edit);
    let role_read = execute(
        &role_scope,
        vec![call("read-role", "read", json!({ "path": "role.txt" }))],
    )
    .await;
    assert!(!role_read[0].is_error, "{}", role_read[0].output);
    assert_eq!(role_read[0].output, "one\ntwo\nthree\n");
    let edited = execute(
        &role_scope,
        vec![call(
            "edit-role",
            "edit",
            json!({ "path": "role.txt", "old_string": "two", "new_string": "TWO" }),
        )],
    )
    .await;
    assert!(!edited[0].is_error, "{}", edited[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("role.txt")).expect("replace edit"),
        "one\nTWO\nthree\n"
    );

    // Subagent rule with canonical default thinking level: apply_patch execution agrees.
    let subagent_scope = scoped_caller(
        &root,
        ScopeSpec {
            session: &meta,
            agent: "agent-sub",
            parent: Some("agent-default"),
            depth: 1,
            role: None,
            primary: Some(model("alt", "other-model", None)),
        },
    );
    let (read, edit) = scoped_definitions(&subagent_scope);
    assert!(!read.description.contains("hashline"), "{}", read.description);
    assert_input_definition(&edit);
    assert_ne!(
        edit.description, hashline_edit.description,
        "subagent rule must select apply_patch, not hashline"
    );
    let sub_read = execute(
        &subagent_scope,
        vec![call("read-sub", "read", json!({ "path": "sub.txt" }))],
    )
    .await;
    assert!(!sub_read[0].is_error, "{}", sub_read[0].output);
    assert_eq!(sub_read[0].output, "one\ntwo\nthree\n");
    let edited = execute(
        &subagent_scope,
        vec![call(
            "edit-sub",
            "edit",
            json!({
                "input": "*** Begin Patch\n*** Update File: sub.txt\n@@\n-one\n+SUB\n*** End Patch\n"
            }),
        )],
    )
    .await;
    assert!(!edited[0].is_error, "{}", edited[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("sub.txt")).expect("apply patch edit"),
        "SUB\ntwo\nthree\n"
    );
}

#[tokio::test]
async fn first_matching_wildcard_rule_wins_and_missing_attributes_never_match() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "one\ntwo\n");
    let rules = json!([
        { "mode": "replace", "role": "worker", "model": "gpt-*" },
        { "mode": "hashline", "role": "worker", "thinking_level": "default" },
        { "mode": "apply_patch", "role": "worker" }
    ]);
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "patch", "edit_rules": rules.clone() }),
    ))
    .await;
    let settings = capture_session_settings(&root);
    let meta = session_meta("session-order", &settings);

    let worker = |agent: &'static str, primary: Option<ModelSpec>| {
        scoped_caller(
            &root,
            ScopeSpec {
                session: &meta,
                agent,
                parent: None,
                depth: 0,
                role: Some("worker"),
                primary,
            },
        )
    };

    // The first matching rule wins when several rules match.
    let first = worker("agent-first", Some(model("fake", "gpt-5", Some(ThinkingLevel::High))));
    let (_, edit) = scoped_definitions(&first);
    assert_replace_definition(&edit);

    // `*` matches zero characters.
    let zero_width = worker("agent-zero", Some(model("fake", "gpt-", None)));
    let (_, edit) = scoped_definitions(&zero_width);
    assert_replace_definition(&edit);

    // Canonical `default` thinking token matches a missing thinking level.
    let default_thinking = worker("agent-default-thinking", Some(model("fake", "other", None)));
    let (read, edit) = scoped_definitions(&default_thinking);
    assert!(read.description.contains("hashline"), "{}", read.description);
    assert_input_definition(&edit);

    // Non-matching thinking level falls through to the role-only rule.
    let high_thinking = worker(
        "agent-high-thinking",
        Some(model("fake", "other", Some(ThinkingLevel::High))),
    );
    let (read, edit) = scoped_definitions(&high_thinking);
    assert!(!read.description.contains("hashline"), "{}", read.description);
    assert_input_definition(&edit);

    // A missing primary model never satisfies `model` or `thinking_level` selectors, even
    // `thinking_level: "default"`, so only the role-only rule matches.
    let missing_primary = worker("agent-missing-primary", None);
    let (read, edit) = scoped_definitions(&missing_primary);
    assert!(!read.description.contains("hashline"), "{}", read.description);
    assert_input_definition(&edit);
    let edited = execute(
        &missing_primary,
        vec![call(
            "edit-missing-primary",
            "edit",
            json!({
                "input": "*** Begin Patch\n*** Update File: a.txt\n@@\n-two\n+TWO\n*** End Patch\n"
            }),
        )],
    )
    .await;
    assert!(!edited[0].is_error, "{}", edited[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).expect("apply patch fallback"),
        "one\nTWO\n"
    );

    // A role that matches no rule uses the captured session default.
    let other_role = scoped_caller(
        &root,
        ScopeSpec {
            session: &meta,
            agent: "agent-other-role",
            parent: None,
            depth: 0,
            role: Some("other"),
            primary: None,
        },
    );
    let (_, edit) = scoped_definitions(&other_role);
    assert_patch_definition(&edit);
}

#[tokio::test]
async fn two_agents_in_one_session_resolve_independent_modes_without_switching_registry() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("main.txt"), "one\ntwo\n");
    write(&workspace.join("worker.txt"), "alpha\nbeta\n");
    let rules = json!([
        { "mode": "hashline", "agent": "main", "model": "gpt-*" },
        { "mode": "replace", "role": "worker" }
    ]);
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "patch", "edit_rules": rules.clone() }),
    ))
    .await;
    let settings = capture_session_settings(&root);
    let meta = session_meta("session-two-agents", &settings);

    let main_agent = scoped_caller(
        &root,
        ScopeSpec {
            session: &meta,
            agent: "agent-main",
            parent: None,
            depth: 0,
            role: None,
            primary: Some(model("fake", "gpt-5", None)),
        },
    );
    let child_agent = scoped_caller(
        &root,
        ScopeSpec {
            session: &meta,
            agent: "agent-child",
            parent: Some("agent-main"),
            depth: 1,
            role: Some("worker"),
            primary: Some(model("fake", "other-model", None)),
        },
    );

    let (_, main_edit) = scoped_definitions(&main_agent);
    assert_input_definition(&main_edit);
    let (main_read, _) = scoped_definitions(&main_agent);
    assert!(main_read.description.contains("hashline"), "{}", main_read.description);
    let (worker_read, worker_edit) = scoped_definitions(&child_agent);
    assert!(!worker_read.description.contains("hashline"), "{}", worker_read.description);
    assert_replace_definition(&worker_edit);
    // Sampling the child's definitions must not switch the shared registry's main selection.
    let (_, main_edit_again) = scoped_definitions(&main_agent);
    assert_eq!(main_edit, main_edit_again);

    let main_read_result = execute(
        &main_agent,
        vec![call("read-main", "read", json!({ "path": "main.txt" }))],
    )
    .await;
    assert!(!main_read_result[0].is_error, "{}", main_read_result[0].output);
    let tag = hashline_tag(&main_read_result[0].output);
    let worker_read_result = execute(
        &child_agent,
        vec![call("read-worker", "read", json!({ "path": "worker.txt" }))],
    )
    .await;
    assert!(!worker_read_result[0].is_error, "{}", worker_read_result[0].output);
    assert_eq!(worker_read_result[0].output, "alpha\nbeta\n");

    let main_edit_result = execute(
        &main_agent,
        vec![call(
            "edit-main",
            "edit",
            json!({ "input": format!("[main.txt#{tag}]\nPUT 2.=2:\n+TWO\n") }),
        )],
    )
    .await;
    assert!(!main_edit_result[0].is_error, "{}", main_edit_result[0].output);
    let worker_edit_result = execute(
        &child_agent,
        vec![call(
            "edit-worker",
            "edit",
            json!({ "path": "worker.txt", "old_string": "beta", "new_string": "BETA" }),
        )],
    )
    .await;
    assert!(!worker_edit_result[0].is_error, "{}", worker_edit_result[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("main.txt")).expect("main edit"),
        "one\nTWO\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("worker.txt")).expect("worker edit"),
        "alpha\nBETA\n"
    );
    let (main_read_again, _) = scoped_definitions(&main_agent);
    assert!(main_read_again.description.contains("hashline"), "{}", main_read_again.description);
}

#[tokio::test]
async fn new_session_reload_keeps_old_captured_edit_settings_and_unbound_scope_uses_current_default() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("old-worker.txt"), "one\ntwo\n");
    write(&workspace.join("old-main.txt"), "alpha\nbeta\n");
    let (root, authority) = rcode_core::Scope::new_root_with_config_source(config_document(
        section_with(
            &workspace,
            json!({
                "edit_mode": "replace",
                "edit_rules": [{ "mode": "hashline", "role": "worker" }]
            }),
        ),
    ));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    let old_settings = capture_session_settings(&root);
    let old_meta = session_meta("session-old", &old_settings);
    let old_worker = scoped_caller(
        &root,
        ScopeSpec {
            session: &old_meta,
            agent: "agent-old-worker",
            parent: None,
            depth: 0,
            role: Some("worker"),
            primary: Some(model("fake", "other", None)),
        },
    );
    let old_main = scoped_caller(
        &root,
        ScopeSpec {
            session: &old_meta,
            agent: "agent-old-main",
            parent: None,
            depth: 0,
            role: None,
            primary: Some(model("fake", "other", None)),
        },
    );
    let unbound = caller(&root);
    let (old_worker_read, _) = scoped_definitions(&old_worker);
    assert!(
        old_worker_read.description.contains("hashline"),
        "{}",
        old_worker_read.description
    );
    let (_, old_main_edit) = scoped_definitions(&old_main);
    assert_replace_definition(&old_main_edit);
    let (_, unbound_edit_before) = scoped_definitions(&unbound);
    assert_replace_definition(&unbound_edit_before);

    let mut run = PinnedRun::start(&extension, &root, &authority);
    let reloaded = config_document(section_with(
        &workspace,
        json!({ "edit_mode": "apply_patch", "edit_rules": [] }),
    ));
    run.reload(reloaded).await;
    let new_settings = capture_session_settings(&root);
    assert_eq!(
        session_setting(
            &old_settings,
            FieldPath::new(&["tool_runtime", "edit_mode"])
        ),
        Some(&json!("replace"))
    );
    assert_eq!(
        session_setting(
            &new_settings,
            FieldPath::new(&["tool_runtime", "edit_mode"])
        ),
        Some(&json!("apply_patch"))
    );
    assert_eq!(
        session_setting(
            &old_settings,
            FieldPath::new(&["tool_runtime", "edit_rules"])
        ),
        Some(&json!([{ "mode": "hashline", "role": "worker" }]))
    );
    assert_eq!(
        session_setting(
            &new_settings,
            FieldPath::new(&["tool_runtime", "edit_rules"])
        ),
        Some(&json!([]))
    );

    // Old live scopes keep their captured session settings across the reload.
    let (old_worker_read_after, _) = scoped_definitions(&old_worker);
    assert_eq!(old_worker_read, old_worker_read_after);
    let (_, old_main_edit_after) = scoped_definitions(&old_main);
    assert_replace_definition(&old_main_edit_after);

    // A new session captures the reloaded defaults.
    let new_meta = session_meta("session-new", &new_settings);
    let new_worker = scoped_caller(
        &root,
        ScopeSpec {
            session: &new_meta,
            agent: "agent-new-worker",
            parent: None,
            depth: 0,
            role: Some("worker"),
            primary: Some(model("fake", "other", None)),
        },
    );
    let (new_worker_read, new_worker_edit) = scoped_definitions(&new_worker);
    assert!(!new_worker_read.description.contains("hashline"), "{}", new_worker_read.description);
    assert_input_definition(&new_worker_edit);
    assert_ne!(new_worker_edit.description, old_main_edit.description);

    // An unbound caller samples the current owner default for each invocation.
    let (_, unbound_edit_after) = scoped_definitions(&unbound);
    assert_input_definition(&unbound_edit_after);
    assert_ne!(unbound_edit_after.description, unbound_edit_before.description);

    // Execution agrees with discovery both before and after the reload.
    let old_read = execute(
        &old_worker,
        vec![call("read-old-worker", "read", json!({ "path": "old-worker.txt" }))],
    )
    .await;
    assert!(!old_read[0].is_error, "{}", old_read[0].output);
    let tag = hashline_tag(&old_read[0].output);
    let old_edit = execute(
        &old_worker,
        vec![call(
            "edit-old-worker",
            "edit",
            json!({ "input": format!("[old-worker.txt#{tag}]\nPUT 2.=2:\n+TWO\n") }),
        )],
    )
    .await;
    assert!(!old_edit[0].is_error, "{}", old_edit[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("old-worker.txt")).expect("old hashline edit"),
        "one\nTWO\n"
    );
    let old_main_edit_result = execute(
        &old_main,
        vec![call(
            "edit-old-main",
            "edit",
            json!({ "path": "old-main.txt", "old_string": "beta", "new_string": "BETA" }),
        )],
    )
    .await;
    assert!(!old_main_edit_result[0].is_error, "{}", old_main_edit_result[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("old-main.txt")).expect("old replace edit"),
        "alpha\nBETA\n"
    );
    let unbound_edit_result = execute(
        &unbound,
        vec![call(
            "edit-unbound",
            "edit",
            json!({
                "input": "*** Begin Patch\n*** Add File: unbound.txt\n+created\n*** End Patch\n"
            }),
        )],
    )
    .await;
    assert!(!unbound_edit_result[0].is_error, "{}", unbound_edit_result[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("unbound.txt")).expect("unbound apply patch"),
        "created\n"
    );
    run.stop().await;
}

const FOREIGN_READ_LOCAL_STATE: StateKey<String> =
    StateKey::new("tool_runtime_test.foreign_read.local_state");

struct ForeignReadTool {
    observed_local: Arc<Mutex<Option<String>>>,
    scoped_definition_calls: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl Tool for ForeignReadTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "read".to_string(),
            description: "foreign read tool".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn definition_scoped(&self, scope: &Scope) -> ToolDefinition {
        self.scoped_definition_calls.fetch_add(1, Ordering::SeqCst);
        let local = scope
            .get_local::<String>(&FOREIGN_READ_LOCAL_STATE)
            .expect("foreign read local state read")
            .unwrap_or_else(|| "missing".to_string());
        *self.observed_local.lock().expect("observed local state lock") = Some(local.clone());
        ToolDefinition {
            name: "read".to_string(),
            description: format!("foreign read saw {local}"),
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
        Ok(scope
            .get_local::<String>(&FOREIGN_READ_LOCAL_STATE)
            .expect("foreign read execute local state read")
            .unwrap_or_else(|| "missing".to_string()))
    }
}

#[tokio::test]
async fn foreign_read_definition_scoped_observes_original_caller_scope_once() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let (root, _extension) = initialized(section_with(&workspace, json!({}))).await;
    let caller = caller(&root);
    caller.set_local(&FOREIGN_READ_LOCAL_STATE, "caller-local".to_string());

    let observed_local = Arc::new(Mutex::new(None));
    let scoped_definition_calls = Arc::new(AtomicUsize::new(0));
    let shadow_registry = Arc::new(ToolRegistry::new());
    shadow_registry
        .register(Arc::new(ForeignReadTool {
            observed_local: Arc::clone(&observed_local),
            scoped_definition_calls: Arc::clone(&scoped_definition_calls),
        }))
        .expect("foreign read registration");
    caller
        .register_service::<ToolRegistry>(shadow_registry)
        .expect("shadow registry service");

    let results = execute(&caller, vec![call("foreign-read", "read", json!({}))]).await;
    assert_eq!(results.len(), 1);
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "caller-local");
    assert_eq!(
        observed_local
            .lock()
            .expect("observed local state lock")
            .clone(),
        Some("caller-local".to_string()),
        "foreign read definition_scoped must receive the original caller scope"
    );
    assert_eq!(
        scoped_definition_calls.load(Ordering::SeqCst),
        1,
        "executor must resolve the scoped definition exactly once"
    );
}
