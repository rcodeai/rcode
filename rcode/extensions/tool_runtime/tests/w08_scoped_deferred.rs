//! W08 scoped deferred resolution (`TOOL-API-03`, `PROTO-API-04`): workspace partitions,
//! global priority, withdrawal, scoped policy mode and model-facing `ws-` route bindings.

mod common;

use async_trait::async_trait;
use common::{call, caller_with_session_directory, execute, init, section_with};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    keys, DeferredToolDeclaration, DeferredToolMode, DeferredToolPresentationPolicy,
    DeferredToolSet, NativeToolSelections, ParamType, ParameterSpec, ProjectedNativeToolSet,
    SessionId, SessionMeta, Tool, ToolCacheEpoch, ToolDefinition,
    ToolPresentationHandle, ToolRegistry, WorkspacePolicy, DYNAMIC_TOOL_BRIDGE_NAME,
    McpInvocationBinding, McpInvocationRoute,
};
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

struct ScopedProbe {
    definition: ToolDefinition,
    tag: &'static str,
    calls: AtomicUsize,
    routes: Mutex<Vec<(McpInvocationRoute, String, String)>>,
}

impl ScopedProbe {
    fn new(name: &str, tag: &'static str) -> Arc<Self> {
        Arc::new(Self {
            definition: ToolDefinition {
                name: name.to_string(),
                description: format!("scoped probe {tag}"),
                parameters: vec![ParameterSpec {
                    name: "tag".to_string(),
                    description: "tag".to_string(),
                    param_type: ParamType::String,
                    required: false,
                    default: Some(json!("default")),
                }],
                raw_json_schema: None,
            },
            tag,
            calls: AtomicUsize::new(0),
            routes: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl Tool for ScopedProbe {
    fn definition(&self) -> ToolDefinition {
        self.definition.clone()
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _policy: &WorkspacePolicy,
        _args: Map<String, Value>,
    ) -> CoreResult<String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(format!("ok-{}", self.tag))
    }

    async fn execute_with_route(
        &self,
        _scope: &Scope,
        _policy: &WorkspacePolicy,
        _args: Map<String, Value>,
        presentation: ToolPresentationHandle,
        route_binding: Option<McpInvocationBinding>,
    ) -> CoreResult<String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(binding) = route_binding {
            self.routes.lock().unwrap().push((
                binding.route(),
                self.definition.name.clone(),
                presentation.snapshot().name,
            ));
        }
        Ok(format!("ok-{}", self.tag))
    }
}

fn decl_for(tool: &Arc<ScopedProbe>) -> DeferredToolDeclaration {
    let erased: Arc<dyn Tool> = tool.clone();
    DeferredToolDeclaration::new(erased, tool.definition()).unwrap()
}

fn workspace_policy_for(dir: &Path) -> WorkspacePolicy {
    common::policy(vec![dir.to_path_buf()], dir.to_path_buf(), 5_000, 4_096)
}

fn prepare_native_caller(
    root: &Scope,
    dir: Option<PathBuf>,
    selections: &NativeToolSelections,
    selected_name: &str,
    epoch_defs: Vec<ToolDefinition>,
) -> Scope {
    let caller = caller_with_session_directory(root, dir.clone());
    let policy_dir = dir.unwrap_or_else(|| root.get_inherited(&keys::WORKSPACE_POLICY).unwrap().unwrap().workspace_root);
    caller.set_local(&keys::WORKSPACE_POLICY, workspace_policy_for(&policy_dir));
    caller.set_local(&keys::NATIVE_TOOL_SELECTIONS, selections.clone());
    let snap = selections.snapshot();
    let selection = snap.get(selected_name).unwrap().clone();
    caller.set_local(
        &keys::TOOL_PROJECTED_NATIVE,
        ProjectedNativeToolSet::new(vec![selection]).unwrap(),
    );
    let generation = root.require_service::<ToolRegistry>().unwrap().generation();
    caller.set_local(
        &keys::TOOL_CACHE_EPOCH,
        ToolCacheEpoch::new(1, generation, epoch_defs).unwrap(),
    );
    caller
}

#[tokio::test]
async fn w08_scoped_deferred_isolation_withdrawal_and_global_priority() {
    let tmp = TempDir::new().unwrap();
    let root = Scope::new_root(config_document_for(tmp.path()));
    let _extension = init(&root).await;
    let registry = common::registry(&root);
    let deferred = DeferredToolSet::new();
    root.set_local(&keys::TOOL_DEFERRED, deferred.clone());

    let dir_a = tmp.path().join("ws-a");
    let dir_b = tmp.path().join("ws-b");
    std::fs::create_dir_all(&dir_a).unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();

    let tool_a = ScopedProbe::new("ws-same", "A");
    let tool_b = ScopedProbe::new("ws-same", "B");
    let decl_a = decl_for(&tool_a);
    let decl_b = decl_for(&tool_b);

    let raw_owner_a = deferred.create_scoped_owner(&dir_a);
    let token_a = deferred
        .replace_owner(&registry, &raw_owner_a, vec![decl_a.clone()])
        .unwrap();
    let raw_owner_b = deferred.create_scoped_owner(&dir_b);
    let token_b = deferred
        .replace_owner(&registry, &raw_owner_b, vec![decl_b.clone()])
        .unwrap();

    assert!(deferred.get("ws-same").is_none(), "bare get is global-only");
    assert!(deferred.snapshot().get("ws-same").is_none());

    let selections_a = NativeToolSelections::new(SessionId::new("session-1"));
    selections_a.select(&decl_a, None).unwrap();
    let selections_b = NativeToolSelections::new(SessionId::new("session-1"));
    selections_b.select(&decl_b, None).unwrap();

    let caller_a = prepare_native_caller(
        &root,
        Some(dir_a.clone()),
        &selections_a,
        "ws-same",
        vec![tool_a.definition()],
    );
    let caller_b = prepare_native_caller(
        &root,
        Some(dir_b.clone()),
        &selections_b,
        "ws-same",
        vec![tool_b.definition()],
    );

    let result_a = execute(&caller_a, vec![call("a1", "ws-same", json!({"tag": "a"}))]).await;
    assert!(!result_a[0].is_error, "{}", result_a[0].output);
    assert_eq!(result_a[0].output, "ok-A");
    let result_b = execute(&caller_b, vec![call("b1", "ws-same", json!({"tag": "b"}))]).await;
    assert!(!result_b[0].is_error, "{}", result_b[0].output);
    assert_eq!(result_b[0].output, "ok-B");
    assert_eq!(tool_a.calls.load(Ordering::SeqCst), 1);
    assert_eq!(tool_b.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        tool_a.routes.lock().unwrap().as_slice(),
        &[(McpInvocationRoute::Native, "ws-same".to_string(), "ws-same".to_string())]
    );
    assert_eq!(
        tool_b.routes.lock().unwrap().as_slice(),
        &[(McpInvocationRoute::Native, "ws-same".to_string(), "ws-same".to_string())]
    );

    // Stale pre-replace owner token cannot clear partition A.
    assert!(deferred.replace_owner(&registry, &raw_owner_a, vec![]).is_err());

    // `directory = None` scope never sees workspace-scoped declarations.
    let caller_none = prepare_native_caller(
        &root,
        None,
        &selections_a,
        "ws-same",
        vec![tool_a.definition()],
    );
    assert!(deferred.get_for_scope(&caller_none, "ws-same").is_none());
    let none_result = execute(&caller_none, vec![call("n1", "ws-same", json!({}))]).await;
    assert!(none_result[0].is_error);
    assert_eq!(tool_a.calls.load(Ordering::SeqCst), 1);

    // Withdrawing A's partition revokes A immediately without affecting B.
    deferred.replace_owner(&registry, &token_a, vec![]).unwrap();
    let after_withdraw_a = execute(&caller_a, vec![call("a2", "ws-same", json!({}))]).await;
    assert!(after_withdraw_a[0].is_error);
    assert_eq!(tool_a.calls.load(Ordering::SeqCst), 1);
    let still_b = execute(&caller_b, vec![call("b2", "ws-same", json!({}))]).await;
    assert!(!still_b[0].is_error, "{}", still_b[0].output);
    assert_eq!(tool_b.calls.load(Ordering::SeqCst), 2);

    // A late global publication of the same name succeeds and wins `snapshot_for_scope`
    // without evicting or mutating B's partition; stale P pinned to B's version fails closed.
    let global_tool = ScopedProbe::new("ws-same", "G");
    let global_decl = decl_for(&global_tool);
    let global_owner = deferred.create_owner();
    deferred
        .replace_owner(&registry, &global_owner, vec![global_decl.clone()])
        .unwrap();
    let for_b = deferred.get_for_scope(&caller_b, "ws-same").unwrap();
    assert_eq!(for_b.version(), global_decl.version());
    let after_global_b = execute(&caller_b, vec![call("b3", "ws-same", json!({}))]).await;
    assert!(after_global_b[0].is_error);
    assert_eq!(tool_b.calls.load(Ordering::SeqCst), 2);
    assert_eq!(global_tool.calls.load(Ordering::SeqCst), 0);

    // The global name resolves normally for a directory-less caller.
    let global_selections = NativeToolSelections::new(SessionId::new("session-1"));
    global_selections.select(&global_decl, None).unwrap();
    let global_caller = prepare_native_caller(
        &root,
        None,
        &global_selections,
        "ws-same",
        vec![global_tool.definition()],
    );
    let global_res = execute(&global_caller, vec![call("g1", "ws-same", json!({}))]).await;
    assert!(!global_res[0].is_error, "{}", global_res[0].output);
    assert_eq!(global_tool.calls.load(Ordering::SeqCst), 1);
    drop(token_b);
}

fn config_document_for(workspace: &Path) -> rcode_core::ConfigDocument {
    common::config_document(section_with(
        workspace,
        json!({"enable_bgtask": false, "enable_dynamic_tool": true}),
    ))
}

struct ScopeModePolicy {
    seen: Mutex<Vec<(Option<PathBuf>, String)>>,
    unscoped: AtomicUsize,
}

impl DeferredToolPresentationPolicy for ScopeModePolicy {
    fn tool_mode(&self, _name: &str) -> DeferredToolMode {
        self.unscoped.fetch_add(1, Ordering::SeqCst);
        DeferredToolMode::Native
    }

    fn tool_mode_for_scope(&self, scope: &Scope, deferred_name: &str) -> DeferredToolMode {
        let directory = scope
            .get_inherited::<SessionMeta>(&keys::SESSION_META)
            .ok()
            .flatten()
            .and_then(|meta| meta.directory);
        self.seen
            .lock()
            .unwrap()
            .push((directory.clone(), deferred_name.to_string()));
        if directory
            .as_ref()
            .and_then(|dir| dir.file_name())
            .is_some_and(|name| name == "ws-mode-b")
        {
            DeferredToolMode::Dynamic
        } else {
            DeferredToolMode::Auto
        }
    }

    fn always_show_schema(&self) -> bool {
        false
    }
}

#[tokio::test]
async fn w08_tool_mode_for_scope_and_bridge_keep_model_facing_name() {
    let tmp = TempDir::new().unwrap();
    let root = Scope::new_root(config_document_for(tmp.path()));
    let _extension = init(&root).await;
    let registry = common::registry(&root);
    let policy = Arc::new(ScopeModePolicy {
        seen: Mutex::new(Vec::new()),
        unscoped: AtomicUsize::new(0),
    });
    let policy_service: Arc<dyn DeferredToolPresentationPolicy> = policy.clone();
    root.register_service::<dyn DeferredToolPresentationPolicy>(policy_service)
        .unwrap();

    let deferred = DeferredToolSet::new();
    root.set_local(&keys::TOOL_DEFERRED, deferred.clone());
    let dir_a = tmp.path().join("ws-mode-a");
    let dir_b = tmp.path().join("ws-mode-b");
    std::fs::create_dir_all(&dir_a).unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();

    let tool_a = ScopedProbe::new("ws-same", "A");
    let tool_b = ScopedProbe::new("ws-same", "B");
    let decl_a = decl_for(&tool_a);
    let decl_b = decl_for(&tool_b);
    let owner_a = deferred.create_scoped_owner(&dir_a);
    deferred.replace_owner(&registry, &owner_a, vec![decl_a.clone()]).unwrap();
    let owner_b = deferred.create_scoped_owner(&dir_b);
    deferred.replace_owner(&registry, &owner_b, vec![decl_b.clone()]).unwrap();

    let selections_a = NativeToolSelections::new(SessionId::new("session-1"));
    selections_a.select(&decl_a, None).unwrap();
    let selections_b = NativeToolSelections::new(SessionId::new("session-1"));
    selections_b.select(&decl_b, None).unwrap();

    // Native path: A's scoped policy mode (Auto) admits native; B's (Dynamic) rejects it.
    let native_a = prepare_native_caller(
        &root,
        Some(dir_a.clone()),
        &selections_a,
        "ws-same",
        vec![tool_a.definition()],
    );
    assert!(!execute(&native_a, vec![call("na", "ws-same", json!({}))]).await[0].is_error);

    let native_b = prepare_native_caller(
        &root,
        Some(dir_b.clone()),
        &selections_b,
        "ws-same",
        vec![tool_b.definition()],
    );
    assert!(execute(&native_b, vec![call("nb", "ws-same", json!({}))]).await[0].is_error);
    assert_eq!(tool_a.calls.load(Ordering::SeqCst), 1);
    assert_eq!(tool_b.calls.load(Ordering::SeqCst), 0);

    // Bridge path on B: Dynamic mode admits `ws-same` under its exact model-facing name.
    let bridge_caller = caller_with_session_directory(&root, Some(dir_b.clone()));
    bridge_caller.set_local(&keys::WORKSPACE_POLICY, workspace_policy_for(&dir_b));
    bridge_caller.set_local(&keys::NATIVE_TOOL_SELECTIONS, selections_b.clone());
    let bridge_def = registry
        .definitions(None)
        .into_iter()
        .find(|def| def.name == DYNAMIC_TOOL_BRIDGE_NAME)
        .expect("bridge definition");
    bridge_caller.set_local(
        &keys::TOOL_CACHE_EPOCH,
        ToolCacheEpoch::new(1, registry.generation(), vec![bridge_def]).unwrap(),
    );
    let bridged = execute(
        &bridge_caller,
        vec![call(
            "bb",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({"name": "ws-same", "arguments": {"tag": "bridged"}}),
        )],
    )
    .await;
    assert!(!bridged[0].is_error, "{}", bridged[0].output);
    assert_eq!(tool_b.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        tool_b.routes.lock().unwrap().as_slice(),
        &[(McpInvocationRoute::Bridge, "ws-same".to_string(), DYNAMIC_TOOL_BRIDGE_NAME.to_string())]
    );

    assert_eq!(policy.unscoped.load(Ordering::SeqCst), 0, "unscoped tool_mode never called");
    let seen = policy.seen.lock().unwrap();
    assert!(seen.iter().any(|(dir, name)| dir.as_ref() == Some(&dir_a) && name == "ws-same"));
    assert!(seen.iter().any(|(dir, name)| dir.as_ref() == Some(&dir_b) && name == "ws-same"));
}
