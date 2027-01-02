//! Offline `TOOL-ACC-19` / `TOOL-ACC-20` acceptance for selected native/bridge routing,
//! route bindings, raw error classification, handoff receipts and detail-read selection.

mod common;

use async_trait::async_trait;
use common::{call, caller, config_document, execute, init, section, section_with};
use rcode_core::{CoreError, CoreResult, Extension, Scope};
use rcode_protocol::{
    keys, DeferredToolDeclaration, DeferredToolMode, DeferredToolPresentationPolicy,
    DeferredToolSelectionAuthority, DeferredToolSet, FileAction, McpInvocationRoute,
    McpInvocationBinding, NativeToolSelections, ParamType, ParameterSpec,
    ProjectedNativeToolSet, Tool, ToolCacheEpoch, ToolCallRequest, ToolCallResult, ToolDefinition,
    ToolHandoffReceipt, ToolPresentationHandle, ToolRegistry, VirtualFileCommit,
    VirtualFileCommitResult, VirtualFileProvider, VirtualFileRegistry, VirtualFileRequest,
    VirtualFileSnapshot, VirtualFileVersion, WorkspacePolicy, DYNAMIC_TOOL_BRIDGE_NAME,
};
use serde_json::{json, Map, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

const PROBE_NORMAL: usize = 0;
const PROBE_KNOWN_THEN_HANG: usize = 1;
const PROBE_UNKNOWN_AFTER_WRITE_THEN_HANG: usize = 2;

struct ProbeDropUnknown {
    receipt: Option<ToolHandoffReceipt>,
    call_id: String,
    call_name: String,
}

impl Drop for ProbeDropUnknown {
    fn drop(&mut self) {
        let Some(receipt) = self.receipt.take() else {
            return;
        };
        let _ = receipt.try_settle(ToolCallResult {
            call_id: self.call_id.clone(),
            name: self.call_name.clone(),
            output: "outcome-unknown".to_string(),
            is_error: true,
            truncated: false,
            images: Vec::new(),
        });
    }
}

struct ProbeTool {
    name: String,
    calls: AtomicUsize,
    bindings: Mutex<Vec<Option<(McpInvocationRoute, String, [u8; 32])>>>,
    last_args: Mutex<Option<Map<String, Value>>>,
    raw_error: bool,
    behavior: AtomicUsize,
}

impl ProbeTool {
    fn new(name: &str, raw_error: bool) -> Self {
        Self {
            name: name.to_string(),
            calls: AtomicUsize::new(0),
            bindings: Mutex::new(Vec::new()),
            last_args: Mutex::new(None),
            raw_error,
            behavior: AtomicUsize::new(PROBE_NORMAL),
        }
    }

    fn set_behavior(&self, behavior: usize) {
        self.behavior.store(behavior, Ordering::SeqCst);
    }

    fn def(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.clone(),
            description: "probe deferred".to_string(),
            parameters: vec![ParameterSpec {
                name: "tag".to_string(),
                description: "tag".to_string(),
                param_type: ParamType::String,
                required: false,
                default: Some(json!("default")),
            }],
            raw_json_schema: None,
        }
    }
}

#[async_trait]
impl Tool for ProbeTool {
    fn definition(&self) -> ToolDefinition {
        self.def()
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _policy: &WorkspacePolicy,
        _args: Map<String, Value>,
    ) -> CoreResult<String> {
        Ok("direct".to_string())
    }

    async fn execute_with_route(
        &self,
        scope: &Scope,
        _policy: &WorkspacePolicy,
        args: Map<String, Value>,
        presentation: ToolPresentationHandle,
        route_binding: Option<McpInvocationBinding>,
    ) -> CoreResult<String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.last_args.lock().unwrap() = Some(args);
        let presentation_name = presentation.snapshot().name;
        self.bindings.lock().unwrap().push(route_binding.as_ref().map(|binding| {
            (binding.route(), binding.call_id().to_string(), *binding.arguments_digest())
        }));
        match self.behavior.load(Ordering::SeqCst) {
            PROBE_KNOWN_THEN_HANG => {
                let binding = route_binding.expect("route binding for interruption probe");
                let receipt = scope
                    .get_inherited::<ToolHandoffReceipt>(&keys::TOOL_HANDOFF_RECEIPT)
                    .ok()
                    .flatten();
                if let Some(receipt) = receipt {
                    let _ = receipt.try_settle(ToolCallResult {
                        call_id: binding.call_id().to_owned(),
                        name: presentation_name,
                        output: "known-result".to_string(),
                        is_error: false,
                        truncated: false,
                        images: Vec::new(),
                    });
                }
                std::future::pending::<()>().await;
                unreachable!()
            }
            PROBE_UNKNOWN_AFTER_WRITE_THEN_HANG => {
                let binding = route_binding.expect("route binding for interruption probe");
                let _guard = ProbeDropUnknown {
                    receipt: scope
                        .get_inherited::<ToolHandoffReceipt>(&keys::TOOL_HANDOFF_RECEIPT)
                        .ok()
                        .flatten(),
                    call_id: binding.call_id().to_owned(),
                    call_name: presentation_name,
                };
                std::future::pending::<()>().await;
                unreachable!()
            }
            _ => {
                if self.raw_error {
                    Ok(format!("RAW_ERROR:{}", "x".repeat(500)))
                } else {
                    Ok("probe-ok".to_string())
                }
            }
        }
    }

    fn output_is_error(&self, output: &str) -> bool {
        output.starts_with("RAW_ERROR:")
    }
}

struct ModePolicy(Mutex<DeferredToolMode>);

impl DeferredToolPresentationPolicy for ModePolicy {
    fn tool_mode(&self, _name: &str) -> DeferredToolMode {
        *self.0.lock().unwrap()
    }
    fn always_show_schema(&self) -> bool {
        false
    }
}

#[allow(clippy::type_complexity)]
async fn setup_deferred(
    workspace: PathBuf,
    max_output_chars: usize,
    raw_error: bool,
) -> (
    Scope,
    Arc<dyn Extension>,
    Arc<ToolRegistry>,
    Arc<ProbeTool>,
    DeferredToolSet,
    NativeToolSelections,
    Arc<ModePolicy>,
) {
    let overrides = json!({"enable_bgtask": false, "enable_dynamic_tool": true});
    let root = Scope::new_root(config_document(section_with(&workspace, overrides)));
    let extension = init(&root).await;
    let mut root_policy = common::workspace_policy(&root);
    root_policy.max_output_chars = max_output_chars;
    root.set_local(&keys::WORKSPACE_POLICY, root_policy);
    let policy = Arc::new(ModePolicy(Mutex::new(DeferredToolMode::Auto)));
    let policy_service: Arc<dyn DeferredToolPresentationPolicy> = policy.clone();
    root.register_service::<dyn DeferredToolPresentationPolicy>(policy_service)
        .unwrap();

    let registry = common::registry(&root);
    let probe = Arc::new(ProbeTool::new("mcp_alpha", raw_error));
    let tool: Arc<dyn Tool> = probe.clone();
    let decl = DeferredToolDeclaration::new(tool, probe.def()).unwrap();
    let deferred = DeferredToolSet::new();
    let owner = deferred.create_owner();
    deferred.replace_owner(&registry, &owner, vec![decl]).unwrap();
    let selections = NativeToolSelections::new(rcode_protocol::SessionId::new("session-1"));
    selections
        .select(&deferred.get("mcp_alpha").unwrap(), None)
        .unwrap();
    root.set_local(&keys::TOOL_DEFERRED, deferred.clone());
    root.set_local(&keys::NATIVE_TOOL_SELECTIONS, selections.clone());
    (root, extension, registry, probe, deferred, selections, policy)
}

fn workspace_policy(workspace: PathBuf, max_output_chars: usize) -> WorkspacePolicy {
    common::policy(
        vec![workspace.clone()],
        workspace,
        5_000,
        max_output_chars,
    )
}

fn bridge_epoch(registry: &ToolRegistry) -> ToolCacheEpoch {
    let def = registry
        .definitions(None)
        .into_iter()
        .find(|def| def.name == DYNAMIC_TOOL_BRIDGE_NAME)
        .expect("bridge definition");
    ToolCacheEpoch::new(1, registry.generation(), vec![def]).unwrap()
}

#[tokio::test]
async fn selected_native_and_bridge_admission_and_route_binding() {
    let tmp = TempDir::new().unwrap();
    let (root, _extension, registry, probe, _deferred, selections, policy) =
        setup_deferred(tmp.path().to_path_buf(), 4096, false).await;
    let ws_policy = workspace_policy(tmp.path().to_path_buf(), 4096);

    let unprojected = caller(&root);
    unprojected.set_local(&keys::WORKSPACE_POLICY, ws_policy.clone());
    unprojected.set_local(&keys::TOOL_CACHE_EPOCH, bridge_epoch(&registry));
    let result = execute(&unprojected, vec![call("u1", "mcp_alpha", json!({"tag": "x"}))]).await;
    assert!(result[0].is_error);
    assert_eq!(probe.calls.load(Ordering::SeqCst), 0);

    let native_caller = caller(&root);
    native_caller.set_local(&keys::WORKSPACE_POLICY, ws_policy.clone());
    let sel = selections.snapshot().get("mcp_alpha").unwrap().clone();
    native_caller.set_local(
        &keys::TOOL_PROJECTED_NATIVE,
        ProjectedNativeToolSet::new(vec![sel]).unwrap(),
    );
    native_caller.set_local(
        &keys::TOOL_CACHE_EPOCH,
        ToolCacheEpoch::new(1, registry.generation(), vec![probe.def()]).unwrap(),
    );
    let native = execute(&native_caller, vec![call("n1", "mcp_alpha", json!({"tag": "n"}))]).await;
    assert!(!native[0].is_error, "{}", native[0].output);
    {
        let bindings = probe.bindings.lock().unwrap();
        let last = bindings.last().unwrap().clone().unwrap();
        assert_eq!(last.0, McpInvocationRoute::Native);
        assert_eq!(last.1, "n1");
    }
    assert!(!probe
        .last_args
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .contains_key("__rcode_call_id"));

    let bridge_caller = caller(&root);
    bridge_caller.set_local(&keys::WORKSPACE_POLICY, ws_policy);
    bridge_caller.set_local(&keys::TOOL_CACHE_EPOCH, bridge_epoch(&registry));
    let bridged = execute(
        &bridge_caller,
        vec![call(
            "b1",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({"name": "mcp_alpha", "arguments": {"tag": "b"}}),
        )],
    )
    .await;
    assert!(!bridged[0].is_error, "{}", bridged[0].output);
    assert_eq!(bridged[0].name, DYNAMIC_TOOL_BRIDGE_NAME);
    {
        let bindings = probe.bindings.lock().unwrap();
        let last = bindings.last().unwrap().clone().unwrap();
        assert_eq!(last.0, McpInvocationRoute::Bridge);
        assert_eq!(last.1, "b1");
    }

    // Native mode rejects bridge admission; Dynamic mode rejects direct native admission.
    *policy.0.lock().unwrap() = DeferredToolMode::Native;
    let native_mode_bridge = execute(
        &bridge_caller,
        vec![call(
            "b2",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({"name": "mcp_alpha", "arguments": {}}),
        )],
    )
    .await;
    assert!(native_mode_bridge[0].is_error);
    *policy.0.lock().unwrap() = DeferredToolMode::Dynamic;
    let dynamic_native = execute(&native_caller, vec![call("n2", "mcp_alpha", json!({}))]).await;
    assert!(dynamic_native[0].is_error);
}

struct DetailProvider {
    budgets: AtomicUsize,
    seen_budgets: Mutex<Vec<Option<usize>>>,
}

#[async_trait]
impl VirtualFileProvider for DetailProvider {
    async fn read(
        &self,
        _scope: &Scope,
        request: &VirtualFileRequest,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        self.seen_budgets.lock().unwrap().push(request.detail_max_chars);
        Ok(Some(VirtualFileSnapshot {
            text: "{\"name\":\"alpha\",\"schema_ref\":\"mcp://schemas/abc\",\"hint\":\"read full\"}"
                .to_string(),
            version: VirtualFileVersion("version-1".to_string()),
            feedback: None,
        }))
    }

    async fn commit(
        &self,
        _scope: &Scope,
        _request: &VirtualFileRequest,
        _commit: VirtualFileCommit,
    ) -> CoreResult<VirtualFileCommitResult> {
        Err(CoreError::Cancelled)
    }

    async fn default_action(&self, _request: &VirtualFileRequest) -> FileAction {
        FileAction::Allow
    }

    fn detail_read_budget_chars(&self, request: &VirtualFileRequest) -> Option<usize> {
        self.budgets.fetch_add(1, Ordering::SeqCst);
        request
            .path
            .strip_prefix("tools/")
            .filter(|r| !r.is_empty())
            .map(|_| 64)
    }
}

#[derive(Clone, Copy)]
enum AuthorityVerdict {
    Allow,
    Reject,
    Error,
}

struct StubAuthority {
    calls: AtomicUsize,
    verdict: Mutex<AuthorityVerdict>,
}

impl DeferredToolSelectionAuthority for StubAuthority {
    fn confirm_detail_read(
        &self,
        _scope: &Scope,
        _request: &VirtualFileRequest,
        _version: &VirtualFileVersion,
    ) -> CoreResult<bool> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match *self.verdict.lock().unwrap() {
            AuthorityVerdict::Allow => Ok(true),
            AuthorityVerdict::Reject => Ok(false),
            AuthorityVerdict::Error => Err(CoreError::Cancelled),
        }
    }
}

fn read_call(id: &str, path: &str, extra: Value) -> ToolCallRequest {
    let mut args = Map::new();
    args.insert("path".to_string(), Value::String(path.to_string()));
    for (key, value) in extra.as_object().unwrap() {
        args.insert(key.clone(), value.clone());
    }
    ToolCallRequest {
        id: id.to_string(),
        name: "read".to_string(),
        arguments: args,
    }
}

#[tokio::test]
async fn detail_read_selection_and_nonselecting_paths_preserve_output() {
    let tmp = TempDir::new().unwrap();
    let root = Scope::new_root(config_document(section(tmp.path())));
    let _extension = init(&root).await;
    let provider = Arc::new(DetailProvider {
        budgets: AtomicUsize::new(0),
        seen_budgets: Mutex::new(Vec::new()),
    });
    let vfs = root.require_service::<VirtualFileRegistry>().unwrap();
    let _registration = vfs.register("mcp", provider.clone()).unwrap();
    let authority = Arc::new(StubAuthority {
        calls: AtomicUsize::new(0),
        verdict: Mutex::new(AuthorityVerdict::Allow),
    });
    let authority_trait: Arc<dyn DeferredToolSelectionAuthority> = authority.clone();
    root.register_service::<dyn DeferredToolSelectionAuthority>(authority_trait)
        .unwrap();
    root.set_local(
        &keys::NATIVE_TOOL_SELECTIONS,
        NativeToolSelections::new(rcode_protocol::SessionId::new("session-1")),
    );

    let full1 = execute(&caller(&root), vec![read_call("r1", "mcp://tools/abc", json!({}))]).await;
    assert!(!full1[0].is_error, "{}", full1[0].output);
    assert_eq!(authority.calls.load(Ordering::SeqCst), 1);
    assert_eq!(provider.budgets.load(Ordering::SeqCst), 1);
    assert_eq!(provider.seen_budgets.lock().unwrap()[0], Some(64));

    *authority.verdict.lock().unwrap() = AuthorityVerdict::Error;
    let full2 = execute(&caller(&root), vec![read_call("r2", "mcp://tools/abc", json!({}))]).await;
    assert_eq!(full1[0].output, full2[0].output);
    assert_eq!(authority.calls.load(Ordering::SeqCst), 2);

    *authority.verdict.lock().unwrap() = AuthorityVerdict::Reject;
    let schemas = execute(
        &caller(&root),
        vec![read_call("r3", "mcp://schemas/abc", json!({}))],
    )
    .await;
    assert!(!schemas[0].is_error);
    assert_eq!(provider.budgets.load(Ordering::SeqCst), 2);
    assert_eq!(provider.seen_budgets.lock().unwrap().last(), Some(&None));
    assert_eq!(authority.calls.load(Ordering::SeqCst), 2);

    let _ = execute(
        &caller(&root),
        vec![read_call("r4", "mcp://tools/abc", json!({"start_line": 999}))],
    )
    .await;
    assert_eq!(authority.calls.load(Ordering::SeqCst), 2);

    // Budget too small for envelope framing leaves zero real provider excerpt.
    let tiny_policy = workspace_policy(tmp.path().to_path_buf(), 40);
    let tiny_caller = caller(&root);
    tiny_caller.set_local(&keys::WORKSPACE_POLICY, tiny_policy);
    let tiny = execute(&tiny_caller, vec![read_call("r5", "mcp://tools/abc", json!({}))]).await;
    assert!(!tiny[0].is_error);
    assert_eq!(authority.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn raw_error_classification_and_handoff_receipt_first_settlement() {
    let tmp = TempDir::new().unwrap();
    let (root, _extension, registry, probe, _deferred, selections, _policy) =
        setup_deferred(tmp.path().to_path_buf(), 40, true).await;
    let policy = workspace_policy(tmp.path().to_path_buf(), 40);
    let scope = caller(&root);
    scope.set_local(&keys::WORKSPACE_POLICY, policy);
    let sel = selections.snapshot().get("mcp_alpha").unwrap().clone();
    scope.set_local(
        &keys::TOOL_PROJECTED_NATIVE,
        ProjectedNativeToolSet::new(vec![sel]).unwrap(),
    );
    scope.set_local(
        &keys::TOOL_CACHE_EPOCH,
        ToolCacheEpoch::new(1, registry.generation(), vec![probe.def()]).unwrap(),
    );
    let receipt = ToolHandoffReceipt::new();
    scope.set_local(&keys::TOOL_HANDOFF_RECEIPT, receipt.clone());

    let results = execute(&scope, vec![call("err1", "mcp_alpha", json!({}))]).await;
    assert!(results[0].is_error);
    assert!(results[0].truncated);
    assert!(results[0].output.len() <= 40);
    let settled = receipt.outcome("err1").expect("receipt settled");
    assert!(settled.is_error);
    assert!(!receipt.try_settle(results[0].clone()));
}

#[tokio::test]
async fn bridge_interruption_known_result_and_after_write_preserve_outer_identity() {
    let tmp = TempDir::new().unwrap();
    let (root, _extension, registry, probe, _deferred, _selections, _policy) =
        setup_deferred(tmp.path().to_path_buf(), 4096, false).await;
    let mut policy = workspace_policy(tmp.path().to_path_buf(), 4096);
    policy.default_timeout_ms = 80;

    // Known result interrupted by foreground timeout: executor returns the settled receipt
    // entry directly and must still present the outer bridge invocation identity.
    probe.set_behavior(PROBE_KNOWN_THEN_HANG);
    let scope = caller(&root);
    scope.set_local(&keys::WORKSPACE_POLICY, policy.clone());
    scope.set_local(&keys::TOOL_CACHE_EPOCH, bridge_epoch(&registry));
    let receipt = ToolHandoffReceipt::new();
    scope.set_local(&keys::TOOL_HANDOFF_RECEIPT, receipt.clone());
    let results = execute(
        &scope,
        vec![call(
            "bridge-known",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({"name": "mcp_alpha", "arguments": {}}),
        )],
    )
    .await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].call_id, "bridge-known");
    assert_eq!(results[0].name, DYNAMIC_TOOL_BRIDGE_NAME);
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "known-result");
    let known = receipt
        .outcome("bridge-known")
        .expect("known result receipt");
    assert_eq!(known.call_id, "bridge-known");
    assert_eq!(known.name, DYNAMIC_TOOL_BRIDGE_NAME);
    assert_eq!(known.output, "known-result");

    // After handoff with no reply: timeout drops the invocation and its RAII guard settles
    // outcome-unknown under the outer bridge identity.
    probe.set_behavior(PROBE_UNKNOWN_AFTER_WRITE_THEN_HANG);
    let scope2 = caller(&root);
    scope2.set_local(&keys::WORKSPACE_POLICY, policy);
    scope2.set_local(&keys::TOOL_CACHE_EPOCH, bridge_epoch(&registry));
    let receipt2 = ToolHandoffReceipt::new();
    scope2.set_local(&keys::TOOL_HANDOFF_RECEIPT, receipt2.clone());
    let results2 = execute(
        &scope2,
        vec![call(
            "bridge-unknown",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({"name": "mcp_alpha", "arguments": {}}),
        )],
    )
    .await;
    assert_eq!(results2.len(), 1);
    assert_eq!(results2[0].call_id, "bridge-unknown");
    assert_eq!(results2[0].name, DYNAMIC_TOOL_BRIDGE_NAME);
    assert!(results2[0].is_error);
    assert_eq!(results2[0].output, "outcome-unknown");
    let unknown = receipt2
        .outcome("bridge-unknown")
        .expect("outcome-unknown receipt");
    assert_eq!(unknown.call_id, "bridge-unknown");
    assert_eq!(unknown.name, DYNAMIC_TOOL_BRIDGE_NAME);
    assert!(unknown.is_error);
}

#[tokio::test]
async fn disable_dynamic_tool_when_native_available_redirects_by_default_and_allows_when_false() {
    // Default (true): dynamic_tool stays visible, but calling a natively projected deferred tool
    // via dynamic_tool is rejected with a clear instruction to invoke the native tool directly.
    let dir = TempDir::new().unwrap();
    let (root, _ext, registry, probe, _deferred, selections, _mode_policy) =
        setup_deferred(dir.path().to_path_buf(), 4_096, false).await;
    assert!(registry.get(DYNAMIC_TOOL_BRIDGE_NAME).is_some());
    let sel = selections.snapshot().get("mcp_alpha").unwrap().clone();
    let projected = ProjectedNativeToolSet::new(vec![sel]).unwrap();

    let scope = caller(&root);
    scope.set_local(&keys::TOOL_CACHE_EPOCH, bridge_epoch(&registry));
    scope.set_local(&keys::TOOL_PROJECTED_NATIVE, projected);
    let denied = execute(
        &scope,
        vec![call(
            "d-native-default",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({"name": "mcp_alpha", "arguments": {}}),
        )],
    )
    .await;
    assert!(denied[0].is_error);
    assert!(
        denied[0]
            .output
            .contains("tool 'mcp_alpha' is already available natively; invoke 'mcp_alpha' directly instead of dynamic_tool"),
        "unexpected redirect error: {}",
        denied[0].output
    );
    assert_eq!(probe.calls.load(Ordering::SeqCst), 0);

    // Configured false: dynamic_tool stays visible and calling the natively projected Auto-mode
    // deferred tool via dynamic_tool is permitted.
    let overrides = json!({
        "enable_bgtask": false,
        "enable_dynamic_tool": true,
        "disable_dynamic_tool_when_native_available": false
    });
    let root2 = Scope::new_root(config_document(section_with(dir.path(), overrides)));
    let _ext2 = init(&root2).await;
    let mode_policy2: Arc<dyn DeferredToolPresentationPolicy> =
        Arc::new(ModePolicy(Mutex::new(DeferredToolMode::Auto)));
    root2
        .register_service::<dyn DeferredToolPresentationPolicy>(mode_policy2)
        .unwrap();
    let registry2 = common::registry(&root2);
    assert!(registry2.get(DYNAMIC_TOOL_BRIDGE_NAME).is_some());
    let probe2 = Arc::new(ProbeTool::new("mcp_alpha", false));
    let decl2 = DeferredToolDeclaration::new(probe2.clone(), probe2.def()).unwrap();
    let deferred2 = DeferredToolSet::new();
    let owner2 = deferred2.create_owner();
    deferred2.replace_owner(&registry2, &owner2, vec![decl2]).unwrap();
    let selections2 = NativeToolSelections::new(rcode_protocol::SessionId::new("session-1"));
    selections2
        .select(&deferred2.get("mcp_alpha").unwrap(), None)
        .unwrap();
    root2.set_local(&keys::TOOL_DEFERRED, deferred2);
    root2.set_local(&keys::NATIVE_TOOL_SELECTIONS, selections2.clone());
    let sel2 = selections2.snapshot().get("mcp_alpha").unwrap().clone();
    let projected2 = ProjectedNativeToolSet::new(vec![sel2]).unwrap();

    let scope2 = caller(&root2);
    scope2.set_local(&keys::TOOL_CACHE_EPOCH, bridge_epoch(&registry2));
    scope2.set_local(&keys::TOOL_PROJECTED_NATIVE, projected2);
    let allowed = execute(
        &scope2,
        vec![call(
            "d-native-allowed",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({"name": "mcp_alpha", "arguments": {}}),
        )],
    )
    .await;
    assert!(!allowed[0].is_error, "{}", allowed[0].output);
    assert_eq!(probe2.calls.load(Ordering::SeqCst), 1);
    let bindings = probe2.bindings.lock().unwrap();
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0].as_ref().unwrap().0, McpInvocationRoute::Bridge);
}
