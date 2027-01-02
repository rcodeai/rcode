//! `TOOL-ACC-23` focused acceptance for `FieldScope` opt-in, `NextUse` typed workspace consumption,
//! `min` narrowing, capture pinning, cross-workspace isolation, and global-only fallbacks.

mod common;

use async_trait::async_trait;
use common::{
    call, caller_with_session_directory, config_document, execute_named, init, policy,
    register_tool, section_with, workspace_policy,
};
use rcode_config_contract::{
    BindingRegistry, ConfigScope, Disclosure, FieldScope, SourcedConfigRead, SourcedConfigReadInput,
    SourcedConfigReader, WorkspaceLeaseFuture, WorkspaceProjectionSubscription,
};
use rcode_core::{ConfigDocument, ConfigPath, ConfigSnapshot, CoreResult, Scope};
use rcode_protocol::{
    keys, ApprovalBroker, ApprovalOwner, ApprovalRequest, FileApprovalPreview, ParamType,
    ParameterSpec, Tool, ToolDefinition, ToolRegistry, WorkspaceCeiling, WorkspacePolicy,
};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use tempfile::TempDir;

const GLOBAL_TIMEOUT_MS: u64 = 5_000;
const GLOBAL_MAX_OUTPUT: usize = 8_000;
const GLOBAL_READ_CHARS: usize = 6_000;

struct StubReader {
    by_cwd: RwLock<BTreeMap<PathBuf, Arc<SourcedConfigRead>>>,
    requested: Mutex<Vec<ConfigScope>>,
}

impl StubReader {
    fn new() -> Self {
        Self {
            by_cwd: RwLock::new(BTreeMap::new()),
            requested: Mutex::new(Vec::new()),
        }
    }

    fn insert(&self, cwd: &Path, read: Arc<SourcedConfigRead>) {
        self.by_cwd
            .write()
            .unwrap()
            .insert(cwd.to_path_buf(), read);
    }
}

impl SourcedConfigReader for StubReader {
    fn read(&self, scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
        self.requested.lock().unwrap().push(scope.clone());
        let ConfigScope::Workspace { canonical_cwd } = scope else {
            return None;
        };
        // Exact-key lookup only: never parent, sibling, or Git-root fallback.
        self.by_cwd.read().unwrap().get(canonical_cwd).cloned()
    }

    fn acquire_workspace<'a>(&'a self, _cwd: &'a Path) -> WorkspaceLeaseFuture<'a> {
        Box::pin(async { None })
    }

    fn subscribe_workspace(&self, _cwd: &Path) -> Option<WorkspaceProjectionSubscription> {
        None
    }
}

fn merged_section(base: &Value, overrides: &Value) -> Value {
    let mut object = base.as_object().expect("base section object").clone();
    if let Some(extra) = overrides.as_object() {
        for (key, value) in extra {
            object.insert(key.clone(), value.clone());
        }
    }
    Value::Object(object)
}

fn section_document(section: Value) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert("tool_runtime".to_string(), section);
    document
}

fn make_workspace_read(
    cwd: &Path,
    global_base: &Value,
    overrides: &Value,
    version: u64,
    fallback: bool,
    decoy_project: Option<&Value>,
) -> Arc<SourcedConfigRead> {
    let empty = json!({});
    let effective_overrides = if fallback { &empty } else { overrides };
    let merged = merged_section(global_base, effective_overrides);
    let snapshot = ConfigSnapshot::detached(section_document(merged), version, 0);
    // Deliberately supply a decoy `project_shared` layer snapshot that disagrees with `snapshot()`;
    // the consumer contract evaluates only `read.snapshot()`.
    let project_shared = Some(ConfigSnapshot::detached(
        section_document(merged_section(
            global_base,
            decoy_project.unwrap_or(overrides),
        )),
        version,
        0,
    ));
    Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
        scope: ConfigScope::Workspace {
            canonical_cwd: cwd.to_path_buf(),
        },
        snapshot,
        global_layer: None,
        project_shared: if fallback { project_shared } else { None },
        project_local: None,
        aggregate_source: Disclosure::Withheld,
        field_sources: Vec::new(),
        trust_generation: Some(version),
        global_fallback: fallback,
    }))
}

fn canonical_dir(temp: &TempDir, name: &str) -> PathBuf {
    let path = temp.path().join(name);
    std::fs::create_dir_all(&path).expect("create fixture dir");
    path.canonicalize().expect("canonical fixture dir")
}

struct ProbeTool {
    seen: Arc<Mutex<Vec<(u64, usize)>>>,
}

#[async_trait]
impl Tool for ProbeTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "probe_limits".to_string(),
            description: "record captured workspace policy limits".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        _args: Map<String, Value>,
    ) -> CoreResult<String> {
        self.seen.lock().unwrap().push((
            workspace_policy.default_timeout_ms,
            workspace_policy.max_output_chars,
        ));
        Ok("x".repeat(5_000))
    }
}

struct GateTool {
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    seen: Arc<Mutex<Vec<(u64, usize)>>>,
}

#[async_trait]
impl Tool for GateTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "gate_probe".to_string(),
            description: "optionally park inside execution and return a long body".to_string(),
            parameters: vec![ParameterSpec {
                name: "wait".to_string(),
                description: "whether to wait for release".to_string(),
                param_type: ParamType::Boolean,
                required: false,
                default: Some(json!(false)),
            }],
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        args: Map<String, Value>,
    ) -> CoreResult<String> {
        self.seen.lock().unwrap().push((
            workspace_policy.default_timeout_ms,
            workspace_policy.max_output_chars,
        ));
        if args.get("wait").and_then(Value::as_bool).unwrap_or(false) {
            self.started.notify_one();
            self.release.notified().await;
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        Ok("z".repeat(5_000))
    }
}

fn root_section(workspace_root: &Path, overrides: Value) -> Value {
    let mut base = section_with(
        workspace_root,
        json!({
            "default_timeout_ms": GLOBAL_TIMEOUT_MS,
            "max_output_chars": GLOBAL_MAX_OUTPUT,
            "default_read_chars": GLOBAL_READ_CHARS,
        }),
    );
    for (key, value) in overrides.as_object().expect("overrides object") {
        base.as_object_mut()
            .expect("section object")
            .insert(key.clone(), value.clone());
    }
    base
}

async fn boot_root(root_section: Value, reader: Option<Arc<StubReader>>) -> Scope {
    let root = Scope::new_root(config_document(root_section));
    if let Some(reader) = reader {
        let service: Arc<dyn SourcedConfigReader> = reader;
        root.register_service::<dyn SourcedConfigReader>(service)
            .expect("register stub SourcedConfigReader");
    }
    let _extension = init(&root).await;
    root
}

async fn run_one(scope: &Scope, id: &str, name: &str, args: Value) -> rcode_protocol::ToolCallResult {
    execute_named(scope, &format!("batch-{id}"), vec![call(id, name, args)])
        .await
        .into_iter()
        .next()
        .expect("one result")
}

async fn next_unhandled_request(
    owner: &ApprovalOwner,
    handled: &[String],
) -> ApprovalRequest {
    let mut revision = owner.revision();
    loop {
        if let Some(request) = owner
            .snapshot()
            .into_iter()
            .find(|request| !handled.contains(&request.request_id))
        {
            return request;
        }
        revision = owner
            .wait_for_change(revision)
            .await
            .expect("approval owner open");
    }
}

fn read_preview_chars(request: &ApprovalRequest) -> usize {
    match request.preview {
        Some(FileApprovalPreview::Read {
            default_read_chars, ..
        }) => default_read_chars,
        _ => panic!("expected read approval preview"),
    }
}

#[tokio::test]
async fn w09_verified_graph_field_scopes_and_policy_wire_contract() {
    let temp = TempDir::new().expect("temp dir");
    let ws = canonical_dir(&temp, "ws");
    let root = boot_root(
        section_with(&ws, json!({})),
        None,
    )
    .await;

    let registry = root
        .service::<BindingRegistry>()
        .expect("BindingRegistry service");
    let graph = registry.verify().expect("verified binding graph");

    let workspace_leaves = [
        "edit_mode",
        "edit_rules",
        "default_timeout_ms",
        "max_output_chars",
        "default_read_chars",
    ];
    for leaf in workspace_leaves {
        let path = ConfigPath::new(["tool_runtime", leaf]).unwrap();
        assert_eq!(
            graph.field_scope(&path),
            Some(FieldScope::Workspace),
            "{leaf} must opt into Workspace"
        );
    }
    let global_leaves = [
        "workspace_root",
        "bgtask_auto_after_ms",
        "bgtask_wake_delay_ms",
        "max_parallel_calls",
        "enable_builtin_fs",
        "enable_bgtask",
        "enable_dynamic_tool",
        "disable_dynamic_tool_when_native_available",
        "enable_result_capture",
        "enable_result_read",
        "file_policy",
        "virtual_files",
        "enable_builtin_subagent_tool",
        "enable_custom_subagent",
    ];
    for leaf in global_leaves {
        let path = ConfigPath::new(["tool_runtime", leaf]).unwrap();
        assert_eq!(
            graph.field_scope(&path),
            Some(FieldScope::Global),
            "{leaf} must stay Global"
        );
    }
    assert_eq!(
        graph.field_scope(&ConfigPath::new(["tool_runtime"]).unwrap()),
        None,
        "grouping prefix is not an exact field declaration"
    );
    for shell_leaf in [
        "enabled",
        "backend",
        "native_executable",
        "load_profile",
        "load_bashrc",
        "default_action",
        "execute_policy",
    ] {
        assert_eq!(
            graph.field_scope(&ConfigPath::new(["shell", shell_leaf]).unwrap()),
            Some(FieldScope::Global)
        );
    }

    let policy = workspace_policy(&root);
    let policy_json = serde_json::to_value(&policy).unwrap();
    assert!(policy_json.get("default_read_chars").is_none());
    let narrowed = policy.narrow(&policy).expect("self narrow");
    assert_eq!(narrowed.default_timeout_ms, policy.default_timeout_ms);
    assert_eq!(narrowed.max_output_chars, policy.max_output_chars);
    let ceiling = WorkspaceCeiling::from(&policy);
    let ceiling_json = serde_json::to_value(&ceiling).unwrap();
    assert!(ceiling_json.get("default_read_chars").is_none());
    let decoded: WorkspaceCeiling = serde_json::from_value(ceiling_json).unwrap();
    assert_eq!(decoded, ceiling);

    let defaults = rcode_tool_runtime::ToolRuntimeConfig::default();
    assert_eq!(defaults.default_timeout_ms, 1_800_000);
    assert_eq!(defaults.max_output_chars, 65_536);
    assert_eq!(defaults.default_read_chars, 8_000);
}

#[tokio::test]
async fn w09_next_use_limits_min_narrowing_isolation_and_global_fallback() {
    let temp = TempDir::new().expect("temp dir");
    let base_dir = canonical_dir(&temp, "shared-root");
    let ws_a = canonical_dir(&temp, "ws-a");
    let ws_b = canonical_dir(&temp, "ws-b");
    let sub_a = canonical_dir(&temp, "ws-a/sub");
    let other_c = canonical_dir(&temp, "other-c");

    let global_section = root_section(&base_dir, json!({}));
    let reader = Arc::new(StubReader::new());
    reader.insert(
        &ws_a,
        make_workspace_read(
            &ws_a,
            &global_section,
            &json!({
                "default_timeout_ms": "200ms",
                "max_output_chars": "1.5k",
                "default_read_chars": "1.2k"
            }),
            1,
            false,
            Some(&json!({ "default_timeout_ms": 4_400 })),
        ),
    );
    reader.insert(
        &ws_b,
        make_workspace_read(
            &ws_b,
            &global_section,
            &json!({
                "default_timeout_ms": 60_000,
                "max_output_chars": 20_000,
                "default_read_chars": 300
            }),
            1,
            false,
            None,
        ),
    );
    // Leave `sub_a` out of the exact map: even though A's entry exists, a non-exact child cwd
    // must never fall back to a parent projection.

    let root = boot_root(global_section.clone(), Some(Arc::clone(&reader))).await;
    let probe_seen = Arc::new(Mutex::new(Vec::new()));
    register_tool(
        &root,
        Arc::new(ProbeTool {
            seen: Arc::clone(&probe_seen),
        }),
    )
    .expect("register probe tool");

    let policy_before = workspace_policy(&root);
    let config_before = root.config();

    let caller_a = caller_with_session_directory(&root, Some(ws_a.clone()));
    let caller_b = caller_with_session_directory(&root, Some(ws_b.clone()));
    let caller_none = caller_with_session_directory(&root, None);
    let caller_sub_a = caller_with_session_directory(&root, Some(sub_a.clone()));
    let caller_unknown = caller_with_session_directory(&root, Some(other_c.clone()));

    let (ra, rb, rnone, rsub, runk) = tokio::join!(
        run_one(&caller_a, "a1", "probe_limits", json!({})),
        run_one(&caller_b, "b1", "probe_limits", json!({})),
        run_one(&caller_none, "n1", "probe_limits", json!({})),
        run_one(&caller_sub_a, "sa1", "probe_limits", json!({})),
        run_one(&caller_unknown, "u1", "probe_limits", json!({})),
    );
    for result in [&ra, &rb, &rnone, &rsub, &runk] {
        assert!(!result.is_error, "probe failed: {}", result.output);
    }
    // A: min(5000, 200) = 200, min(8000, 1500) = 1500 -> output truncated to 1500.
    assert_eq!(ra.output.chars().count(), 1_500);
    assert!(ra.truncated);
    // B: workspace values larger than global are never widened -> 5000 timeout, 8000 cap.
    assert_eq!(rb.output, "x".repeat(5_000));
    assert!(!rb.truncated);
    // directory=None, non-exact child cwd (no parent fallback), unknown cwd -> global values.
    for result in [&rnone, &rsub, &runk] {
        assert_eq!(result.output, "x".repeat(5_000));
        assert!(!result.truncated);
    }

    // Child `WorkspacePolicy::narrow` smaller than workspace A is never widened by A.
    let parent = workspace_policy(&caller_a);
    let requested = policy(
        parent.ancestor_roots.as_ref().to_vec(),
        parent.workspace_root.clone(),
        90,
        300,
    );
    let child_policy = parent.narrow(&requested).expect("narrow child policy");
    let child_caller = caller_with_session_directory(&root, Some(ws_a.clone()));
    child_caller.set_local(&keys::WORKSPACE_POLICY, child_policy);
    let child_result = run_one(&child_caller, "child-a", "probe_limits", json!({})).await;
    assert!(!child_result.is_error, "{}", child_result.output);
    assert_eq!(child_result.output.chars().count(), 300);

    // Fallback `is_global_fallback` read: snapshot has global-only values; decoy project layer
    // must be ignored.
    let fallback_cwd = canonical_dir(&temp, "fallback-ws");
    reader.insert(
        &fallback_cwd,
        make_workspace_read(
            &fallback_cwd,
            &global_section,
            &json!({ "default_timeout_ms": 321, "max_output_chars": 400 }),
            2,
            true,
            Some(&json!({ "default_timeout_ms": 777, "max_output_chars": 555 })),
        ),
    );
    let fallback_caller = caller_with_session_directory(&root, Some(fallback_cwd));
    let fr = run_one(&fallback_caller, "fb", "probe_limits", json!({})).await;
    assert_eq!(fr.output, "x".repeat(5_000));
    assert!(!fr.truncated);

    // Validation failure on one field rejects the whole typed read (no partial mix).
    let invalid_cwd = canonical_dir(&temp, "invalid-ws");
    reader.insert(
        &invalid_cwd,
        make_workspace_read(
            &invalid_cwd,
            &global_section,
            &json!({ "default_timeout_ms": 123, "max_output_chars": 10 }),
            3,
            false,
            None,
        ),
    );
    let invalid_caller = caller_with_session_directory(&root, Some(invalid_cwd));
    let ir = run_one(&invalid_caller, "inv", "probe_limits", json!({})).await;
    assert!(!ir.is_error, "fallback must not fail the call");
    assert_eq!(ir.output, "x".repeat(5_000));

    let seen = probe_seen.lock().unwrap();
    assert!(seen.contains(&(200, 1_500)), "A narrowed limits applied: {seen:?}");
    assert!(seen.contains(&(5_000, 8_000)), "global ceiling preserved: {seen:?}");
    assert!(seen.contains(&(90, 300)), "child-narrowed policy preserved: {seen:?}");
    assert!(!seen.contains(&(123, 8_000)), "no partial field mix: {seen:?}");
    drop(seen);

    // Zero root `WORKSPACE_POLICY` / root config / scope local policy mutation, and no Global reads.
    assert_eq!(workspace_policy(&root), policy_before);
    assert!(Arc::ptr_eq(&config_before, &root.config()));
    for scope in [&caller_a, &caller_b, &caller_none] {
        assert!(scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .unwrap()
            .is_none());
    }
    let requested = reader.requested.lock().unwrap();
    assert!(!requested.is_empty());
    assert!(requested.iter().all(|scope| matches!(scope, ConfigScope::Workspace { .. })));
    assert!(!requested.contains(&ConfigScope::Workspace {
        canonical_cwd: ws_a.parent().unwrap().to_path_buf(),
    }));

    // Reader-absent root falls back to global-only values even with `directory = Some(A)`.
    let root_without_reader = boot_root(global_section, None).await;
    register_tool(
        &root_without_reader,
        Arc::new(ProbeTool {
            seen: Arc::new(Mutex::new(Vec::new())),
        }),
    )
    .unwrap();
    let absent_caller =
        caller_with_session_directory(&root_without_reader, Some(ws_a.clone()));
    let absent_result =
        run_one(&absent_caller, "no-reader", "probe_limits", json!({})).await;
    assert_eq!(absent_result.output, "x".repeat(5_000));
}

#[tokio::test]
async fn w09_default_read_chars_zero_pin_broker_gate_and_direct_execute() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = canonical_dir(&temp, "ws-main");
    let outside = canonical_dir(&temp, "outside");
    let target_in = workspace.join("pin.txt");
    let target_out = outside.join("pin-out.txt");
    let content: String = (0..30)
        .map(|line| format!("L{line:02}-{}\n", "x".repeat(95)))
        .collect();
    assert_eq!(content.chars().count(), 3_000);
    std::fs::write(&target_in, &content).unwrap();
    std::fs::write(&target_out, &content).unwrap();

    let global_section = root_section(
        &workspace,
        json!({ "default_read_chars": 2_000, "max_output_chars": 30_000, "default_timeout_ms": 10_000 }),
    );
    let reader = Arc::new(StubReader::new());
    // A initial: `"1.2k"` = 1200 read budget; timeout 5000ms, output cap 4000.
    reader.insert(
        &workspace,
        make_workspace_read(
            &workspace,
            &global_section,
            &json!({
                "default_read_chars": "1.2k",
                "default_timeout_ms": 5_000,
                "max_output_chars": 4_000
            }),
            1,
            false,
            None,
        ),
    );
    let root = boot_root(global_section.clone(), Some(Arc::clone(&reader))).await;
    let policy_before = workspace_policy(&root);

    let broker = root.require_service::<ApprovalBroker>().unwrap();
    let owner = broker.subscribe_general().expect("general approval owner");
    let caller_a = caller_with_session_directory(&root, Some(workspace.clone()));

    // 1) Gate an A read inside ApprovalBroker; pin default_read_chars across A projection update.
    let scope_first = caller_a.clone();
    let path_first = target_out.to_string_lossy().into_owned();
    let first_task = tokio::spawn(async move {
        run_one(&scope_first, "read-first", "read", json!({ "path": path_first })).await
    });
    let first_req = next_unhandled_request(&owner, &[]).await;
    assert_eq!(read_preview_chars(&first_req), 1_200);

    // Publish a new A projection revision changing only `default_read_chars` to 0 (keep generous
    // timeout and output caps so the broker wait itself cannot hit a workspace timeout).
    reader.insert(
        &workspace,
        make_workspace_read(
            &workspace,
            &global_section,
            &json!({
                "default_read_chars": 0,
                "default_timeout_ms": 5_000,
                "max_output_chars": 30_000
            }),
            2,
            false,
            None,
        ),
    );

    let scope_sibling = caller_a.clone();
    let path_sibling = target_out.to_string_lossy().into_owned();
    let sibling_task = tokio::spawn(async move {
        run_one(&scope_sibling, "read-sibling", "read", json!({ "path": path_sibling })).await
    });
    let sibling_req = next_unhandled_request(&owner, std::slice::from_ref(&first_req.request_id)).await;
    assert_eq!(read_preview_chars(&sibling_req), 0);
    owner
        .respond(&sibling_req.request_id, true, None)
        .expect("allow sibling");
    let sibling = sibling_task.await.expect("sibling joins");
    assert_eq!(sibling.output, content, "0 disables default read cap");
    assert!(!sibling.truncated);

    owner
        .respond(&first_req.request_id, true, None)
        .expect("allow first");
    let first = first_task.await.expect("first joins");
    let prefix_1200: String = content.chars().take(1_200).collect();
    assert!(first.truncated, "in-flight read retains original 1200 budget");
    assert!(first.output.starts_with(&prefix_1200));
    assert!(first.output.contains("3000 characters"));
    assert!(!first.output.contains(&content));

    // 2) `default_read_chars = 0` still respects workspace `max_output_chars` (hard output cap).
    reader.insert(
        &workspace,
        make_workspace_read(
            &workspace,
            &global_section,
            &json!({ "default_read_chars": 0, "max_output_chars": 1_000 }),
            3,
            false,
            None,
        ),
    );
    let hard = run_one(
        &caller_a,
        "read-hard-cap",
        "read",
        json!({ "path": target_in.to_string_lossy() }),
    )
    .await;
    assert!(!hard.is_error, "{}", hard.output);
    assert_eq!(hard.output.chars().count(), 1_000);
    assert!(hard.truncated);
    assert!(!hard.output.contains("[omitted content:"));

    // 3) Gate a non-builtin call after step-5 policy capture; new revision applies to next use only.
    let gate_seen = Arc::new(Mutex::new(Vec::new()));
    let gate_started = Arc::new(tokio::sync::Notify::new());
    let gate_release = Arc::new(tokio::sync::Notify::new());
    register_tool(
        &root,
        Arc::new(GateTool {
            started: Arc::clone(&gate_started),
            release: Arc::clone(&gate_release),
            seen: Arc::clone(&gate_seen),
        }),
    )
    .expect("register gate tool");
    // Set A to timeout 5000ms, output cap 4000 before the gated call.
    reader.insert(
        &workspace,
        make_workspace_read(
            &workspace,
            &global_section,
            &json!({ "default_timeout_ms": 5_000, "max_output_chars": 4_000 }),
            4,
            false,
            None,
        ),
    );
    let gate_scope = caller_a.clone();
    let first_gate = tokio::spawn(async move {
        run_one(&gate_scope, "gate-first", "gate_probe", json!({ "wait": true })).await
    });
    gate_started.notified().await;
    // Workspace revision tightens timeout to 300ms and output cap to 1000.
    reader.insert(
        &workspace,
        make_workspace_read(
            &workspace,
            &global_section,
            &json!({ "default_timeout_ms": 300, "max_output_chars": 1_000 }),
            5,
            false,
            None,
        ),
    );
    let next_gate = run_one(&caller_a, "gate-next", "gate_probe", json!({ "wait": false })).await;
    assert!(!next_gate.is_error);
    assert_eq!(next_gate.output.chars().count(), 1_000);
    gate_release.notify_one();
    let settled_first = first_gate.await.expect("gated call joins");
    assert!(
        !settled_first.is_error,
        "in-flight call keeps original 5000ms timeout, not new 300ms: {}",
        settled_first.output
    );
    assert_eq!(settled_first.output.chars().count(), 4_000);
    assert_eq!(
        gate_seen.lock().unwrap().as_slice(),
        &[(5_000, 4_000), (300, 1_000)]
    );

    // 4) Direct non-executor `ReadFileTool` `Tool::execute` (no executor task-local pin).
    let read_tool = root
        .require_service::<ToolRegistry>()
        .unwrap()
        .get("read")
        .expect("bound read tool");
    let direct_args = || {
        json!({ "path": target_in.to_string_lossy() })
            .as_object()
            .unwrap()
            .clone()
    };
    let direct_policy = workspace_policy(&root);
    reader.insert(
        &workspace,
        make_workspace_read(
            &workspace,
            &global_section,
            &json!({ "default_read_chars": "1.5k" }),
            6,
            false,
            None,
        ),
    );
    let direct_a = read_tool
        .execute(&caller_a, &direct_policy, direct_args())
        .await
        .expect("direct read A");
    let prefix_1500: String = content.chars().take(1_500).collect();
    assert!(direct_a.starts_with(&prefix_1500));
    assert!(direct_a.contains("3000 characters"));

    // `directory = None` direct execute falls back to ToolFlagSampler (global 2000 chars).
    let caller_none = caller_with_session_directory(&root, None);
    let direct_none = read_tool
        .execute(&caller_none, &direct_policy, direct_args())
        .await
        .expect("direct read None");
    let prefix_2000: String = content.chars().take(2_000).collect();
    assert!(direct_none.starts_with(&prefix_2000));
    assert!(direct_none.contains("3000 characters"));
    assert!(!direct_none.starts_with(&content.chars().take(2_001).collect::<String>()));

    // Direct non-executor `Tool::execute` pin across an approval wait after A revision changes.
    let outside_policy = workspace_policy(&root);
    let outside_path = target_out.to_string_lossy().into_owned();
    let direct_scope = caller_a.clone();
    let read_tool_clone = Arc::clone(&read_tool);
    let direct_task = tokio::spawn(async move {
        read_tool_clone
            .execute(
                &direct_scope,
                &outside_policy,
                json!({ "path": outside_path }).as_object().unwrap().clone(),
            )
            .await
    });
    let handled = vec![first_req.request_id.clone(), sibling_req.request_id.clone()];
    let direct_req = next_unhandled_request(&owner, &handled).await;
    assert_eq!(read_preview_chars(&direct_req), 1_500);
    reader.insert(
        &workspace,
        make_workspace_read(
            &workspace,
            &global_section,
            &json!({ "default_read_chars": 0 }),
            7,
            false,
            None,
        ),
    );
    owner
        .respond(&direct_req.request_id, true, None)
        .expect("allow direct read");
    let direct_pinned = direct_task.await.expect("direct task joins").unwrap();
    assert!(direct_pinned.starts_with(&prefix_1500));
    assert!(direct_pinned.contains("3000 characters"));

    // B workspace isolation and reader-absent direct execute -> ToolFlagSampler global budget.
    let ws_b = canonical_dir(&temp, "ws-budget-b");
    let b_file = ws_b.join("b.txt");
    std::fs::write(&b_file, &content).unwrap();
    reader.insert(
        &ws_b,
        make_workspace_read(
            &ws_b,
            &global_section,
            &json!({ "default_read_chars": 2_500 }),
            1,
            false,
            None,
        ),
    );
    let caller_b = caller_with_session_directory(&root, Some(ws_b.clone()));
    let mut policy_b = workspace_policy(&root);
    policy_b.workspace_root = ws_b.clone();
    policy_b.base_directory = Some(ws_b.clone());
    let direct_b = read_tool
        .execute(
            &caller_b,
            &policy_b,
            json!({ "path": b_file.to_string_lossy() })
                .as_object()
                .unwrap()
                .clone(),
        )
        .await
        .expect("direct read B");
    let prefix_2500: String = content.chars().take(2_500).collect();
    assert!(direct_b.starts_with(&prefix_2500));
    assert!(direct_b.contains("3000 characters"));

    assert_eq!(workspace_policy(&root), policy_before);
}
