//! Private `artifact://ID` read scenarios: PROTO-API-16, PROTO-API-04, TOOL-API-06.
//!
//! CTR-INV-07: each test owns its private `TempDir`, `Scope` tree and grant implementation.

mod common;

use async_trait::async_trait;
use common::{call, caller, execute, initialized, section_with};
use rcode_core::{CoreError, CoreResult, Scope, ScopeId};
use rcode_protocol::{
    keys, AgentId, FileAction, FileOperation, PrivateResultAccess, PrivateToolResult,
    ToolCallResult, VirtualFileCommit, VirtualFileCommitResult, VirtualFileForwardTarget,
    VirtualFileProvider, VirtualFileRegistry, VirtualFileRequest, VirtualFileRoute,
    VirtualFileSnapshot,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

const COMPLETE_PREFIX: &str =
    "artifact://amber-fox-glow (tool: shell; completeness: complete)\n";
const INCOMPLETE_PREFIX: &str = "artifact://amber-fox-glow (tool: shell; completeness: incomplete; remaining output is not recoverable)\n";

#[derive(Clone)]
enum Entry {
    Found(PrivateToolResult),
    Missing,
    Corrupt,
    Unauthorized,
}

#[derive(Default)]
struct TestGrant {
    entries: Mutex<HashMap<String, Entry>>,
    recalls: AtomicUsize,
    captures: AtomicUsize,
    scopes: Mutex<Vec<ScopeId>>,
}

impl TestGrant {
    fn insert(&self, id: &str, entry: Entry) {
        self.entries.lock().unwrap().insert(id.to_string(), entry);
    }

    fn recalls(&self) -> usize {
        self.recalls.load(Ordering::SeqCst)
    }

    fn captures(&self) -> usize {
        self.captures.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl PrivateResultAccess for TestGrant {
    async fn capture(
        &self,
        _scope: &Scope,
        _tool: &str,
        _text: String,
        _complete: bool,
    ) -> CoreResult<String> {
        self.captures.fetch_add(1, Ordering::SeqCst);
        Err(CoreError::External {
            extension: "test_grant".to_string(),
            message: "capture is not used by read".to_string(),
        })
    }

    async fn recall(&self, scope: &Scope, id: &str) -> CoreResult<PrivateToolResult> {
        self.recalls.fetch_add(1, Ordering::SeqCst);
        self.scopes.lock().unwrap().push(scope.id());
        let entry = self.entries.lock().unwrap().get(id).cloned();
        match entry {
            Some(Entry::Found(result)) => Ok(result),
            Some(Entry::Missing) | None => Err(CoreError::External {
                extension: "private_results".to_string(),
                message: "private result not found".to_string(),
            }),
            Some(Entry::Corrupt) => Err(CoreError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "private result is corrupt",
            ))),
            Some(Entry::Unauthorized) => Err(CoreError::External {
                extension: "private_results".to_string(),
                message: "private result is not authorized".to_string(),
            }),
        }
    }
}

fn artifact(id: &str, tool: &str, text: &str, complete: bool) -> PrivateToolResult {
    PrivateToolResult {
        id: id.to_string(),
        agent_id: AgentId::new("agent-1"),
        execution_id: Some("exec-1".to_string()),
        tool: tool.to_string(),
        text: text.to_string(),
        complete,
    }
}

fn attach_grant(scope: &Scope, grant: Arc<TestGrant>) {
    let access: Arc<dyn PrivateResultAccess> = grant;
    scope.set_local(&keys::PRIVATE_RESULTS, access);
}

fn caller_with_grant(root: &Scope, grant: Arc<TestGrant>) -> Scope {
    let scope = caller(root);
    attach_grant(&scope, grant);
    scope
}

struct ForwardingAliasProvider;

#[async_trait]
impl VirtualFileProvider for ForwardingAliasProvider {
    async fn read(
        &self,
        _scope: &Scope,
        _request: &VirtualFileRequest,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        Err(CoreError::External {
            extension: "alias_test".to_string(),
            message: "forwarding alias provider must not read locally".to_string(),
        })
    }

    async fn commit(
        &self,
        _scope: &Scope,
        _request: &VirtualFileRequest,
        _commit: VirtualFileCommit,
    ) -> CoreResult<VirtualFileCommitResult> {
        Err(CoreError::External {
            extension: "alias_test".to_string(),
            message: "forwarding alias provider is read-only".to_string(),
        })
    }

    async fn default_action(&self, request: &VirtualFileRequest) -> FileAction {
        if request.intent == FileOperation::Read {
            FileAction::Allow
        } else {
            FileAction::Deny
        }
    }

    async fn route(
        &self,
        _scope: &Scope,
        _request: &VirtualFileRequest,
    ) -> CoreResult<VirtualFileRoute> {
        Ok(VirtualFileRoute::Forward(
            VirtualFileForwardTarget::Virtual {
                uri: "artifact://amber-fox-glow".to_string(),
            },
        ))
    }
}

fn register_alias(root: &Scope) {
    let registry = root
        .service::<VirtualFileRegistry>()
        .expect("virtual file registry");
    registry
        .register("alias", Arc::new(ForwardingAliasProvider))
        .expect("register alias provider");
}

async fn read(scope: &Scope, arguments: Value) -> ToolCallResult {
    execute(scope, vec![call("read-1", "read", arguments)])
        .await
        .remove(0)
}

fn target(result: &ToolCallResult) -> Value {
    let value: Value = serde_json::from_str(&result.output)
        .unwrap_or_else(|error| panic!("virtual envelope: {error}: {}", result.output));
    value["results"][0].clone()
}

fn output(result: &ToolCallResult) -> String {
    target(result)["output"]
        .as_str()
        .unwrap_or_else(|| panic!("missing success output: {}", result.output))
        .to_string()
}

fn error_text(result: &ToolCallResult) -> String {
    target(result)["error"]
        .as_str()
        .unwrap_or_else(|| panic!("missing failure error: {}", result.output))
        .to_string()
}

#[tokio::test]
async fn default_allow_reads_artifact_with_provenance_and_completeness() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({}))).await;
    let grant = Arc::new(TestGrant::default());
    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact(
            "amber-fox-glow",
            "shell",
            "line-one\nline-two\nline-three\n",
            true,
        )),
    );
    let scope = caller_with_grant(&root, Arc::clone(&grant));
    let result = read(
        &scope,
        json!({ "path": "artifact://amber-fox-glow" }),
    )
    .await;
    assert!(!result.is_error, "{}", result.output);
    assert!(!result.truncated, "{}", result.output);
    let target = target(&result);
    assert_eq!(target["path"], "artifact://amber-fox-glow");
    assert_eq!(
        output(&result),
        format!("{COMPLETE_PREFIX}line-one\nline-two\nline-three\n")
    );
    assert_eq!(
        target["feedback"]["message"],
        "artifact://amber-fox-glow (tool: shell; completeness: complete)"
    );
    assert_eq!(target["feedback"]["data"]["id"], "amber-fox-glow");
    assert_eq!(target["feedback"]["data"]["tool"], "shell");
    assert_eq!(target["feedback"]["data"]["complete"], true);
    assert_eq!(grant.recalls(), 1);
    assert_eq!(grant.scopes.lock().unwrap().as_slice(), &[scope.id()]);
    assert_eq!(grant.captures(), 0);
}

#[tokio::test]
async fn explicit_selectors_apply_only_to_artifact_text_and_report_incomplete() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({}))).await;
    let grant = Arc::new(TestGrant::default());
    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact(
            "amber-fox-glow",
            "shell",
            "αβγ\r\nδεζ\r\nηθι",
            true,
        )),
    );
    let scope = caller_with_grant(&root, Arc::clone(&grant));

    let line = read(
        &scope,
        json!({
            "path": "artifact://amber-fox-glow",
            "start_line": 2,
            "end_line": 2,
        }),
    )
    .await;
    assert!(!line.is_error, "{}", line.output);
    assert!(!line.truncated, "{}", line.output);
    assert_eq!(output(&line), format!("{COMPLETE_PREFIX}δεζ\r\n"));

    let scalar = read(
        &scope,
        json!({
            "path": "artifact://amber-fox-glow",
            "start_line": 2,
            "end_line": 2,
            "start_char": 2,
            "end_char": 2,
        }),
    )
    .await;
    assert!(!scalar.is_error, "{}", scalar.output);
    assert_eq!(output(&scalar), format!("{COMPLETE_PREFIX}ε"));

    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact(
            "amber-fox-glow",
            "shell",
            "truncated capture",
            false,
        )),
    );
    let incomplete = read(
        &scope,
        json!({ "path": "artifact://amber-fox-glow" }),
    )
    .await;
    assert!(!incomplete.is_error, "{}", incomplete.output);
    assert_eq!(
        output(&incomplete),
        format!("{INCOMPLETE_PREFIX}truncated capture")
    );
    assert_eq!(
        target(&incomplete)["feedback"]["data"]["complete"],
        false
    );
}

#[tokio::test]
async fn default_preview_uses_existing_scalar_cap_and_artifact_totals() {
    let temp = TempDir::new().unwrap();
    let content = "x".repeat(9_000);
    let (root, _extension) = initialized(section_with(
        temp.path(),
        json!({ "max_output_bytes": 20_000 }),
    ))
    .await;
    let grant = Arc::new(TestGrant::default());
    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact("amber-fox-glow", "shell", &content, true)),
    );
    let scope = caller_with_grant(&root, Arc::clone(&grant));
    let result = read(
        &scope,
        json!({ "path": "artifact://amber-fox-glow" }),
    )
    .await;
    assert!(!result.is_error, "{}", result.output);
    assert!(result.truncated, "{}", result.output);
    let body = output(&result);
    assert!(body.starts_with(COMPLETE_PREFIX), "{}", body);
    let selected: String = body[COMPLETE_PREFIX.len()..].chars().take(8_000).collect();
    assert_eq!(selected, "x".repeat(8_000));
    assert!(!body.contains(&"x".repeat(8_001)));
    assert!(body.contains("9000 characters"), "{}", body);
    assert!(body.contains("1 lines"), "{}", body);
}

#[tokio::test]
async fn missing_corrupt_unauthorized_and_missing_grant_fail_without_payload() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({}))).await;
    let secret = "TOP-SECRET-ARTIFACT-PAYLOAD";
    let grant = Arc::new(TestGrant::default());
    grant.insert(
        "other-real-id",
        Entry::Found(artifact("other-real-id", "shell", secret, true)),
    );
    grant.insert("no-such-item", Entry::Missing);
    grant.insert("bad-bad-bad", Entry::Corrupt);
    grant.insert("deny-deny-deny", Entry::Unauthorized);
    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact("mismatched-id", "shell", secret, true)),
    );
    let scope = caller_with_grant(&root, Arc::clone(&grant));

    for path in [
        "artifact://no-such-item",
        "artifact://bad-bad-bad",
        "artifact://deny-deny-deny",
        "artifact://amber-fox-glow",
    ] {
        let result = read(&scope, json!({ "path": path })).await;
        assert!(result.is_error, "{path}: {}", result.output);
        let target = target(&result);
        assert_eq!(target["status"], "failure");
        assert!(target["output"].is_null(), "{path}: {}", result.output);
        assert!(!result.output.contains(secret), "{path}: {}", result.output);
    }
    let missing = read(&scope, json!({ "path": "artifact://no-such-item" })).await;
    assert!(error_text(&missing).contains("not found"), "{}", missing.output);
    let corrupt = read(&scope, json!({ "path": "artifact://bad-bad-bad" })).await;
    assert!(error_text(&corrupt).contains("corrupt"), "{}", corrupt.output);
    let unauthorized = read(&scope, json!({ "path": "artifact://deny-deny-deny" })).await;
    assert!(
        error_text(&unauthorized).contains("not authorized"),
        "{}",
        unauthorized.output
    );

    let no_grant = caller(&root);
    let unavailable = read(
        &no_grant,
        json!({ "path": "artifact://amber-fox-glow" }),
    )
    .await;
    assert!(unavailable.is_error, "{}", unavailable.output);
    assert!(
        error_text(&unavailable).contains("private artifact access is unavailable"),
        "{}",
        unavailable.output
    );
    assert!(!unavailable.output.contains(secret));
}

#[tokio::test]
async fn explicit_policy_deny_blocks_before_recall_and_artifact_is_read_only() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(
        temp.path(),
        json!({
            "virtual_files": [
                { "path": "artifact://*", "operation": "read", "action": "deny" }
            ]
        }),
    ))
    .await;
    let secret = "DENIED-SECRET-PAYLOAD";
    let grant = Arc::new(TestGrant::default());
    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact("amber-fox-glow", "shell", secret, true)),
    );
    let scope = caller_with_grant(&root, Arc::clone(&grant));
    let denied = read(
        &scope,
        json!({ "path": "artifact://amber-fox-glow" }),
    )
    .await;
    assert!(denied.is_error, "{}", denied.output);
    assert!(error_text(&denied).contains("denied by virtual file policy"));
    assert!(!denied.output.contains(secret));
    assert_eq!(grant.recalls(), 0);

    let (allow_root, _extension) = initialized(section_with(
        temp.path(),
        json!({
            "virtual_files": [
                { "path": "artifact://*", "action": "allow" }
            ]
        }),
    ))
    .await;
    let write_scope = caller_with_grant(&allow_root, Arc::clone(&grant));
    let write = execute(
        &write_scope,
        vec![call(
            "write-1",
            "write",
            json!({ "path": "artifact://amber-fox-glow", "content": "overwrite" }),
        )],
    )
    .await
    .remove(0);
    assert!(write.is_error, "{}", write.output);
    assert!(
        error_text(&write).contains("read-only"),
        "{}",
        write.output
    );
    assert_eq!(grant.recalls(), 0);
    assert_eq!(grant.captures(), 0);
}

#[tokio::test]
async fn invalid_artifact_paths_and_other_actions_default_to_deny() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({}))).await;
    let grant = Arc::new(TestGrant::default());
    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact("amber-fox-glow", "shell", "payload", true)),
    );
    let scope = caller_with_grant(&root, Arc::clone(&grant));
    for path in [
        "artifact://amber-fox-glow/extra",
        "artifact://amber-fox-glow:1",
        "artifact://amber-fox-glow.png",
        "artifact://amber-fox",
        "artifact://AMBER-fox-glow",
    ] {
        let result = read(&scope, json!({ "path": path })).await;
        assert!(result.is_error, "{path}: {}", result.output);
        assert!(!result.output.contains("payload"), "{path}: {}", result.output);
    }
    let write = execute(
        &scope,
        vec![call(
            "write-1",
            "write",
            json!({ "path": "artifact://amber-fox-glow", "content": "x" }),
        )],
    )
    .await
    .remove(0);
    assert!(write.is_error, "{}", write.output);
    assert!(error_text(&write).contains("denied by virtual file policy"));
    assert_eq!(grant.recalls(), 0);
}

#[tokio::test]
async fn explicit_out_of_range_requests_are_rejected_without_payload() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({}))).await;
    let secret = "ABC-SECRET";
    let grant = Arc::new(TestGrant::default());
    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact(
            "amber-fox-glow",
            "shell",
            "abc\nABC-SECRET",
            true,
        )),
    );
    let scope = caller_with_grant(&root, Arc::clone(&grant));
    for arguments in [
        json!({ "start_line": 3 }),
        json!({ "end_line": 3 }),
        json!({ "start_line": 1, "end_line": 1, "start_char": 5 }),
        json!({ "start_line": 1, "end_line": 1, "end_char": 5 }),
        json!({ "start_char": 15 }),
        json!({ "end_char": 15 }),
    ] {
        let mut arguments = arguments;
        arguments
            .as_object_mut()
            .unwrap()
            .insert("path".to_string(), json!("artifact://amber-fox-glow"));
        let result = read(&scope, arguments).await;
        assert!(result.is_error, "{}", result.output);
        assert!(target(&result)["output"].is_null(), "{}", result.output);
        assert!(
            error_text(&result).contains("out of bounds"),
            "{}",
            result.output
        );
        assert!(!result.output.contains(secret), "{}", result.output);
    }
}

#[tokio::test]
async fn affordable_explicit_range_is_exact_and_unaffordable_range_is_rejected() {
    let temp = TempDir::new().unwrap();
    let long_line = "x".repeat(600);
    let content = format!("{long_line}\n\ndone\n");
    let grant = Arc::new(TestGrant::default());
    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact("amber-fox-glow", "shell", &content, true)),
    );

    let (root, _extension) = initialized(section_with(
        temp.path(),
        json!({ "max_output_bytes": 700 }),
    ))
    .await;
    let scope = caller_with_grant(&root, Arc::clone(&grant));
    let unaffordable = read(
        &scope,
        json!({
            "path": "artifact://amber-fox-glow",
            "start_line": 1,
            "end_line": 1
        }),
    )
    .await;
    assert!(unaffordable.is_error, "{}", unaffordable.output);
    assert!(
        error_text(&unaffordable).contains("cannot fit within the output budget"),
        "{}",
        unaffordable.output
    );
    assert!(target(&unaffordable)["output"].is_null());
    assert!(!unaffordable.output.contains(&"x".repeat(16)));

    let affordable = read(
        &scope,
        json!({
            "path": "artifact://amber-fox-glow",
            "start_line": 2,
            "end_line": 3
        }),
    )
    .await;
    assert!(!affordable.is_error, "{}", affordable.output);
    assert!(!affordable.truncated, "{}", affordable.output);
    assert_eq!(output(&affordable), format!("{COMPLETE_PREFIX}\ndone\n"));
    assert_eq!(
        target(&affordable)["feedback"]["message"],
        "artifact://amber-fox-glow (tool: shell; completeness: complete)"
    );
}

#[tokio::test]
async fn explicit_range_whose_envelope_would_clip_is_rejected() {
    let temp = TempDir::new().unwrap();
    let content = "\"quoted\"\\slash\nend\n";
    let grant = Arc::new(TestGrant::default());
    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact("amber-fox-glow", "shell", content, true)),
    );

    let (root, _extension) = initialized(section_with(
        temp.path(),
        json!({ "max_output_bytes": 4_096 }),
    ))
    .await;
    let scope = caller_with_grant(&root, Arc::clone(&grant));
    let arguments = json!({
        "path": "artifact://amber-fox-glow",
        "start_line": 1,
        "end_line": 1
    });
    let full = read(&scope, arguments.clone()).await;
    assert!(!full.is_error, "{}", full.output);
    let exact_len = full.output.len();
    assert!(exact_len > 0);

    let (tight_root, _extension) = initialized(section_with(
        temp.path(),
        json!({ "max_output_bytes": exact_len - 1 }),
    ))
    .await;
    let tight_scope = caller_with_grant(&tight_root, Arc::clone(&grant));
    let rejected = read(&tight_scope, arguments).await;
    assert!(rejected.is_error, "{}", rejected.output);
    assert!(
        error_text(&rejected).contains("cannot fit within the output budget"),
        "{}",
        rejected.output
    );
    assert!(!rejected.output.contains("quoted"));
    assert!(target(&rejected)["output"].is_null());
}

#[tokio::test]
async fn hashline_mode_keeps_selectors_on_artifact_text_and_prefix_outside() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(
        temp.path(),
        json!({ "edit_mode": "hashline" }),
    ))
    .await;
    let grant = Arc::new(TestGrant::default());
    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact(
            "amber-fox-glow",
            "shell",
            "first\nsecond\n",
            true,
        )),
    );
    let scope = caller_with_grant(&root, Arc::clone(&grant));
    let result = read(
        &scope,
        json!({
            "path": "artifact://amber-fox-glow",
            "start_line": 2,
            "end_line": 2
        }),
    )
    .await;
    assert!(!result.is_error, "{}", result.output);
    assert!(!result.truncated, "{}", result.output);
    let body = output(&result);
    assert!(body.starts_with(COMPLETE_PREFIX), "{}", body);
    let rest = &body[COMPLETE_PREFIX.len()..];
    assert!(rest.starts_with("[artifact://amber-fox-glow#"), "{rest}");
    assert!(rest.contains("\n2:second"), "{rest}");
    assert!(!rest.contains("1:first"), "{rest}");
}

#[tokio::test]
async fn forwarded_alias_uses_only_requested_locator_in_provenance_and_feedback() {
    let temp = TempDir::new().unwrap();
    let content = "alias-secret\nsecond-line\n";
    let grant = Arc::new(TestGrant::default());
    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact("amber-fox-glow", "shell", content, true)),
    );
    let (root, _extension) = initialized(section_with(
        temp.path(),
        json!({ "max_output_bytes": 4_096 }),
    ))
    .await;
    register_alias(&root);
    let scope = caller_with_grant(&root, Arc::clone(&grant));

    let complete = read(
        &scope,
        json!({ "path": "alias://visible-name" }),
    )
    .await;
    assert!(!complete.is_error, "{}", complete.output);
    assert_eq!(
        output(&complete),
        format!(
            "alias://visible-name (tool: shell; completeness: complete)\n{content}"
        )
    );
    assert!(
        !complete.output.contains("amber-fox-glow"),
        "forwarded destination leaked: {}",
        complete.output
    );
    let complete_target = target(&complete);
    assert_eq!(complete_target["path"], "alias://visible-name");
    assert_eq!(
        complete_target["feedback"]["message"],
        "alias://visible-name (tool: shell; completeness: complete)"
    );
    assert_eq!(complete_target["feedback"]["data"]["id"], "visible-name");
    assert_eq!(complete_target["feedback"]["data"]["tool"], "shell");
    assert_eq!(complete_target["feedback"]["data"]["complete"], true);

    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact(
            "amber-fox-glow",
            "shell",
            "incomplete-secret",
            false,
        )),
    );
    let incomplete = read(
        &scope,
        json!({ "path": "alias://visible-name" }),
    )
    .await;
    assert!(!incomplete.is_error, "{}", incomplete.output);
    assert_eq!(
        output(&incomplete),
        "alias://visible-name (tool: shell; completeness: incomplete; remaining output is not recoverable)\nincomplete-secret"
    );
    assert!(
        !incomplete.output.contains("amber-fox-glow"),
        "forwarded destination leaked for incomplete: {}",
        incomplete.output
    );
    assert_eq!(
        target(&incomplete)["feedback"]["data"]["complete"],
        false
    );

    grant.insert(
        "amber-fox-glow",
        Entry::Found(artifact("amber-fox-glow", "shell", content, true)),
    );
    let arguments = json!({
        "path": "alias://visible-name",
        "start_line": 1,
        "end_line": 1
    });
    let full = read(&scope, arguments.clone()).await;
    assert!(!full.is_error, "{}", full.output);
    let exact_len = full.output.len();

    let (exact_root, _extension) = initialized(section_with(
        temp.path(),
        json!({ "max_output_bytes": exact_len }),
    ))
    .await;
    register_alias(&exact_root);
    let exact_scope = caller_with_grant(&exact_root, Arc::clone(&grant));
    let exact = read(&exact_scope, arguments.clone()).await;
    assert!(!exact.is_error, "{}", exact.output);
    assert!(!exact.truncated, "{}", exact.output);
    assert_eq!(
        output(&exact),
        "alias://visible-name (tool: shell; completeness: complete)\nalias-secret\n"
    );

    let (tight_root, _extension) = initialized(section_with(
        temp.path(),
        json!({ "max_output_bytes": exact_len - 1 }),
    ))
    .await;
    register_alias(&tight_root);
    let tight_scope = caller_with_grant(&tight_root, Arc::clone(&grant));
    let tight = read(&tight_scope, arguments).await;
    assert!(tight.is_error, "{}", tight.output);
    assert!(
        error_text(&tight).contains("cannot fit within the output budget"),
        "{}",
        tight.output
    );
    assert!(!tight.output.contains("amber-fox-glow"));
}

#[tokio::test]
async fn same_session_recall_accepts_other_producer_agent_and_execution() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({}))).await;
    let grant = Arc::new(TestGrant::default());
    let mut result = artifact("amber-fox-glow", "shell", "other-producer-output", true);
    result.agent_id = AgentId::new("other-agent-7");
    result.execution_id = Some("supervised-task-execution-9".to_string());
    grant.insert("amber-fox-glow", Entry::Found(result));
    let scope = caller_with_grant(&root, Arc::clone(&grant));
    assert_eq!(
        scope
            .get_inherited::<rcode_protocol::AgentContextState>(&keys::AGENT_CONTEXT)
            .unwrap()
            .unwrap()
            .agent_id
            .0,
        "agent-1"
    );
    let recalled = read(
        &scope,
        json!({ "path": "artifact://amber-fox-glow" }),
    )
    .await;
    assert!(!recalled.is_error, "{}", recalled.output);
    assert_eq!(
        output(&recalled),
        format!("{COMPLETE_PREFIX}other-producer-output")
    );
    assert_eq!(
        target(&recalled)["feedback"]["data"]["id"],
        "amber-fox-glow"
    );
    assert_eq!(grant.scopes.lock().unwrap().as_slice(), &[scope.id()]);
}
