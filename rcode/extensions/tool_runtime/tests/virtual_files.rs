//! Virtual file integration scenarios: PROTO-API-04, TOOL-API-06, TOOL-ACC-13..15.

mod common;

use async_trait::async_trait;
use common::{call, caller, config_document, execute, init, initialized, section_with};
use omp_edit::store::file_hash;
use rcode_core::{BoxFuture, CoreError, CoreResult, HookOutcome, Scope};
use rcode_protocol::{
    hooks, ToolResultHookPayload,
    keys, BgTaskAck, BgTaskAdmission, BgTaskDelay, BgTaskId, BgTaskInvocation, BgTaskOwner,
    BgTaskSnapshot, BgTaskStatus, BgTaskStopOutcome, BgTaskSummary, BgTaskWaitOutcome,
    BgTaskWaitRequest, BgTaskWork, BGTASK_RECORD_VERSION,
    ApprovalBroker, ApprovalOperation, FileOperation, SessionId, ToolCallResult,
    VirtualFileChange, VirtualFileCommit, VirtualFileCommitResult, VirtualFileExpected,
    VirtualFileFeedback, VirtualFileProvider, VirtualFileRegistry, VirtualFileRequest,
    VirtualFileSnapshot, VirtualFileVersion,
};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

#[derive(Default)]
struct ProviderState {
    files: HashMap<String, (String, u64)>,
    requests: Vec<VirtualFileRequest>,
    commits: Vec<VirtualFileCommit>,
    conflict_once: bool,
    snapshot_feedback: HashMap<String, VirtualFileFeedback>,
    commit_feedback: HashMap<String, VirtualFileFeedback>,
    actual_text_once: HashMap<String, String>,
}

#[derive(Default)]
struct TextProvider(Mutex<ProviderState>);

struct BackgroundOwner {
    session_scope: Scope,
    job: Mutex<Option<tokio::task::JoinHandle<ToolCallResult>>>,
}

#[async_trait]
impl BgTaskOwner for BackgroundOwner {
    fn delay(&self, duration: Duration) -> BgTaskDelay {
        Box::pin(tokio::time::sleep(duration))
    }

    fn admit(&self, caller: &Scope, invocation: &BgTaskInvocation) -> CoreResult<BgTaskAdmission> {
        let id = BgTaskId::new(invocation.options.id.clone().unwrap());
        id.validate()?;
        let scope = caller.fork_supervised(&self.session_scope)?;
        scope.set_local(&keys::BGTASK_CURRENT_TASK, id.clone());
        Ok(BgTaskAdmission::new(id, invocation.origin()?, scope))
    }

    fn abandon_pending(&self, _admission: &BgTaskAdmission) {}

    fn transfer(&self, admission: BgTaskAdmission, invocation: BgTaskInvocation, work: BgTaskWork) -> CoreResult<BgTaskAck> {
        let ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: admission.task_id.clone(),
            description: invocation.options.description.clone(),
            policy: invocation.options.policy,
            origin: invocation.origin()?,
        };
        ack.validate()?;
        let future = match work {
            BgTaskWork::Future(future) => future,
            BgTaskWork::Factory(factory) => factory(admission.scope.clone()),
        };
        *self.job.lock().unwrap() = Some(tokio::spawn(future));
        Ok(ack)
    }

    async fn state(&self, _: &Scope, _: &BgTaskId) -> CoreResult<Option<BgTaskStatus>> { Ok(None) }
    async fn list(&self, _: &Scope) -> CoreResult<Vec<BgTaskSummary>> { Ok(Vec::new()) }
    async fn get(&self, _: &Scope, _: &BgTaskId) -> CoreResult<Option<BgTaskSnapshot>> { Ok(None) }
    async fn stop(&self, _: &Scope, _: &BgTaskId) -> CoreResult<Option<BgTaskStopOutcome>> { Ok(None) }
    async fn wait(&self, _: &Scope, _: BgTaskWaitRequest) -> CoreResult<BgTaskWaitOutcome> {
        Ok(BgTaskWaitOutcome { matched: false, timed_out: false, tasks: Vec::new() })
    }
}

fn conflict() -> CoreError {
    CoreError::External {
        extension: "virtual_test".into(),
        message: "version conflict".into(),
    }
}

fn matches_expected(expected: &VirtualFileExpected, value: Option<&(String, u64)>) -> bool {
    match (expected, value) {
        (VirtualFileExpected::Missing, None) => true,
        (VirtualFileExpected::Version(version), Some((_, current))) => {
            *version == VirtualFileVersion(current.to_string())
        }
        _ => false,
    }
}

#[async_trait]
impl VirtualFileProvider for TextProvider {
    async fn read(&self, request: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> {
        let mut state = self.0.lock().unwrap();
        state.requests.push(request.clone());
        Ok(state.files.get(&request.path).map(|(text, version)| VirtualFileSnapshot {
            text: text.clone(),
            version: VirtualFileVersion(version.to_string()),
            feedback: state.snapshot_feedback.get(&request.path).cloned(),
        }))
    }

    async fn commit(&self, request: &VirtualFileRequest, commit: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult> {
        let mut state = self.0.lock().unwrap();
        state.requests.push(request.clone());
        if state.conflict_once {
            state.conflict_once = false;
            if let Some((_, version)) = state.files.get_mut(&request.path) {
                *version += 1;
            }
            return Err(conflict());
        }
        if !matches_expected(&commit.expected, state.files.get(&request.path)) {
            return Err(conflict());
        }
        if let VirtualFileChange::Move { destination, destination_expected, .. } = &commit.change {
            if !matches_expected(destination_expected, state.files.get(destination)) {
                return Err(conflict());
            }
        }
        state.commits.push(commit.clone());
        let next = state.files.get(&request.path).map_or(1, |(_, version)| version + 1);
        let feedback = state.commit_feedback.get(&request.path).cloned();
        let is_delete = matches!(&commit.change, VirtualFileChange::Delete);
        let override_text = if is_delete { None } else { state.actual_text_once.remove(&request.path) };
        let version = match commit.change {
            VirtualFileChange::Put { text } => {
                let stored = override_text.clone().unwrap_or(text);
                state.files.insert(request.path.clone(), (stored, next));
                Some(VirtualFileVersion(next.to_string()))
            }
            VirtualFileChange::Delete => {
                state.files.remove(&request.path);
                None
            }
            VirtualFileChange::Move { destination, text, .. } => {
                let stored = override_text.clone().unwrap_or(text);
                state.files.remove(&request.path);
                state.files.insert(destination, (stored, next));
                Some(VirtualFileVersion(next.to_string()))
            }
        };
        Ok(VirtualFileCommitResult { version, actual_text: override_text, feedback })
    }
}

fn envelope(result: &ToolCallResult, status: &str, paths: &[&str]) -> Value {
    let value: Value = serde_json::from_str(&result.output).expect("virtual result JSON");
    assert_eq!(value["status"], status, "{}", result.output);
    assert_eq!(result.is_error, status != "success");
    let results = value["results"].as_array().expect("target outcomes");
    assert_eq!(results.len(), paths.len());
    for (target, path) in results.iter().zip(paths) {
        assert_eq!(target["path"], *path);
        assert!(target["truncated"].is_boolean());
        match target["status"].as_str().unwrap() {
            "success" => assert!(target["error"].is_null()),
            "failure" => assert!(!target["error"].is_null() || target["truncated"] == true),
            other => panic!("unexpected target status: {other}"),
        }
    }
    value
}

async fn fixture(rules: Value) -> (TempDir, Scope, Arc<TextProvider>) {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "edit_mode": "apply_patch",
        "virtual_files": rules,
    }))).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    registry.register("mem", provider.clone()).unwrap();
    (temp, root, provider)
}

async fn run(scope: &Scope, name: &str, args: Value) -> ToolCallResult {
    execute(scope, vec![call("call-1", name, args)]).await.remove(0)
}

#[tokio::test]
async fn virtual_read_write_and_edit_preserve_trusted_context() {
    let (_temp, root, provider) = fixture(json!([
        {"path":"mem://dir/../note", "action":"allow"}
    ])).await;
    let scope = caller(&root);
    let path = "mem://dir/../note";
    let written = run(&scope, "write", json!({"path":path,"content":"old\n"})).await;
    envelope(&written, "success", &[path]);
    let read = run(&scope, "read", json!({"path":path})).await;
    let value = envelope(&read, "success", &[path]);
    assert!(value["results"][0]["output"].as_str().unwrap().contains("old"));
    let input = "*** Begin Patch\n*** Update File: mem://dir/../note\n@@\n-old\n+new\n*** End Patch\n";
    let edited = run(&scope, "edit", json!({"input":input})).await;
    envelope(&edited, "success", &[path]);
    let state = provider.0.lock().unwrap();
    assert_eq!(state.files["dir/../note"].0, "new\n");
    assert!(state.requests.iter().any(|r| r.intent == FileOperation::Read));
    assert!(state.requests.iter().any(|r| r.intent == FileOperation::Write));
    assert!(state.requests.iter().filter(|r| r.intent == FileOperation::Edit).count() >= 2, "edit must read its preimage and commit");
    for request in &state.requests {
        assert_eq!(request.path, "dir/../note");
        assert_eq!(request.agent.session_id, SessionId::new("session-1"));
        assert_eq!(request.agent.agent_id.0, "agent-1");
        assert_eq!(request.turn.session_id, request.agent.session_id);
        assert_eq!(request.turn.agent_id, request.agent.agent_id);
        assert_eq!(request.turn.turn_id.0, "turn-1");
    }
}

#[tokio::test]
async fn explicit_virtual_read_exposes_populated_feedback_and_omits_empty_fields() {
    let (_temp, root, provider) = fixture(json!([
        {"path":"mem://rich", "action":"allow"},
        {"path":"mem://partial", "action":"allow"},
        {"path":"mem://empty", "action":"allow"}
    ])).await;
    {
        let mut state = provider.0.lock().unwrap();
        for path in ["rich", "partial", "empty"] {
            state.files.insert(path.into(), (format!("{path}\n"), 1));
        }
        state.snapshot_feedback.insert("rich".into(), VirtualFileFeedback {
            message: Some("read note".into()),
            data: Some(json!({"etag": "v1", "tags": ["a", 2]})),
            warnings: vec!["warn one".into(), "warn two".into()],
            suggestions: vec!["try this".into()],
        });
        state.snapshot_feedback.insert("partial".into(), VirtualFileFeedback {
            warnings: vec!["only warning".into()],
            ..VirtualFileFeedback::default()
        });
        state.snapshot_feedback.insert("empty".into(), VirtualFileFeedback::default());
    }
    let scope = caller(&root);

    let rich = run(&scope, "read", json!({"path":"mem://rich"})).await;
    let value = envelope(&rich, "success", &["mem://rich"]);
    assert_eq!(value["results"][0]["feedback"], json!({
        "message": "read note",
        "data": {"etag": "v1", "tags": ["a", 2]},
        "warnings": ["warn one", "warn two"],
        "suggestions": ["try this"]
    }));
    let output = value["results"][0]["output"].as_str().unwrap();
    assert!(output.contains("rich"), "{output}");
    assert!(!output.contains("read note"), "{output}");

    let partial = run(&scope, "read", json!({"path":"mem://partial"})).await;
    let value = envelope(&partial, "success", &["mem://partial"]);
    assert_eq!(value["results"][0]["feedback"], json!({"warnings": ["only warning"]}));

    let empty = run(&scope, "read", json!({"path":"mem://empty"})).await;
    let value = envelope(&empty, "success", &["mem://empty"]);
    assert!(value["results"][0].get("feedback").is_none(), "{}", empty.output);

    let state = provider.0.lock().unwrap();
    assert_eq!(state.requests.len(), 3);
    assert!(state.requests.iter().all(|request| request.intent == FileOperation::Read));
}

#[tokio::test]
async fn virtual_write_uses_actual_text_byte_count_and_hides_preimage_feedback() {
    let (_temp, root, provider) = fixture(json!([
        {"path":"mem://normalized", "action":"allow"},
        {"path":"mem://fallback", "action":"allow"}
    ])).await;
    let actual = "NORMALIZED-é\n";
    let submitted = "short";
    let fallback_content = "plain body\n";
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("normalized".into(), ("old\n".into(), 1));
        state.files.insert("fallback".into(), ("old\n".into(), 1));
        state.snapshot_feedback.insert("normalized".into(), VirtualFileFeedback {
            message: Some("preimage-secret".into()),
            ..VirtualFileFeedback::default()
        });
        state.snapshot_feedback.insert("fallback".into(), VirtualFileFeedback {
            message: Some("preimage-secret".into()),
            ..VirtualFileFeedback::default()
        });
        state.commit_feedback.insert("normalized".into(), VirtualFileFeedback {
            message: Some("commit message".into()),
            data: Some(json!({"normalized": true})),
            warnings: vec!["commit warning".into()],
            suggestions: vec!["commit suggestion".into()],
        });
        state.commit_feedback.insert("fallback".into(), VirtualFileFeedback::default());
        state.actual_text_once.insert("normalized".into(), actual.into());
    }
    let scope = caller(&root);

    let written = run(&scope, "write", json!({"path":"mem://normalized","content":submitted})).await;
    let value = envelope(&written, "success", &["mem://normalized"]);
    let target = &value["results"][0];
    assert_eq!(target["output"], format!("wrote {} bytes to mem://normalized", actual.len()));
    assert_eq!(target["feedback"], json!({
        "message": "commit message",
        "data": {"normalized": true},
        "warnings": ["commit warning"],
        "suggestions": ["commit suggestion"]
    }));
    assert!(target.get("actual_text").is_none(), "{}", written.output);
    assert!(!written.output.contains("NORMALIZED-é"), "{}", written.output);
    assert!(!written.output.contains(submitted), "{}", written.output);
    assert!(!written.output.contains("preimage-secret"), "{}", written.output);

    let fallback = run(&scope, "write", json!({"path":"mem://fallback","content":fallback_content})).await;
    let value = envelope(&fallback, "success", &["mem://fallback"]);
    let target = &value["results"][0];
    assert_eq!(target["output"], format!("wrote {} bytes to mem://fallback", fallback_content.len()));
    assert!(target.get("feedback").is_none(), "{}", fallback.output);
    assert!(!fallback.output.contains("plain body"), "{}", fallback.output);
    assert!(!fallback.output.contains("preimage-secret"), "{}", fallback.output);

    let state = provider.0.lock().unwrap();
    assert_eq!(state.files["normalized"], (actual.to_string(), 2));
    assert_eq!(state.files["fallback"], (fallback_content.to_string(), 2));
    assert_eq!(state.requests.len(), 4, "preimage reads and commits only");
    assert!(state.requests.iter().all(|request| request.intent == FileOperation::Write));
    assert_eq!(state.commits.len(), 2);
    match &state.commits[0].change {
        VirtualFileChange::Put { text } => assert_eq!(text, submitted),
        other => panic!("expected submitted put, got {other:?}"),
    }
}

#[tokio::test]
async fn virtual_edit_hides_preimage_feedback_and_exposes_commit_feedback() {
    let (_temp, root, provider) = fixture(json!([
        {"path":"mem://commit", "action":"allow"},
        {"path":"mem://hidden", "action":"allow"}
    ])).await;
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("commit".into(), ("old\n".into(), 1));
        state.files.insert("hidden".into(), ("old\n".into(), 1));
        state.snapshot_feedback.insert("commit".into(), VirtualFileFeedback {
            message: Some("preimage-secret".into()),
            warnings: vec!["preimage-warning".into()],
            ..VirtualFileFeedback::default()
        });
        state.snapshot_feedback.insert("hidden".into(), VirtualFileFeedback {
            message: Some("preimage-secret".into()),
            ..VirtualFileFeedback::default()
        });
        state.commit_feedback.insert("commit".into(), VirtualFileFeedback {
            message: Some("edit commit".into()),
            data: Some(json!({"lines": 1})),
            warnings: vec!["commit warning".into()],
            suggestions: vec!["commit suggestion".into()],
        });
    }
    let input = "*** Begin Patch\n*** Update File: mem://commit\n@@\n-old\n+new\n*** Update File: mem://hidden\n@@\n-old\n+new\n*** End Patch\n";
    let result = run(&caller(&root), "edit", json!({"input":input})).await;
    let value = envelope(&result, "success", &["mem://commit", "mem://hidden"]);
    assert_eq!(value["results"][0]["feedback"], json!({
        "message": "edit commit",
        "data": {"lines": 1},
        "warnings": ["commit warning"],
        "suggestions": ["commit suggestion"]
    }));
    assert!(value["results"][1].get("feedback").is_none(), "{}", result.output);
    assert!(!result.output.contains("preimage-secret"), "{}", result.output);
    assert!(!result.output.contains("preimage-warning"), "{}", result.output);
    let state = provider.0.lock().unwrap();
    assert_eq!(state.files["commit"].0, "new\n");
    assert_eq!(state.files["hidden"].0, "new\n");
    assert_eq!(state.requests.len(), 4);
    assert!(state.requests.iter().all(|request| request.intent == FileOperation::Edit));
    assert_eq!(state.commits.len(), 2);
}

#[tokio::test]
async fn failed_virtual_operation_omits_feedback() {
    let (_temp, root, provider) = fixture(json!([
        {"path":"mem://conflict", "action":"allow"}
    ])).await;
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("conflict".into(), ("old\n".into(), 1));
        state.conflict_once = true;
        state.snapshot_feedback.insert("conflict".into(), VirtualFileFeedback {
            message: Some("preimage-secret".into()),
            ..VirtualFileFeedback::default()
        });
        state.commit_feedback.insert("conflict".into(), VirtualFileFeedback {
            message: Some("forged".into()),
            ..VirtualFileFeedback::default()
        });
    }
    let input = "*** Begin Patch\n*** Update File: mem://conflict\n@@\n-old\n+new\n*** End Patch\n";
    let result = run(&caller(&root), "edit", json!({"input":input})).await;
    let value = envelope(&result, "failure", &["mem://conflict"]);
    assert_eq!(value["results"][0]["status"], "failure");
    assert!(value["results"][0]["error"].as_str().is_some_and(|error| !error.is_empty()));
    assert!(value["results"][0].get("feedback").is_none(), "{}", result.output);
    assert!(!result.output.contains("preimage-secret"), "{}", result.output);
    assert!(!result.output.contains("forged"), "{}", result.output);
}

#[tokio::test]
async fn virtual_move_exposes_commit_feedback_only_at_destination() {
    let (_temp, root, provider) = fixture(json!([
        {"path":"mem://source", "action":"allow"},
        {"path":"mem://destination", "action":"allow"}
    ])).await;
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("source".into(), ("old\n".into(), 7));
        state.snapshot_feedback.insert("source".into(), VirtualFileFeedback {
            message: Some("source-preimage-secret".into()),
            ..VirtualFileFeedback::default()
        });
        state.commit_feedback.insert("source".into(), VirtualFileFeedback {
            message: Some("moved".into()),
            data: Some(json!({"version": "8"})),
            warnings: vec!["move warning".into()],
            suggestions: vec!["move suggestion".into()],
        });
    }
    let input = "*** Begin Patch\n*** Update File: mem://source\n*** Move to: mem://destination\n@@\n-old\n+new\n*** End Patch\n";
    let result = run(&caller(&root), "edit", json!({"input":input})).await;
    let value = envelope(&result, "success", &["mem://source", "mem://destination"]);
    assert!(value["results"][0].get("feedback").is_none(), "{}", result.output);
    assert_eq!(value["results"][1]["feedback"], json!({
        "message": "moved",
        "data": {"version": "8"},
        "warnings": ["move warning"],
        "suggestions": ["move suggestion"]
    }));
    assert!(!result.output.contains("source-preimage-secret"), "{}", result.output);
    let state = provider.0.lock().unwrap();
    assert!(!state.files.contains_key("source"));
    assert_eq!(state.files["destination"].0, "new\n");
    assert_eq!(state.commits.len(), 1);
    assert_eq!(state.requests.len(), 3, "source and destination preimages plus one commit");
    assert!(state.requests.iter().all(|request| request.intent == FileOperation::Edit));
    assert_eq!(state.requests.iter().filter(|request| request.path == "source").count(), 2);
    assert_eq!(state.requests.iter().filter(|request| request.path == "destination").count(), 1);
}

#[tokio::test]
async fn normalized_virtual_edit_uses_actual_text_for_hashline_snapshots_and_display() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "edit_mode": "hashline",
        "virtual_files": [{"path":"mem://note", "action":"allow"}]
    }))).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("note".into(), ("old\n".into(), 1));
        state.actual_text_once.insert("note".into(), "NORMALIZED\n".into());
    }
    registry.register("mem", provider.clone()).unwrap();
    let scope = caller(&root);
    let read = run(&scope, "read", json!({"path":"mem://note"})).await;
    let value = envelope(&read, "success", &["mem://note"]);
    let first_header = value["results"][0]["output"].as_str().unwrap().lines().next().unwrap().to_owned();
    let read_requests = {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.requests.len(), 1, "explicit read records one provider read");
        assert!(state.requests.iter().all(|request| request.intent == FileOperation::Read && request.path == "note"));
        state.requests.len()
    };

    let staged_input = format!("{first_header}\nPUT 1.=1:\n+staged\n");
    let edited = run(&scope, "edit", json!({"input":staged_input})).await;
    let value = envelope(&edited, "success", &["mem://note"]);
    let output = value["results"][0]["output"].as_str().unwrap();
    assert!(output.contains("NORMALIZED"), "{output}");
    assert!(!output.contains("staged"), "{output}");
    assert!(value["results"][0].get("actual_text").is_none(), "{}", edited.output);
    let header = output.lines().next().unwrap();
    let inner = header.strip_prefix('[').unwrap().strip_suffix(']').unwrap();
    let (_, tag) = inner.rsplit_once('#').unwrap();
    assert_eq!(tag, file_hash("NORMALIZED\n").as_str());
    let after_first_edit = {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.files["note"], ("NORMALIZED\n".into(), 2));
        assert_eq!(state.commits.len(), 1);
        match &state.commits[0].change {
            VirtualFileChange::Put { text } => assert_eq!(text, "staged\n"),
            other => panic!("expected staged put, got {other:?}"),
        }
        assert_eq!(state.requests.len(), read_requests + 2, "one preimage read and one commit");
        assert!(state.requests[read_requests..].iter().all(|request| request.intent == FileOperation::Edit && request.path == "note"));
        state.requests.len()
    };

    let follow_up = format!("{header}\nPUT 1.=1:\n+second\n");
    let second = run(&scope, "edit", json!({"input":follow_up})).await;
    let value = envelope(&second, "success", &["mem://note"]);
    assert!(value["results"][0]["output"].as_str().unwrap().contains("second"));
    let state = provider.0.lock().unwrap();
    assert_eq!(state.files["note"], ("second\n".into(), 3));
    assert_eq!(state.commits.len(), 2);
    assert_eq!(state.requests.len(), after_first_edit + 2, "one preimage read and one commit");
    assert!(state.requests[after_first_edit..].iter().all(|request| request.intent == FileOperation::Edit && request.path == "note"));
}

#[tokio::test]
async fn virtual_results_without_feedback_omit_field_and_use_submitted_text() {
    let (_temp, root, provider) = fixture(json!([
        {"path":"mem://note", "action":"allow"}
    ])).await;
    provider.0.lock().unwrap().files.insert("note".into(), ("old\n".into(), 1));
    let scope = caller(&root);

    let read = run(&scope, "read", json!({"path":"mem://note"})).await;
    let value = envelope(&read, "success", &["mem://note"]);
    assert!(value["results"][0].get("feedback").is_none(), "{}", read.output);
    assert!(value["results"][0]["output"].as_str().unwrap().contains("old"));

    let content = "plain body\n";
    let written = run(&scope, "write", json!({"path":"mem://note","content":content})).await;
    let value = envelope(&written, "success", &["mem://note"]);
    assert!(value["results"][0].get("feedback").is_none(), "{}", written.output);
    assert_eq!(value["results"][0]["output"], format!("wrote {} bytes to mem://note", content.len()));
    assert!(!written.output.contains("plain body"), "{}", written.output);

    let input = "*** Begin Patch\n*** Update File: mem://note\n@@\n-plain body\n+edited body\n*** End Patch\n";
    let edited = run(&scope, "edit", json!({"input":input})).await;
    let value = envelope(&edited, "success", &["mem://note"]);
    assert!(value["results"][0].get("feedback").is_none(), "{}", edited.output);
    assert_eq!(provider.0.lock().unwrap().files["note"].0, "edited body\n");
}

#[tokio::test]
async fn policy_denial_and_unknown_scheme_never_fall_back_to_disk() {
    let (temp, root, provider) = fixture(json!([
        {"path":"mem://blocked", "action":"deny"},
        {"path":"mem://allowed", "operation":"read", "action":"allow"}
    ])).await;
    let scope = caller(&root);
    for path in ["mem://blocked", "mem://allowed", "unknown://file", "mem://"] {
        let result = run(&scope, "write", json!({"path":path,"content":"unsafe"})).await;
        assert!(result.is_error, "{path}: {}", result.output);
        assert!(!temp.path().join(path).exists());
    }
    assert!(provider.0.lock().unwrap().requests.is_empty());
}

#[tokio::test]
async fn approval_is_scoped_to_operation_and_rejection_prevents_provider_access() {
    let (_temp, root, provider) = fixture(json!([
        {"path":"mem://ask", "operation":"write", "action":"ask"}
    ])).await;
    let owner = root.require_service::<ApprovalBroker>().unwrap()
        .subscribe_session(SessionId::new("session-1")).unwrap();
    let scope = caller(&root);
    let mut task = tokio::spawn(async move {
        run(&scope, "write", json!({"path":"mem://ask","content":"no"})).await
    });
    let mut revision = owner.revision();
    let mut seen = HashSet::new();
    let result = loop {
        for request in owner.snapshot() {
            if seen.insert(request.request_id.clone()) {
                assert_eq!(request.agent_id.0, "agent-1");
                assert_eq!(request.turn_id.0, "turn-1");
                match &request.operation {
                    ApprovalOperation::VirtualFile { action, path, destination } => {
                        assert_eq!(*action, FileOperation::Write);
                        assert_eq!(path, "mem://ask");
                        assert!(destination.is_none());
                    }
                    other => panic!("unexpected approval: {other:?}"),
                }
                owner.respond(&request.request_id, false, Some("use another target".into())).unwrap();
            }
        }
        tokio::select! {
            joined = &mut task => break joined.unwrap(),
            changed = owner.wait_for_change(revision) => revision = changed.expect("approval owner remains open"),
        }
    };
    assert_eq!(seen.len(), 1);
    let value = envelope(&result, "failure", &["mem://ask"]);
    assert!(value["results"][0]["error"].as_str().unwrap().contains("use another target"));
    assert!(provider.0.lock().unwrap().requests.is_empty());
}

#[tokio::test]
async fn conflict_does_not_overwrite_and_independent_mixed_edit_succeeds() {
    let (temp, root, provider) = fixture(json!([
        {"path":"mem://conflict", "action":"allow"}
    ])).await;
    provider.0.lock().unwrap().files.insert("conflict".into(), ("old\n".into(), 1));
    provider.0.lock().unwrap().conflict_once = true;
    std::fs::write(temp.path().join("disk.txt"), "before\n").unwrap();
    let scope = caller(&root);
    let input = "*** Begin Patch\n*** Update File: mem://conflict\n@@\n-old\n+new\n*** Update File: disk.txt\n@@\n-before\n+after\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input":input})).await;
    let value = envelope(&result, "partial", &["mem://conflict", "disk.txt"]);
    assert_eq!(value["results"][0]["status"], "failure");
    assert_eq!(value["results"][1]["status"], "success");
    assert_eq!(provider.0.lock().unwrap().files["conflict"], ("old\n".into(), 2));
    assert_eq!(std::fs::read_to_string(temp.path().join("disk.txt")).unwrap(), "after\n");
}

#[tokio::test]
async fn same_provider_move_commits_edited_text_atomically() {
    let (_temp, root, provider) = fixture(json!([
        {"path":"mem://source", "action":"allow"},
        {"path":"mem://destination", "action":"allow"}
    ])).await;
    provider.0.lock().unwrap().files.insert("source".into(), ("old\n".into(), 7));
    let scope = caller(&root);
    let input = "*** Begin Patch\n*** Update File: mem://source\n*** Move to: mem://destination\n@@\n-old\n+new\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input":input})).await;
    envelope(&result, "success", &["mem://source", "mem://destination"]);

    let state = provider.0.lock().unwrap();
    assert!(!state.files.contains_key("source"));
    assert_eq!(state.files["destination"].0, "new\n");
    assert_eq!(state.commits.len(), 1);
    assert_eq!(state.commits[0].expected, VirtualFileExpected::Version(VirtualFileVersion("7".into())));
    match &state.commits[0].change {
        VirtualFileChange::Move { destination, destination_expected, text } => {
            assert_eq!(destination, "destination");
            assert_eq!(*destination_expected, VirtualFileExpected::Missing);
            assert_eq!(text, "new\n");
        }
        other => panic!("expected a single conditional move, got {other:?}"),
    }
}

#[tokio::test]
async fn cross_domain_move_fails_without_blocking_independent_target() {
    let (temp, root, provider) = fixture(json!([
        {"path":"mem://source", "action":"allow"},
        {"path":"mem://independent", "action":"allow"}
    ])).await;
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("source".into(), ("old\n".into(), 1));
        state.files.insert("independent".into(), ("before\n".into(), 1));
    }
    std::fs::write(temp.path().join("destination.txt"), "untouched\n").unwrap();
    let scope = caller(&root);
    let input = "*** Begin Patch\n*** Update File: mem://source\n*** Move to: destination.txt\n@@\n-old\n+new\n*** Update File: mem://independent\n@@\n-before\n+after\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input":input})).await;
    let value = envelope(&result, "partial", &["mem://source", "destination.txt", "mem://independent"]);
    assert_eq!(value["results"][0]["status"], "failure");
    assert_eq!(value["results"][1]["status"], "failure");
    assert_eq!(value["results"][2]["status"], "success");
    assert_eq!(std::fs::read_to_string(temp.path().join("destination.txt")).unwrap(), "untouched\n");
    let state = provider.0.lock().unwrap();
    assert_eq!(state.files["source"], ("old\n".into(), 1));
    assert_eq!(state.files["independent"].0, "after\n");
    assert!(state.commits.iter().all(|commit| !matches!(&commit.change, VirtualFileChange::Move { .. })));
}

#[tokio::test]
async fn replacement_registration_does_not_inherit_hashline_credit() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "edit_mode": "hashline",
        "virtual_files": [{"path":"mem://note", "action":"allow"}]
    }))).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let first = Arc::new(TextProvider::default());
    first.0.lock().unwrap().files.insert("note".into(), ("original\n".into(), 1));
    let registration = registry.register("mem", first.clone()).unwrap();
    let scope = caller(&root);
    let read = run(&scope, "read", json!({"path":"mem://note"})).await;
    let value = envelope(&read, "success", &["mem://note"]);
    let header = value["results"][0]["output"].as_str().unwrap().lines().next().unwrap();
    let tag = header.strip_prefix('[').and_then(|s| s.strip_suffix(']'))
        .and_then(|s| s.rsplit_once('#')).map(|(_, tag)| tag).expect("hashline snapshot tag");

    registry.unregister(&registration).unwrap();
    let replacement = Arc::new(TextProvider::default());
    replacement.0.lock().unwrap().files.insert("note".into(), ("original\n".into(), 1));
    registry.register("mem", replacement.clone()).unwrap();
    assert!(registry.unregister(&registration).is_err());
    let input = format!("[mem://note#{tag}]\nPUT 1.=1:\n+changed\n");
    let stale = run(&scope, "edit", json!({"input":input})).await;
    envelope(&stale, "failure", &["mem://note"]);
    assert_eq!(replacement.0.lock().unwrap().files["note"], ("original\n".into(), 1));
    assert!(replacement.0.lock().unwrap().commits.is_empty());
    assert_eq!(first.0.lock().unwrap().files["note"], ("original\n".into(), 1));

    let fresh = run(&scope, "read", json!({"path":"mem://note"})).await;
    let value = envelope(&fresh, "success", &["mem://note"]);
    let header = value["results"][0]["output"].as_str().unwrap().lines().next().unwrap();
    let tag = header.strip_prefix('[').and_then(|s| s.strip_suffix(']'))
        .and_then(|s| s.rsplit_once('#')).map(|(_, tag)| tag).expect("fresh hashline snapshot tag");
    let input = format!("[mem://note#{tag}]\nPUT 1.=1:\n+changed\n");
    let accepted = run(&scope, "edit", json!({"input":input})).await;
    envelope(&accepted, "success", &["mem://note"]);
    assert_eq!(replacement.0.lock().unwrap().files["note"].0, "changed\n");
}

#[tokio::test]
async fn hashline_bom_header_routes_to_virtual_provider() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "edit_mode": "hashline",
        "virtual_files": [{"path":"mem://note", "action":"allow"}]
    }))).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    provider.0.lock().unwrap().files.insert("note".into(), ("old\n".into(), 1));
    registry.register("mem", provider.clone()).unwrap();
    let scope = caller(&root);
    let read = run(&scope, "read", json!({"path":"mem://note"})).await;
    let value = envelope(&read, "success", &["mem://note"]);
    let header = value["results"][0]["output"].as_str().unwrap().lines().next().unwrap();
    let input = format!("\u{feff}{header}\nPUT 1.=1:\n+new\n");
    let result = run(&scope, "edit", json!({"input":input})).await;
    envelope(&result, "success", &["mem://note"]);
    assert_eq!(provider.0.lock().unwrap().files["note"].0, "new\n");
}

#[tokio::test]
async fn patch_reserved_rename_on_delete_never_reaches_disk() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "edit_mode": "patch",
        "virtual_files": []
    }))).await;
    let source = temp.path().join("source.txt");
    std::fs::write(&source, "keep\n").unwrap();
    let reserved = format!("file://{}", temp.path().join("destination.txt").display());
    let result = run(&caller(&root), "edit", json!({
        "path":"source.txt",
        "edits":[{"op":"delete", "rename":reserved}]
    })).await;
    assert!(result.is_error, "{}", result.output);
    assert_eq!(std::fs::read_to_string(&source).unwrap(), "keep\n");
    assert!(!temp.path().join("destination.txt").exists());
}

#[tokio::test]
async fn apply_patch_preserves_trailing_whitespace_in_virtual_key() {
    let (_temp, root, provider) = fixture(json!([
        {"path":"mem://note ", "action":"allow"}
    ])).await;
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("note ".into(), ("old\n".into(), 1));
        state.files.insert("note".into(), ("other\n".into(), 1));
    }
    let scope = caller(&root);
    let read = run(&scope, "read", json!({"path":"mem://note "})).await;
    envelope(&read, "success", &["mem://note "]);
    let input = "*** Begin Patch\n*** Update File: mem://note \n@@\n-old\n+new\n*** End Patch\n";
    let edited = run(&scope, "edit", json!({"input":input})).await;
    envelope(&edited, "success", &["mem://note "]);
    let state = provider.0.lock().unwrap();
    assert_eq!(state.files["note "].0, "new\n");
    assert_eq!(state.files["note"].0, "other\n");
}

fn change_result_identity<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let mut value: Value = serde_json::from_str(&payload.result.output).unwrap();
        value["results"][0]["output"] = json!("rewritten content");
        value["results"][0]["truncated"] = json!(true);
        payload.result.output = value.to_string();
        payload.result.call_id = "other-call".into();
        payload.result.name = "other-tool".into();
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn virtual_result_hook_cannot_change_invocation_identity() {
    let temp = TempDir::new().unwrap();
    let root = Scope::new_root(config_document(section_with(temp.path(), json!({
        "virtual_files": [{"path":"mem://note", "action":"allow"}]
    }))));
    root.hooks().register(&hooks::TOOL_AFTER_EXECUTE, 0, change_result_identity).unwrap();
    let _extension = init(&root).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    provider.0.lock().unwrap().files.insert("note".into(), ("value\n".into(), 1));
    registry.register("mem", provider).unwrap();
    let result = run(&caller(&root), "read", json!({"path":"mem://note"})).await;
    let value = envelope(&result, "success", &["mem://note"]);
    assert_eq!(value["results"][0]["output"], "rewritten content");
    assert!(result.truncated);
    assert_eq!(result.call_id, "call-1");
    assert_eq!(result.name, "read");
}

#[tokio::test]
async fn caller_registry_shadow_cannot_replace_root_provider() {
    let (_temp, root, provider) = fixture(json!([
        {"path":"mem://note", "action":"allow"},
        {"path":"other://note", "action":"allow"}
    ])).await;
    provider.0.lock().unwrap().files.insert("note".into(), ("root\n".into(), 1));
    let shadow_provider = Arc::new(TextProvider::default());
    shadow_provider.0.lock().unwrap().files.insert("note".into(), ("shadow\n".into(), 1));
    let shadow = Arc::new(VirtualFileRegistry::new());
    shadow.register("mem", shadow_provider.clone()).unwrap();
    shadow.register("other", shadow_provider.clone()).unwrap();
    let scope = caller(&root);
    scope.register_service::<VirtualFileRegistry>(shadow).unwrap();
    let result = run(&scope, "read", json!({"path":"mem://note"})).await;
    let value = envelope(&result, "success", &["mem://note"]);
    assert!(value["results"][0]["output"].as_str().unwrap().contains("root"));
    let written = run(&scope, "write", json!({"path":"mem://note","content":"written\n"})).await;
    envelope(&written, "success", &["mem://note"]);
    let input = "*** Begin Patch\n*** Update File: mem://note\n@@\n-written\n+edited\n*** End Patch\n";
    let edited = run(&scope, "edit", json!({"input":input})).await;
    envelope(&edited, "success", &["mem://note"]);
    assert_eq!(provider.0.lock().unwrap().files["note"].0, "edited\n");
    for (tool, args) in [
        ("read", json!({"path":"other://note"})),
        ("write", json!({"path":"other://note","content":"unsafe"})),
        ("edit", json!({"input":"*** Begin Patch\n*** Delete File: other://note\n*** End Patch\n"})),
    ] {
        let result = run(&scope, tool, args).await;
        assert!(result.is_error, "{tool}: {}", result.output);
    }
    assert!(shadow_provider.0.lock().unwrap().requests.is_empty());
}

#[tokio::test]
async fn patch_rename_then_delete_reports_only_committed_source() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "edit_mode": "patch",
        "virtual_files": [
            {"path":"mem://source", "action":"allow"},
            {"path":"mem://destination", "action":"allow"}
        ]
    }))).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    provider.0.lock().unwrap().files.insert("source".into(), ("old\n".into(), 1));
    registry.register("mem", provider.clone()).unwrap();
    let result = run(&caller(&root), "edit", json!({
        "path":"mem://source",
        "edits":[
            {"op":"update", "rename":"mem://destination", "diff":"@@\n-old\n+new"},
            {"op":"delete"}
        ]
    })).await;
    envelope(&result, "success", &["mem://source"]);
    let state = provider.0.lock().unwrap();
    assert!(!state.files.contains_key("source"));
    assert!(!state.files.contains_key("destination"));
    assert_eq!(state.commits.len(), 1);
    assert!(matches!(&state.commits[0].change, VirtualFileChange::Delete));
}

fn hide_edit_diagnostic<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.result.name == "edit" && payload.result.is_error {
            let mut value: Value = serde_json::from_str(&payload.result.output).unwrap();
            for target in value["results"].as_array_mut().unwrap() {
                if target["status"] == "failure" {
                    target["error"] = json!("diagnostic hidden");
                    target["truncated"] = json!(true);
                }
            }
            payload.result.output = value.to_string();
        }
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn hidden_hashline_rejection_does_not_grant_credit() {
    let temp = TempDir::new().unwrap();
    let root = Scope::new_root(config_document(section_with(temp.path(), json!({
        "edit_mode": "hashline",
        "max_output_bytes": 512,
        "virtual_files": [{"path":"mem://long", "action":"allow"}]
    }))));
    root.hooks().register(&hooks::TOOL_AFTER_EXECUTE, 0, hide_edit_diagnostic).unwrap();
    let _extension = init(&root).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    let content = (0..100).map(|i| format!("row-{i:03}-{}\n", "x".repeat(30))).collect::<String>();
    provider.0.lock().unwrap().files.insert("long".into(), (content.clone(), 1));
    registry.register("mem", provider.clone()).unwrap();
    let scope = caller(&root);
    let read = run(&scope, "read", json!({"path":"mem://long"})).await;
    let value = envelope(&read, "success", &["mem://long"]);
    let target = &value["results"][0];
    assert_eq!(target["truncated"], true);
    let output = target["output"].as_str().unwrap();
    assert!(!output.contains("90:"));
    let header = output.lines().next().unwrap();
    let input = format!("{header}\nPUT 90.=90:\n+changed\n");
    for _ in 0..2 {
        let result = run(&scope, "edit", json!({"input":input})).await;
        let value = envelope(&result, "failure", &["mem://long"]);
        assert_eq!(value["results"][0]["error"], "diagnostic hidden");
    }
    let state = provider.0.lock().unwrap();
    assert_eq!(state.files["long"].0, content);
    assert!(state.commits.is_empty());
}

#[tokio::test]
async fn background_virtual_result_keeps_identity_and_hook_content() {
    let temp = TempDir::new().unwrap();
    let root = Scope::new_root(config_document(section_with(temp.path(), json!({
        "virtual_files": [{"path":"mem://note", "action":"allow"}]
    }))));
    root.hooks().register(&hooks::TOOL_AFTER_EXECUTE, 0, change_result_identity).unwrap();
    let _extension = init(&root).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    provider.0.lock().unwrap().files.insert("note".into(), ("value\n".into(), 1));
    registry.register("mem", provider).unwrap();
    let scope = caller(&root);
    let owner = Arc::new(BackgroundOwner { session_scope: root.clone(), job: Mutex::new(None) });
    let service: Arc<dyn BgTaskOwner> = owner.clone();
    scope.register_service::<dyn BgTaskOwner>(service).unwrap();
    let ack = run(&scope, "read", json!({
        "path":"mem://note",
        "description":"read note",
        "bgtask":{"id":"virtual-read", "mode":"background"}
    })).await;
    assert!(!ack.is_error, "{}", ack.output);
    let job = owner.job.lock().unwrap().take().expect("background job");
    let result = job.await.unwrap();
    let value = envelope(&result, "success", &["mem://note"]);
    assert_eq!(value["results"][0]["output"], "rewritten content");
    assert!(result.truncated);
    assert_eq!(result.call_id, "call-1");
    assert_eq!(result.name, "read");
}

fn remove_failure_diagnostic<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let mut value: Value = serde_json::from_str(&payload.result.output).unwrap();
        value["results"][0]["error"] = Value::Null;
        payload.result.output = value.to_string();
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn virtual_hook_cannot_erase_failure_diagnostic_without_truncation() {
    let temp = TempDir::new().unwrap();
    let root = Scope::new_root(config_document(section_with(temp.path(), json!({
        "virtual_files": [{"path":"mem://missing", "action":"allow"}]
    }))));
    root.hooks().register(&hooks::TOOL_AFTER_EXECUTE, 0, remove_failure_diagnostic).unwrap();
    let _extension = init(&root).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    registry.register("mem", Arc::new(TextProvider::default())).unwrap();
    let result = run(&caller(&root), "read", json!({"path":"mem://missing"})).await;
    let value = envelope(&result, "failure", &["mem://missing"]);
    assert!(value["results"][0]["error"].as_str().is_some());
    assert_eq!(value["results"][0]["truncated"], false);
}

#[tokio::test]
async fn patch_commits_staged_destination_not_later_inspected_rename() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "edit_mode":"patch",
        "virtual_files":[
            {"path":"mem://source", "action":"allow"},
            {"path":"mem://actual", "action":"allow"},
            {"path":"mem://inspected", "action":"allow"}
        ]
    }))).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    provider.0.lock().unwrap().files.insert("source".into(), ("old\n".into(), 1));
    registry.register("mem", provider.clone()).unwrap();
    let result = run(&caller(&root), "edit", json!({
        "path":"mem://source",
        "edits":[
            {"op":"update", "rename":"mem://actual", "diff":"@@\n-old\n+changed"},
            {"op":"delete", "rename":"mem://inspected"},
            {"op":"create", "diff":"final"}
        ]
    })).await;
    envelope(&result, "success", &["mem://source", "mem://actual"]);
    let state = provider.0.lock().unwrap();
    assert!(!state.files.contains_key("source"));
    assert_eq!(state.files["actual"].0, "final\n");
    assert!(!state.files.contains_key("inspected"));
    assert!(matches!(&state.commits[0].change,
        VirtualFileChange::Move { destination, .. } if destination == "actual"));
}

#[cfg(unix)]
#[tokio::test]
async fn mixed_move_reports_written_destination_when_source_removal_fails() {
    use std::os::unix::fs::PermissionsExt;

    let (temp, root, provider) = fixture(json!([
        {"path":"mem://independent", "action":"allow"}
    ])).await;
    provider.0.lock().unwrap().files.insert("independent".into(), ("before\n".into(), 1));
    let directory = temp.path().join("source");
    std::fs::create_dir(&directory).unwrap();
    let source = directory.join("note.txt");
    std::fs::write(&source, "old\n").unwrap();
    let original_permissions = std::fs::metadata(&directory).unwrap().permissions();
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o555)).unwrap();
    let input = "*** Begin Patch\n*** Update File: source/note.txt\n*** Move to: destination.txt\n@@\n-old\n+new\n*** Update File: mem://independent\n@@\n-before\n+after\n*** End Patch\n";
    let result = run(&caller(&root), "edit", json!({"input":input})).await;
    std::fs::set_permissions(&directory, original_permissions).unwrap();
    let value = envelope(&result, "partial", &["source/note.txt", "destination.txt", "mem://independent"]);
    assert_eq!(value["results"][0]["status"], "failure");
    assert_eq!(value["results"][1]["status"], "success");
    assert_eq!(value["results"][2]["status"], "success");
    assert_eq!(std::fs::read_to_string(source).unwrap(), "old\n");
    assert_eq!(std::fs::read_to_string(temp.path().join("destination.txt")).unwrap(), "new\n");
    assert_eq!(provider.0.lock().unwrap().files["independent"].0, "after\n");
}

#[tokio::test]
async fn mixed_hashline_preserves_absolute_disk_target_with_relative_workspace() {
    let cwd = std::env::current_dir().unwrap();
    let temp = tempfile::Builder::new().prefix("virtual-absolute-").tempdir_in(&cwd).unwrap();
    let disk = temp.path().join("note.txt");
    std::fs::write(&disk, "disk old\n").unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "workspace_root":".",
        "edit_mode":"hashline",
        "virtual_files":[{"path":"mem://note", "action":"allow"}]
    }))).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    provider.0.lock().unwrap().files.insert("note".into(), ("virtual old\n".into(), 1));
    registry.register("mem", provider.clone()).unwrap();
    let scope = caller(&root);
    let disk_path = disk.to_str().unwrap();
    let disk_read = run(&scope, "read", json!({"path":disk_path})).await;
    assert!(!disk_read.is_error, "{}", disk_read.output);
    let tag = disk_read.output.lines().next().unwrap()
        .rsplit_once('#').unwrap().1.trim_end_matches(']');
    let virtual_read = run(&scope, "read", json!({"path":"mem://note"})).await;
    let value = envelope(&virtual_read, "success", &["mem://note"]);
    let virtual_header = value["results"][0]["output"].as_str().unwrap().lines().next().unwrap();
    let input = format!("[{disk_path}#{tag}]\nPUT 1.=1:\n+disk new\n{virtual_header}\nPUT 1.=1:\n+virtual new\n");
    let result = run(&scope, "edit", json!({"input":input})).await;
    envelope(&result, "success", &[disk_path, "mem://note"]);
    assert_eq!(std::fs::read_to_string(disk).unwrap(), "disk new\n");
    assert_eq!(provider.0.lock().unwrap().files["note"].0, "virtual new\n");
}

#[cfg(unix)]
#[tokio::test]
async fn mixed_symlink_alias_failure_is_not_lost_after_success() {
    use std::os::unix::fs::symlink;

    let (temp, root, provider) = fixture(json!([
        {"path":"mem://note", "action":"allow"}
    ])).await;
    std::fs::write(temp.path().join("real.txt"), "old\n").unwrap();
    symlink("real.txt", temp.path().join("alias.txt")).unwrap();
    provider.0.lock().unwrap().files.insert("note".into(), ("before\n".into(), 1));
    let input = "*** Begin Patch\n*** Update File: real.txt\n@@\n-old\n+changed\n*** Update File: alias.txt\n@@\n-absent\n+wrong\n*** Update File: mem://note\n@@\n-before\n+after\n*** End Patch\n";
    let result = run(&caller(&root), "edit", json!({"input":input})).await;
    let value: Value = serde_json::from_str(&result.output).unwrap();
    assert!(result.is_error, "{}", result.output);
    assert_eq!(value["status"], "partial");
    let results = value["results"].as_array().unwrap();
    assert!(results.iter().any(|item| (item["path"] == "real.txt" || item["path"] == "alias.txt") && item["status"] == "failure"), "{}", result.output);
    assert!(results.iter().any(|item| item["path"] == "mem://note" && item["status"] == "success"), "{}", result.output);
    assert_eq!(std::fs::read_to_string(temp.path().join("real.txt")).unwrap(), "changed\n");
    assert_eq!(provider.0.lock().unwrap().files["note"].0, "after\n");
}

#[tokio::test]
async fn patch_reports_earlier_cross_domain_destination_failure() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "edit_mode":"patch",
        "virtual_files":[
            {"path":"mem://source", "action":"allow"},
            {"path":"mem://last", "action":"allow"}
        ]
    }))).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    provider.0.lock().unwrap().files.insert("source".into(), ("old\n".into(), 1));
    registry.register("mem", provider.clone()).unwrap();
    let result = run(&caller(&root), "edit", json!({
        "path":"mem://source",
        "edits":[
            {"op":"update", "rename":"outside.txt", "diff":"@@\n-old\n+first"},
            {"op":"update", "rename":"mem://last", "diff":"@@\n-first\n+last"}
        ]
    })).await;
    let value: Value = serde_json::from_str(&result.output).unwrap();
    assert!(result.is_error, "{}", result.output);
    assert_eq!(value["status"], "failure");
    let results = value["results"].as_array().unwrap();
    for path in ["mem://source", "outside.txt"] {
        assert!(results.iter().any(|item| item["path"] == path && item["status"] == "failure"), "{}", result.output);
    }
    assert_eq!(provider.0.lock().unwrap().files["source"].0, "old\n");
    assert!(!temp.path().join("outside.txt").exists());
}

#[tokio::test]
async fn displayed_failed_diagnostic_never_grants_hashline_credit() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "edit_mode":"hashline", "max_output_bytes":2048,
        "virtual_files":[{"path":"mem://long", "action":"allow"}]
    }))).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    let content = (0..100).map(|i| format!("row-{i:03}-{}\n", "x".repeat(30))).collect::<String>();
    provider.0.lock().unwrap().files.insert("long".into(), (content.clone(), 1));
    registry.register("mem", provider.clone()).unwrap();
    let scope = caller(&root);
    let read = run(&scope, "read", json!({"path":"mem://long"})).await;
    let value = envelope(&read, "success", &["mem://long"]);
    let header = value["results"][0]["output"].as_str().unwrap().lines().next().unwrap();
    let input = format!("{header}\nPUT 90.=90:\n+changed\n");
    for _ in 0..2 {
        let result = run(&scope, "edit", json!({"input":input})).await;
        let value = envelope(&result, "failure", &["mem://long"]);
        assert!(value["results"][0]["error"].as_str().unwrap().contains("never displayed"), "{}", result.output);
        assert!(value["results"][0]["error"].as_str().unwrap().contains("row-089-"), "{}", result.output);
    }
    assert_eq!(provider.0.lock().unwrap().files["long"].0, content);
}

#[tokio::test]
async fn hidden_success_output_does_not_credit_changed_or_unread_lines() {
    let temp = TempDir::new().unwrap();
    let root = Scope::new_root(config_document(section_with(temp.path(), json!({
        "edit_mode":"hashline", "max_output_bytes":512,
        "virtual_files":[{"path":"mem://long", "action":"allow"}]
    }))));
    let captured = Arc::new(Mutex::new(None::<String>));
    let hook_capture = captured.clone();
    root.hooks().register(&hooks::TOOL_AFTER_EXECUTE, 0, move |_scope, payload| {
        let hook_capture = hook_capture.clone();
        Box::pin(async move {
            if payload.result.name == "edit" && !payload.result.is_error {
                let mut value: Value = serde_json::from_str(&payload.result.output).unwrap();
                *hook_capture.lock().unwrap() = value["results"][0]["output"].as_str().map(str::to_owned);
                value["results"][0]["output"] = json!("hidden");
                value["results"][0]["truncated"] = json!(true);
                payload.result.output = value.to_string();
            }
            Ok(HookOutcome::Continue)
        })
    }).unwrap();
    let _extension = init(&root).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    let content = (0..100).map(|i| format!("row-{i:03}-{}\n", "x".repeat(30))).collect::<String>();
    provider.0.lock().unwrap().files.insert("long".into(), (content, 1));
    registry.register("mem", provider.clone()).unwrap();
    let scope = caller(&root);
    let read = run(&scope, "read", json!({"path":"mem://long"})).await;
    let value = envelope(&read, "success", &["mem://long"]);
    assert_eq!(value["results"][0]["truncated"], true);
    let output = value["results"][0]["output"].as_str().unwrap();
    let header = output.lines().next().unwrap();
    let complete = output.rsplit_once('\n').unwrap().0;
    let last_seen = complete.lines().filter_map(|line| line.split_once(':')?.0.parse::<u32>().ok()).max().unwrap();
    assert!(last_seen < 90);
    let input = format!("{header}\nPUT 1.={last_seen}:\n+replacement\n");
    let edited = run(&scope, "edit", json!({"input":input})).await;
    let value = envelope(&edited, "success", &["mem://long"]);
    assert_eq!(value["results"][0]["output"], "hidden");
    let rendered = captured.lock().unwrap().clone().expect("captured original output");
    let new_header = rendered.lines().find(|line| line.starts_with("[mem://long#")).unwrap();
    let input = format!("{new_header}\nPUT 50.=50:\n+unread\n");
    let rejected = run(&scope, "edit", json!({"input":input})).await;
    envelope(&rejected, "failure", &["mem://long"]);
    assert_eq!(provider.0.lock().unwrap().commits.len(), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_workspace_aggregates_alias_failure_into_one_disk_outcome() {
    use std::os::unix::fs::symlink;

    let temp = TempDir::new().unwrap();
    let workspace = temp.path().join("real-workspace");
    let workspace_link = temp.path().join("workspace-link");
    std::fs::create_dir(&workspace).unwrap();
    symlink(&workspace, &workspace_link).unwrap();
    std::fs::write(workspace.join("real.txt"), "old\n").unwrap();
    symlink("real.txt", workspace.join("alias.txt")).unwrap();
    let (root, _extension) = initialized(section_with(&workspace_link, json!({
        "edit_mode":"apply_patch",
        "virtual_files":[{"path":"mem://note", "action":"allow"}]
    }))).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    provider.0.lock().unwrap().files.insert("note".into(), ("before\n".into(), 1));
    registry.register("mem", provider.clone()).unwrap();
    let input = "*** Begin Patch\n*** Update File: real.txt\n@@\n-old\n+changed\n*** Update File: alias.txt\n@@\n-absent\n+wrong\n*** Update File: mem://note\n@@\n-before\n+after\n*** End Patch\n";
    let result = run(&caller(&root), "edit", json!({"input":input})).await;
    let value: Value = serde_json::from_str(&result.output).unwrap();
    assert!(result.is_error, "{}", result.output);
    assert_eq!(value["status"], "partial");
    let results = value["results"].as_array().unwrap();
    let disk: Vec<_> = results.iter().filter(|item| item["path"] == "real.txt" || item["path"] == "alias.txt").collect();
    assert_eq!(disk.len(), 1, "{}", result.output);
    assert_eq!(disk[0]["status"], "failure");
    assert!(results.iter().any(|item| item["path"] == "mem://note" && item["status"] == "success"), "{}", result.output);
    assert_eq!(std::fs::read_to_string(workspace.join("real.txt")).unwrap(), "changed\n");
    assert_eq!(provider.0.lock().unwrap().files["note"].0, "after\n");
}

fn replace_read_with_complete_prefix<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.result.name == "read" && !payload.result.is_error {
            let mut value: Value = serde_json::from_str(&payload.result.output).unwrap();
            let output = value["results"][0]["output"].as_str().unwrap();
            let end = output.match_indices('\n').nth(1).unwrap().0 + 1;
            let prefix = output[..end].to_owned();
            value["results"][0]["output"] = json!(prefix);
            value["results"][0]["truncated"] = json!(true);
            payload.result.output = value.to_string();
        }
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn hook_read_prefix_marked_truncated_does_not_grant_credit() {
    let temp = TempDir::new().unwrap();
    let root = Scope::new_root(config_document(section_with(temp.path(), json!({
        "edit_mode":"hashline",
        "virtual_files":[{"path":"mem://note", "action":"allow"}]
    }))));
    root.hooks().register(&hooks::TOOL_AFTER_EXECUTE, 0, replace_read_with_complete_prefix).unwrap();
    let _extension = init(&root).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    provider.0.lock().unwrap().files.insert("note".into(), ("first\nsecond\nthird\n".into(), 1));
    registry.register("mem", provider.clone()).unwrap();
    let scope = caller(&root);
    let read = run(&scope, "read", json!({"path":"mem://note"})).await;
    let value = envelope(&read, "success", &["mem://note"]);
    assert_eq!(value["results"][0]["truncated"], true);
    let output = value["results"][0]["output"].as_str().unwrap();
    assert!(output.contains("1:first"));
    assert!(!output.contains("2:second"));
    let header = output.lines().next().unwrap();
    let input = format!("{header}\nPUT 1.=1:\n+changed\n");
    let result = run(&scope, "edit", json!({"input":input})).await;
    envelope(&result, "failure", &["mem://note"]);
    let state = provider.0.lock().unwrap();
    assert_eq!(state.files["note"].0, "first\nsecond\nthird\n");
    assert!(state.commits.is_empty());
}

#[tokio::test]
async fn patch_move_conflict_reports_actual_staged_destination() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "edit_mode":"patch",
        "virtual_files":[
            {"path":"mem://source", "action":"allow"},
            {"path":"mem://actual", "action":"allow"},
            {"path":"mem://inspected", "action":"allow"}
        ]
    }))).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("source".into(), ("old\n".into(), 1));
        state.conflict_once = true;
    }
    registry.register("mem", provider.clone()).unwrap();
    let result = run(&caller(&root), "edit", json!({
        "path":"mem://source",
        "edits":[
            {"op":"update", "rename":"mem://actual", "diff":"@@\n-old\n+changed"},
            {"op":"delete", "rename":"mem://inspected"},
            {"op":"create", "diff":"final"}
        ]
    })).await;
    let value: Value = serde_json::from_str(&result.output).unwrap();
    assert!(result.is_error, "{}", result.output);
    assert_eq!(value["status"], "failure");
    let results = value["results"].as_array().unwrap();
    for path in ["mem://source", "mem://actual"] {
        assert!(results.iter().any(|item| item["path"] == path && item["status"] == "failure"), "{}", result.output);
    }
    assert!(!results.iter().any(|item| item["path"] == "mem://inspected"), "{}", result.output);
    let state = provider.0.lock().unwrap();
    assert_eq!(state.files["source"].0, "old\n");
    assert!(!state.files.contains_key("actual"));
    assert!(!state.files.contains_key("inspected"));
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_workspace_merges_alias_policy_denial_without_exposing_canonical_path() {
    use std::os::unix::fs::symlink;

    let temp = TempDir::new().unwrap();
    let workspace = temp.path().join("real-workspace");
    let workspace_link = temp.path().join("workspace-link");
    std::fs::create_dir(&workspace).unwrap();
    symlink(&workspace, &workspace_link).unwrap();
    std::fs::write(workspace.join("real.txt"), "old\n").unwrap();
    symlink("real.txt", workspace.join("alias.txt")).unwrap();
    let (root, _extension) = initialized(section_with(&workspace_link, json!({
        "edit_mode":"apply_patch",
        "file_policy":[{"path":"alias.txt", "operation":"edit", "action":"deny"}],
        "virtual_files":[{"path":"mem://note", "action":"allow"}]
    }))).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    provider.0.lock().unwrap().files.insert("note".into(), ("before\n".into(), 1));
    registry.register("mem", provider.clone()).unwrap();
    let input = "*** Begin Patch\n*** Update File: real.txt\n@@\n-old\n+changed\n*** Update File: alias.txt\n@@\n-changed\n+denied\n*** Update File: mem://note\n@@\n-before\n+after\n*** End Patch\n";
    let result = run(&caller(&root), "edit", json!({"input":input})).await;
    let value: Value = serde_json::from_str(&result.output).unwrap();
    assert!(result.is_error, "{}", result.output);
    assert_eq!(value["status"], "partial");
    let results = value["results"].as_array().unwrap();
    let disk: Vec<_> = results.iter().filter(|item| item["path"] == "real.txt" || item["path"] == "alias.txt").collect();
    assert_eq!(disk.len(), 1, "{}", result.output);
    assert_eq!(disk[0]["status"], "failure");
    assert!(disk[0]["error"].as_str().unwrap().contains("denied by file policy"));
    assert!(results.iter().any(|item| item["path"] == "mem://note" && item["status"] == "success"), "{}", result.output);
    let canonical = std::fs::canonicalize(workspace.join("real.txt")).unwrap();
    assert!(!result.output.contains(canonical.to_str().unwrap()), "{}", result.output);
    assert_eq!(std::fs::read_to_string(workspace.join("real.txt")).unwrap(), "changed\n");
    assert_eq!(provider.0.lock().unwrap().files["note"].0, "after\n");
}
