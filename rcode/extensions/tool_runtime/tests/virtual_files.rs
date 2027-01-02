//! Virtual file integration scenarios: PROTO-API-04, TOOL-API-06, TOOL-ACC-13..15.

mod common;
#[path = "virtual_files/forwarding.rs"]
mod forwarding;
#[path = "virtual_files/support.rs"]
mod support;

use async_trait::async_trait;
use common::{call, caller, config_document, execute, init, initialized, section_with};
use omp_edit::store::file_hash;
use rcode_core::{BoxFuture, CoreError, CoreResult, EventReceiver, HookOutcome, Scope, ScopeFilter, ScopeId};
use rcode_protocol::{
    hooks, topics, ToolResultHookPayload,
    keys, BgTaskAck, BgTaskAdmission, BgTaskDelay, BgTaskId, BgTaskInvocation, BgTaskOwner,
    BgTaskSnapshot, BgTaskStatus, BgTaskStopOutcome, BgTaskSummary, BgTaskWaitOutcome,
    BgTaskWaitRequest, BgTaskWork, BGTASK_RECORD_VERSION,
    AgentId, ApprovalBroker, ApprovalOperation, ApprovalOwner, ApprovalRequest, DialogMessage,
    FileAction, FileApprovalPreview, FileOperation, SessionId, ToolCallRequest, ToolCallResult, ToolExecutor,
    ToolPresentation, ToolPresentationOwner, ToolPresentationStatus, ToolResultDisplay, TurnId,
    VirtualFileChange, VirtualFileCommit, VirtualFileCommitResult, VirtualFileExpected,
    VirtualFileFeedback, VirtualFilePolicy, VirtualFileProvider, VirtualFileRegistry,
    VirtualFileRequest, VirtualFileRoute, VirtualFileSnapshot, VirtualFileVersion,
    VirtualReadApprovalPreview,
};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU16;
use std::time::Duration;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

#[derive(Default)]
struct ProviderState {
    files: HashMap<String, (String, u64)>,
    requests: Vec<VirtualFileRequest>,
    scopes: Vec<ScopeId>,
    lineages: Vec<Vec<ScopeId>>,
    commits: Vec<VirtualFileCommit>,
    conflict_once: bool,
    snapshot_feedback: HashMap<String, VirtualFileFeedback>,
    commit_feedback: HashMap<String, VirtualFileFeedback>,
    actual_text_once: HashMap<String, String>,
    default_action: Option<FileAction>,
    default_action_calls: Vec<VirtualFileRequest>,
    withheld: HashSet<String>,
    route: Option<VirtualFileRoute>,
    route_by_path: HashMap<String, VirtualFileRoute>,
    route_failure: bool,
    route_requests: Vec<VirtualFileRequest>,
    route_scopes: Vec<ScopeId>,
    route_lineages: Vec<Vec<ScopeId>>,
    approval_previews: HashMap<String, VirtualReadApprovalPreview>,
    preview_requests: Vec<VirtualFileRequest>,
    preview_scopes: Vec<ScopeId>,
    preview_lineages: Vec<Vec<ScopeId>>,
    preview_route_counts: Vec<usize>,
    approved_reads: Vec<(VirtualFileRequest, VirtualFileVersion)>,
    approved_read_wrong_version: bool,
    approved_read_error: Option<String>,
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
        let delivery_scope = admission.scope.clone();
        let (future, delivery) = work.into_parts(delivery_scope.clone());
        *self.job.lock().unwrap() = Some(tokio::spawn(async move {
            let result = future.await;
            match delivery {
                Some(delivery) => delivery(delivery_scope, result, None).await,
                None => result,
            }
        }));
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
    async fn read(&self, scope: &Scope, request: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> {
        let mut state = self.0.lock().unwrap();
        state.scopes.push(scope.id());
        state.lineages.push(scope.lineage().to_vec());
        state.requests.push(request.clone());
        Ok(state.files.get(&request.path).map(|(text, version)| VirtualFileSnapshot {
            text: text.clone(),
            version: VirtualFileVersion(version.to_string()),
            feedback: state.snapshot_feedback.get(&request.path).cloned(),
        }))
    }

    async fn commit(&self, scope: &Scope, request: &VirtualFileRequest, commit: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult> {
        let mut state = self.0.lock().unwrap();
        state.scopes.push(scope.id());
        state.lineages.push(scope.lineage().to_vec());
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
        let content_withheld = state.withheld.contains(&request.path);
        let override_text = if is_delete || content_withheld { None } else { state.actual_text_once.remove(&request.path) };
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
        Ok(VirtualFileCommitResult { version, actual_text: override_text, content_withheld, feedback })
    }

    async fn default_action(&self, request: &VirtualFileRequest) -> FileAction {
        let mut state = self.0.lock().unwrap();
        state.default_action_calls.push(request.clone());
        state.default_action.unwrap_or(FileAction::Ask)
    }

    async fn route(&self, scope: &Scope, request: &VirtualFileRequest) -> CoreResult<VirtualFileRoute> {
        let mut state = self.0.lock().unwrap();
        state.route_scopes.push(scope.id());
        state.route_lineages.push(scope.lineage().to_vec());
        state.route_requests.push(request.clone());
        if state.route_failure {
            return Err(CoreError::External {
                extension: "virtual_test".into(),
                message: "route failed".into(),
            });
        }
        Ok(state
            .route_by_path
            .get(&request.path)
            .cloned()
            .or_else(|| state.route.clone())
            .unwrap_or(VirtualFileRoute::Local))
    }

    async fn read_approval_preview(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
    ) -> Option<VirtualReadApprovalPreview> {
        let mut state = self.0.lock().unwrap();
        state.preview_requests.push(request.clone());
        state.preview_scopes.push(scope.id());
        state.preview_lineages.push(scope.lineage().to_vec());
        let route_count = state.route_requests.len();
        state.preview_route_counts.push(route_count);
        state.approval_previews.get(&request.path).cloned()
    }

    async fn read_approved(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
        expected: &VirtualFileVersion,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        let mut state = self.0.lock().unwrap();
        state.approved_reads.push((request.clone(), expected.clone()));
        state.scopes.push(scope.id());
        state.lineages.push(scope.lineage().to_vec());
        state.requests.push(request.clone());
        if let Some(message) = state.approved_read_error.clone() {
            return Err(CoreError::External {
                extension: "virtual_test".into(),
                message,
            });
        }
        let wrong_version = state.approved_read_wrong_version;
        Ok(state.files.get(&request.path).map(|(text, version)| VirtualFileSnapshot {
            text: text.clone(),
            version: if wrong_version {
                VirtualFileVersion("override-mismatched-version".into())
            } else {
                VirtualFileVersion(version.to_string())
            },
            feedback: state.snapshot_feedback.get(&request.path).cloned(),
        }))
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

fn assert_invocation_scope_runs(
    ids: &[ScopeId],
    lineages: &[Vec<ScopeId>],
    caller: ScopeId,
    expected_calls: usize,
) {
    assert_eq!(ids.len(), lineages.len());
    let mut runs: Vec<ScopeId> = Vec::new();
    for (id, lineage) in ids.iter().zip(lineages) {
        assert_ne!(*id, caller);
        assert_eq!(lineage.last(), Some(id));
        assert!(lineage.contains(&caller), "invocation scope must descend from caller");
        if runs.last() != Some(id) {
            runs.push(*id);
        }
    }
    assert_eq!(runs.len(), expected_calls, "each sibling call must use one stable scope id");
    for left in 0..runs.len() {
        for right in left + 1..runs.len() {
            assert_ne!(runs[left], runs[right], "sibling calls must not share invocation scopes");
        }
    }
}

async fn run(scope: &Scope, name: &str, args: Value) -> ToolCallResult {
    execute(scope, vec![call("call-1", name, args)]).await.remove(0)
}

#[tokio::test]
async fn virtual_provider_receives_invocation_scope_for_reads_and_commits() {
    let (_temp, root, provider) = fixture(json!([{"path":"mem://*", "action":"allow"}])).await;
    let caller = caller(&root);
    let write = run(&caller, "write", json!({"path":"mem://item", "content":"hello"})).await;
    assert!(!write.is_error, "{}", write.output);
    let write_len = provider.0.lock().unwrap().scopes.len();
    let read = run(&caller, "read", json!({"path":"mem://item"})).await;
    assert!(!read.is_error, "{}", read.output);
    let state = provider.0.lock().unwrap();
    assert!(write_len > 0 && write_len < state.scopes.len());
    assert_invocation_scope_runs(
        &state.scopes[..write_len],
        &state.lineages[..write_len],
        caller.id(),
        1,
    );
    assert_invocation_scope_runs(
        &state.scopes[write_len..],
        &state.lineages[write_len..],
        caller.id(),
        1,
    );
    assert_ne!(state.scopes[0], state.scopes[write_len]);
}

struct OwnedRun {
    result: ToolCallResult,
    presentation: ToolPresentation,
    message: DialogMessage,
}

/// Runs one invocation through the real executor with an owned presentation handle and persists
/// the sealed metadata exactly like the invocation owner, so live and replay projections can be
/// compared without guessing internal provenance.
async fn execute_owned(root: &Scope, scope: &Scope, request: ToolCallRequest) -> OwnedRun {
    let registry = common::registry(root);
    let tool = registry.get(&request.name).expect("registered tool");
    let owner = ToolPresentationOwner::new(ToolPresentation::running(
        SessionId::new("session-1"),
        AgentId::new("agent-1"),
        TurnId::new("turn-1"),
        format!("{}-exec", request.id),
        None,
        true,
        &request,
    ));
    let handle = owner.handle();
    handle.bind_provider(Arc::clone(&tool), request.clone());
    let executor = scope
        .require_service::<dyn ToolExecutor>()
        .expect("tool executor service");
    let mut results = executor
        .execute_batch_presented(
            scope,
            "owned-batch".to_string(),
            vec![request.clone()],
            vec![handle.clone()],
        )
        .await
        .expect("presented batch");
    let result = results.pop().expect("one result");
    let status = if result.is_error {
        ToolPresentationStatus::Failed
    } else {
        ToolPresentationStatus::Succeeded
    };
    let presentation = owner.finish(status, Some(&result)).expect("seal presentation");
    let mut message = DialogMessage::tool_result(&result, 2);
    owner.write_metadata(&mut message);
    OwnedRun {
        result,
        presentation,
        message,
    }
}

fn replay_owned_summary(request: &ToolCallRequest, owned: &OwnedRun) -> ToolPresentation {
    let session = SessionId::new("session-1");
    let messages = vec![
        DialogMessage::assistant("calling", vec![request.clone()], 1),
        owned.message.clone(),
    ];
    ToolPresentation::history_summaries(&session, &messages)
        .into_iter()
        .find(|presentation| presentation.call_id == request.id)
        .expect("replayed presentation summary")
}

fn replay_owned_display(
    root: &Scope,
    request: &ToolCallRequest,
    owned: &OwnedRun,
) -> Option<ToolResultDisplay> {
    let registry = common::registry(root);
    let session = SessionId::new("session-1");
    let messages = vec![
        DialogMessage::assistant("calling", vec![request.clone()], 1),
        owned.message.clone(),
    ];
    ToolPresentation::history_results(&session, &messages, registry.as_ref())
        .get(&1)
        .cloned()
}

enum ApprovalResponse {
    Allow,
    Deny(Option<String>),
}

async fn execute_with_approval<F>(
    scope: &Scope,
    owner: &ApprovalOwner,
    calls: Vec<ToolCallRequest>,
    respond: F,
) -> (Vec<ToolCallResult>, Vec<ApprovalRequest>)
where
    F: Fn(&ApprovalRequest) -> ApprovalResponse,
{
    let scope = scope.clone();
    let mut task = tokio::spawn(async move { execute(&scope, calls).await });
    let mut observed = Vec::new();
    let mut responded = HashSet::new();
    let mut revision = owner.revision();
    let mut owner_closed = false;
    let results = loop {
        for request in owner.snapshot() {
            if responded.insert(request.request_id.clone()) {
                observed.push(request.clone());
                match respond(&request) {
                    ApprovalResponse::Allow => owner
                        .respond(&request.request_id, true, None)
                        .expect("allow approval"),
                    ApprovalResponse::Deny(advice) => owner
                        .respond(&request.request_id, false, advice)
                        .expect("deny approval"),
                }
            }
        }
        if owner_closed {
            break task.await.expect("tool execution task");
        }
        tokio::select! {
            joined = &mut task => break joined.expect("tool execution task"),
            changed = owner.wait_for_change(revision) => match changed {
                Some(next) => revision = next,
                None => owner_closed = true,
            },
        }
    };
    (results, observed)
}

fn drain<T: Clone + Send + Sync + 'static>(receiver: &mut EventReceiver<T>) -> Vec<T> {
    receiver
        .drain_observer_snapshot()
        .expect("observer subscription")
        .into_iter()
        .map(|envelope| (*envelope.payload).clone())
        .collect()
}

fn virtual_policy(rules: Value) -> VirtualFilePolicy {
    let policy: VirtualFilePolicy = serde_json::from_value(json!({"rules": rules}))
        .expect("deserialize virtual file policy");
    policy.validate().expect("valid virtual file policy");
    policy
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
async fn virtual_read_selection_reports_totals_compacts_target_and_replays() {
    let (_temp, root, provider) = fixture(json!([
        {"path":"mem://project/docs/archive/notes/today.md", "action":"allow"}
    ])).await;
    let path = "mem://project/docs/archive/notes/today.md";
    let content =
        "αα\r\nββ\r\nγγ\r\nmem://project/docs/archive/notes/raw.txt\r\nδδ\r\nεε\r\n";
    provider
        .0
        .lock()
        .unwrap()
        .files
        .insert("project/docs/archive/notes/today.md".into(), (content.into(), 1));
    let scope = caller(&root);
    let request = call(
        "virtual-slice",
        "read",
        json!({
            "path": path,
            "description": "Inspect notes",
            "start_line": 2,
            "end_line": 3,
            "start_char": 1,
            "end_char": 2
        }),
    );
    let owned = execute_owned(&root, &scope, request.clone()).await;
    let value = envelope(&owned.result, "success", &[path]);
    let output = value["results"][0]["output"]
        .as_str()
        .expect("selected virtual read text");
    assert_eq!(output, "ββ");
    assert!(!owned.result.output.contains("γγ"), "{}", owned.result.output);
    assert!(!owned.result.output.contains("αα"), "{}", owned.result.output);

    let live = &owned.presentation;
    assert_eq!(live.title, "Inspect notes");
    assert_eq!(
        live.target.as_deref(),
        Some("mem://project/docs/…/today.md:2-3@1-2")
    );
    let live_suffix = live
        .result_header_suffix
        .clone()
        .expect("virtual read information suffix");
    assert_eq!(live_suffix, "2 of 6 lines");

    let replay = replay_owned_summary(&request, &owned);
    assert_eq!(replay.title, live.title);
    assert_eq!(replay.target, live.target);
    let replay_display = replay_owned_display(&root, &request, &owned).expect("replay display");
    assert_eq!(
        replay_display.header_suffix.as_deref(),
        Some(live_suffix.as_str())
    );

    // Virtual content is never abbreviated; only the display target is compacted.
    let raw_request = call(
        "virtual-raw",
        "read",
        json!({
            "path": path,
            "start_line": 4,
            "end_line": 4
        }),
    );
    let raw_owned = execute_owned(&root, &scope, raw_request.clone()).await;
    let raw_value = envelope(&raw_owned.result, "success", &[path]);
    assert_eq!(
        raw_value["results"][0]["output"],
        "mem://project/docs/archive/notes/raw.txt\r\n"
    );
    assert_eq!(
        raw_owned.presentation.target.as_deref(),
        Some("mem://project/docs/…/today.md:4")
    );
    assert_eq!(raw_owned.presentation.title, "read");
    let raw_replay = replay_owned_summary(&raw_request, &raw_owned);
    assert_eq!(raw_replay.target, raw_owned.presentation.target);

    // Legacy metadata without the target field decodes it as absent instead of reconstructing it.
    let mut legacy = owned.message.clone();
    legacy
        .extra
        .get_mut(rcode_protocol::TOOL_PRESENTATION_KEY)
        .expect("presentation metadata")
        .as_object_mut()
        .expect("metadata object")
        .remove("target");
    let messages = vec![
        DialogMessage::assistant("calling", vec![request], 1),
        legacy,
    ];
    let legacy_summary =
        ToolPresentation::history_summaries(&SessionId::new("session-1"), &messages)
            .into_iter()
            .find(|presentation| presentation.call_id == "virtual-slice")
            .expect("legacy summary");
    assert_eq!(legacy_summary.title, "Inspect notes");
    assert_eq!(legacy_summary.target, None);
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
        "max_output_chars": 512,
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
    let disk: Vec<_> = results.iter().filter(|item| item["path"] == "real.txt" || item["path"] == "alias.txt").collect();
    assert_eq!(disk.len(), 2, "{}", result.output);
    assert!(disk.iter().all(|item| item["status"] == "failure"), "{}", result.output);
    assert!(disk.iter().all(|item| item["error"].as_str().is_some_and(|error| error.contains("conflicting edit targets"))), "{}", result.output);
    assert!(results.iter().any(|item| item["path"] == "mem://note" && item["status"] == "success"), "{}", result.output);
    assert_eq!(std::fs::read_to_string(temp.path().join("real.txt")).unwrap(), "old\n");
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
        "edit_mode":"hashline", "max_output_chars":2048,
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
        "edit_mode":"hashline", "max_output_chars":512,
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
async fn symlink_workspace_reports_conflicting_aliases_without_disk_changes() {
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
    assert_eq!(disk.len(), 2, "{}", result.output);
    assert!(
        disk.iter().all(|item| item["status"] == "failure"),
        "{}",
        result.output
    );
    assert!(results.iter().any(|item| item["path"] == "mem://note" && item["status"] == "success"), "{}", result.output);
    assert_eq!(std::fs::read_to_string(workspace.join("real.txt")).unwrap(), "old\n");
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
async fn symlink_workspace_conflicting_alias_failures_hide_canonical_path() {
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
    assert_eq!(disk.len(), 2, "{}", result.output);
    assert!(disk.iter().all(|item| item["status"] == "failure"), "{}", result.output);
    assert!(disk.iter().all(|item| item["error"].as_str().is_some_and(|error| error.contains("conflicting edit targets"))), "{}", result.output);
    assert!(results.iter().any(|item| item["path"] == "mem://note" && item["status"] == "success"), "{}", result.output);
    let canonical = std::fs::canonicalize(workspace.join("real.txt")).unwrap();
    assert!(!result.output.contains(canonical.to_str().unwrap()), "{}", result.output);
    assert_eq!(std::fs::read_to_string(workspace.join("real.txt")).unwrap(), "old\n");
    assert_eq!(provider.0.lock().unwrap().files["note"].0, "after\n");
}

#[test]
fn virtual_policy_matches_prefix_literal_star_and_ordering_returns_optional() {
    let prefix = virtual_policy(json!([
        {"path": "mem://values/tool_runtime.*", "action": "allow"}
    ]));
    assert_eq!(prefix.action("mem://values/tool_runtime.", FileOperation::Read), Some(FileAction::Allow));
    assert_eq!(prefix.action("mem://values/tool_runtime.max_output_chars", FileOperation::Write), Some(FileAction::Allow));
    assert_eq!(prefix.action("MEM://values/tool_runtime.max_output_chars", FileOperation::Read), Some(FileAction::Allow));
    assert_eq!(prefix.action("mem://values/tool_runtimeX", FileOperation::Read), None);
    assert_eq!(prefix.action("mem://values/Tool_Runtime.max_output_chars", FileOperation::Read), None);
    assert_eq!(prefix.action("mem://other", FileOperation::Read), None);

    let all = virtual_policy(json!([
        {"path": "mem://*", "operation": "write", "action": "deny"}
    ]));
    assert_eq!(all.action("mem://a/b/c", FileOperation::Write), Some(FileAction::Deny));
    assert_eq!(all.action("mem://a/b/c", FileOperation::Read), None);

    let terminal = virtual_policy(json!([
        {"path": "mem://values/tool_runtime.\\*", "action": "allow"}
    ]));
    assert_eq!(terminal.action("mem://values/tool_runtime.*", FileOperation::Read), Some(FileAction::Allow));
    assert_eq!(terminal.action("mem://values/tool_runtime.max", FileOperation::Read), None);
    assert_eq!(terminal.action("mem://values/tool_runtime.", FileOperation::Read), None);

    let internal = virtual_policy(json!([
        {"path": "mem://values/*/key", "action": "allow"}
    ]));
    assert_eq!(internal.action("mem://values/*/key", FileOperation::Read), Some(FileAction::Allow));
    assert_eq!(internal.action("mem://values/a/key", FileOperation::Read), None);
    assert_eq!(internal.action("mem://values/a/b/key", FileOperation::Read), None);

    let slash = virtual_policy(json!([
        {"path": "mem://values/", "action": "allow"}
    ]));
    assert_eq!(slash.action("mem://values/", FileOperation::Read), Some(FileAction::Allow));
    assert_eq!(slash.action("mem://values", FileOperation::Read), None);
    assert_eq!(slash.action("mem://values/a", FileOperation::Read), None);

    let ordered = virtual_policy(json!([
        {"path": "mem://values/tool_runtime.\\*", "action": "deny"},
        {"path": "mem://values/tool_runtime.*", "action": "allow"}
    ]));
    assert_eq!(ordered.action("mem://values/tool_runtime.*", FileOperation::Read), Some(FileAction::Deny));
    assert_eq!(ordered.action("mem://values/tool_runtime.max", FileOperation::Read), Some(FileAction::Allow));

    let reversed = virtual_policy(json!([
        {"path": "mem://values/*", "action": "allow"},
        {"path": "mem://values/tool_runtime.*", "operation": "read", "action": "deny"}
    ]));
    assert_eq!(reversed.action("mem://values/tool_runtime.max", FileOperation::Read), Some(FileAction::Allow));

    let operations = virtual_policy(json!([
        {"path": "mem://key", "operation": "write", "action": "deny"},
        {"path": "mem://key", "operation": "read", "action": "allow"}
    ]));
    assert_eq!(operations.action("mem://key", FileOperation::Write), Some(FileAction::Deny));
    assert_eq!(operations.action("mem://key", FileOperation::Read), Some(FileAction::Allow));
    assert_eq!(operations.action("mem://key", FileOperation::Edit), None);

    let distinction = virtual_policy(json!([
        {"path": "mem://ask", "operation": "read", "action": "ask"}
    ]));
    assert_eq!(distinction.action("mem://ask", FileOperation::Read), Some(FileAction::Ask));
    assert_eq!(distinction.action("mem://ask", FileOperation::Write), None);
    assert_eq!(distinction.action("mem://other", FileOperation::Read), None);
}

#[tokio::test]
async fn explicit_rules_override_provider_default_action_for_all_actions() {
    let (_temp, root, provider) = fixture(json!([
        {"path": "mem://allowed", "action": "allow"},
        {"path": "mem://denied", "action": "deny"},
        {"path": "mem://asked", "action": "ask"},
        {"path": "mem://ops", "operation": "read", "action": "allow"}
    ])).await;
    {
        let mut state = provider.0.lock().unwrap();
        state.default_action = Some(FileAction::Deny);
        for path in ["allowed", "denied", "asked", "ops"] {
            state.files.insert(path.into(), ("old\n".into(), 1));
        }
    }
    let scope = caller(&root);

    let allowed = run(&scope, "read", json!({"path": "mem://allowed"})).await;
    envelope(&allowed, "success", &["mem://allowed"]);
    {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.default_action_calls.len(), 0, "matched allow must not call default_action");
        assert_eq!(state.requests.len(), 1);
    }

    let asked = run(&scope, "write", json!({"path": "mem://asked", "content": "nope"})).await;
    envelope(&asked, "failure", &["mem://asked"]);
    {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.default_action_calls.len(), 0, "matched ask must not call default_action");
        assert_eq!(state.requests.len(), 1);
        assert!(state.commits.is_empty());
    }

    let ops_read = run(&scope, "read", json!({"path": "mem://ops"})).await;
    envelope(&ops_read, "success", &["mem://ops"]);
    assert_eq!(provider.0.lock().unwrap().default_action_calls.len(), 0);

    provider.0.lock().unwrap().default_action = Some(FileAction::Allow);
    let denied = run(&scope, "write", json!({"path": "mem://denied", "content": "nope"})).await;
    envelope(&denied, "failure", &["mem://denied"]);
    {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.default_action_calls.len(), 0, "matched deny must not call default_action");
        assert_eq!(state.requests.len(), 2, "matched deny performs no provider read or commit");
        assert!(state.commits.is_empty());
    }

    provider.0.lock().unwrap().default_action = Some(FileAction::Deny);
    let ops_write = run(&scope, "write", json!({"path": "mem://ops", "content": "nope"})).await;
    envelope(&ops_write, "failure", &["mem://ops"]);
    {
        let state = provider.0.lock().unwrap();
        let calls = &state.default_action_calls;
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].intent, FileOperation::Write);
        assert_eq!(calls[0].path, "ops");
        assert!(state.commits.is_empty());
    }

    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    provider.0.lock().unwrap().default_action = Some(FileAction::Deny);
    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call("asked-write", "write", json!({"path": "mem://asked", "content": "yes"}))],
        |_| ApprovalResponse::Allow,
    )
    .await;
    envelope(&results[0], "success", &["mem://asked"]);
    assert_eq!(approvals.len(), 1);
    {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.default_action_calls.len(), 1, "explicit ask never calls default_action");
        assert_eq!(state.files["asked"].0, "yes");
    }
}

#[tokio::test]
async fn provider_default_action_allow_authorizes_unmatched_requests_with_trusted_context() {
    let (_temp, root, provider) = fixture(json!([])).await;
    {
        let mut state = provider.0.lock().unwrap();
        state.default_action = Some(FileAction::Allow);
        state.files.insert("read".into(), ("read-body\n".into(), 1));
        state.files.insert("write".into(), ("old\n".into(), 1));
        state.files.insert("edit".into(), ("old\n".into(), 1));
    }
    let scope = caller(&root);
    let read = run(&scope, "read", json!({"path": "mem://read"})).await;
    let value = envelope(&read, "success", &["mem://read"]);
    assert!(value["results"][0]["output"].as_str().unwrap().contains("read-body"));
    let written = run(&scope, "write", json!({"path": "mem://write", "content": "new\n"})).await;
    let value = envelope(&written, "success", &["mem://write"]);
    assert!(value["results"][0]["output"].as_str().is_some_and(|output| output.contains("mem://write")));
    let input = "*** Begin Patch\n*** Update File: mem://edit\n@@\n-old\n+new\n*** End Patch\n";
    let edited = run(&scope, "edit", json!({"input": input})).await;
    envelope(&edited, "success", &["mem://edit"]);
    let state = provider.0.lock().unwrap();
    let calls: Vec<_> = state
        .default_action_calls
        .iter()
        .map(|request| (request.intent, request.path.as_str()))
        .collect();
    assert_eq!(
        calls,
        vec![
            (FileOperation::Read, "read"),
            (FileOperation::Write, "write"),
            (FileOperation::Edit, "edit"),
        ]
    );
    for request in &state.default_action_calls {
        assert_eq!(request.agent.session_id, SessionId::new("session-1"));
        assert_eq!(request.agent.agent_id.0, "agent-1");
        assert_eq!(request.turn.session_id, request.agent.session_id);
        assert_eq!(request.turn.agent_id, request.agent.agent_id);
        assert_eq!(request.turn.turn_id.0, "turn-1");
    }
    assert_eq!(state.files["write"], ("new\n".into(), 2));
    assert_eq!(state.files["edit"], ("new\n".into(), 2));
    assert_eq!(
        state.requests.iter().filter(|request| request.intent == FileOperation::Edit).count(),
        2,
        "edit preimage read and commit retain Edit intent"
    );
}

#[tokio::test]
async fn provider_default_action_deny_rejects_unmatched_requests_without_provider_access() {
    let (_temp, root, provider) = fixture(json!([])).await;
    {
        let mut state = provider.0.lock().unwrap();
        state.default_action = Some(FileAction::Deny);
        state.files.insert("read".into(), ("body\n".into(), 1));
        state.files.insert("write".into(), ("old\n".into(), 1));
        state.files.insert("edit".into(), ("old\n".into(), 1));
    }
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);
    let read = run(&scope, "read", json!({"path": "mem://read"})).await;
    envelope(&read, "failure", &["mem://read"]);
    let write = run(&scope, "write", json!({"path": "mem://write", "content": "new\n"})).await;
    envelope(&write, "failure", &["mem://write"]);
    let input = "*** Begin Patch\n*** Update File: mem://edit\n@@\n-old\n+new\n*** End Patch\n";
    let edit = run(&scope, "edit", json!({"input": input})).await;
    envelope(&edit, "failure", &["mem://edit"]);
    let state = provider.0.lock().unwrap();
    assert_eq!(state.default_action_calls.len(), 3);
    assert_eq!(
        state.default_action_calls.iter().map(|request| request.intent).collect::<Vec<_>>(),
        vec![FileOperation::Read, FileOperation::Write, FileOperation::Edit]
    );
    assert!(state.requests.is_empty());
    assert!(state.commits.is_empty());
    assert!(owner.snapshot().is_empty());
}

#[tokio::test]
async fn provider_default_action_ask_denies_without_responder_and_obeys_approval() {
    let (_temp, root, provider) = fixture(json!([])).await;
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("read".into(), ("read-body\n".into(), 1));
        state.files.insert("write".into(), ("old\n".into(), 1));
        state.files.insert("edit".into(), ("old\n".into(), 1));
    }
    let scope = caller(&root);
    let read = run(&scope, "read", json!({"path": "mem://read"})).await;
    envelope(&read, "failure", &["mem://read"]);
    assert!(read.output.to_ascii_lowercase().contains("approval"), "{}", read.output);
    let write = run(&scope, "write", json!({"path": "mem://write", "content": "new\n"})).await;
    envelope(&write, "failure", &["mem://write"]);
    let input = "*** Begin Patch\n*** Update File: mem://edit\n@@\n-old\n+new\n*** End Patch\n";
    let edit = run(&scope, "edit", json!({"input": input})).await;
    envelope(&edit, "failure", &["mem://edit"]);
    {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.default_action_calls.len(), 3);
        assert!(state.requests.is_empty());
        assert!(state.commits.is_empty());
    }

    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    provider.0.lock().unwrap().default_action_calls.clear();
    let provider_for_check = provider.clone();
    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call("default-ask-read", "read", json!({"path": "mem://read"}))],
        move |request| {
            let state = provider_for_check.0.lock().unwrap();
            assert!(state.requests.is_empty(), "provider content must not be read before approval");
            assert_eq!(state.default_action_calls.len(), 1);
            drop(state);
            match &request.operation {
                ApprovalOperation::VirtualFile { action, path, destination } => {
                    assert_eq!(*action, FileOperation::Read);
                    assert_eq!(path, "mem://read");
                    assert!(destination.is_none());
                }
                other => panic!("unexpected approval: {other:?}"),
            }
            ApprovalResponse::Allow
        },
    )
    .await;
    envelope(&results[0], "success", &["mem://read"]);
    assert_eq!(approvals.len(), 1);
    {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.default_action_calls.len(), 1);
        assert_eq!(state.default_action_calls[0].intent, FileOperation::Read);
        assert_eq!(state.requests.len(), 1);
        assert_eq!(state.requests[0].intent, FileOperation::Read);
    }

    {
        let mut state = provider.0.lock().unwrap();
        state.requests.clear();
        state.default_action_calls.clear();
    }
    let provider_for_denial = provider.clone();
    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call("default-ask-write", "write", json!({"path": "mem://write", "content": "new\n"}))],
        move |request| {
            let state = provider_for_denial.0.lock().unwrap();
            assert!(state.requests.is_empty(), "provider content must not be read before approval");
            assert_eq!(state.default_action_calls.len(), 1);
            drop(state);
            match &request.operation {
                ApprovalOperation::VirtualFile { action, path, .. } => {
                    assert_eq!(*action, FileOperation::Write);
                    assert_eq!(path, "mem://write");
                }
                other => panic!("unexpected approval: {other:?}"),
            }
            ApprovalResponse::Deny(Some("do not write".into()))
        },
    )
    .await;
    envelope(&results[0], "failure", &["mem://write"]);
    assert_eq!(approvals.len(), 1);
    let value: Value = serde_json::from_str(&results[0].output).unwrap();
    assert!(
        value["results"][0]["error"].as_str().is_some_and(|error| error.contains("do not write")),
        "{}",
        results[0].output
    );
    {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.default_action_calls.len(), 1);
        assert_eq!(state.default_action_calls[0].intent, FileOperation::Write);
        assert!(state.requests.is_empty(), "denied write must not read provider content");
        assert!(state.commits.is_empty());
    }
}

#[tokio::test]
async fn virtual_prefix_rules_apply_through_tools_and_fallback_to_default_action() {
    let (_temp, root, provider) = fixture(json!([
        {"path": "mem://notes/*", "action": "allow"},
        {"path": "mem://star.\\*", "action": "allow"},
        {"path": "mem://literal/*/key", "action": "allow"},
        {"path": "mem://ordered/*", "action": "allow"},
        {"path": "mem://ordered/deny", "action": "deny"},
        {"path": "mem://blocked/*", "operation": "write", "action": "deny"}
    ]))
    .await;
    {
        let mut state = provider.0.lock().unwrap();
        state.default_action = Some(FileAction::Deny);
        state.files.insert("notes/deep/note".into(), ("hello\n".into(), 1));
        state.files.insert("star.*".into(), ("star\n".into(), 1));
        state.files.insert("literal/*/key".into(), ("key\n".into(), 1));
        state.files.insert("ordered/deny".into(), ("ordered\n".into(), 1));
        state.files.insert("blocked/read".into(), ("blocked\n".into(), 1));
    }
    let scope = caller(&root);
    for (path, body) in [
        ("mem://notes/deep/note", "hello"),
        ("MEM://notes/deep/note", "hello"),
        ("mem://star.*", "star"),
        ("mem://literal/*/key", "key"),
        ("mem://ordered/deny", "ordered"),
    ] {
        let result = run(&scope, "read", json!({"path": path})).await;
        let value = envelope(&result, "success", &[path]);
        assert!(
            value["results"][0]["output"].as_str().unwrap().contains(body),
            "{}",
            result.output
        );
    }
    assert_eq!(provider.0.lock().unwrap().default_action_calls.len(), 0);

    let miss = run(&scope, "read", json!({"path": "mem://literal/x/key"})).await;
    envelope(&miss, "failure", &["mem://literal/x/key"]);
    {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.default_action_calls.len(), 1);
        assert_eq!(state.default_action_calls[0].intent, FileOperation::Read);
        assert_eq!(state.default_action_calls[0].path, "literal/x/key");
        assert_eq!(state.requests.len(), 5, "denied default action performs no provider read");
    }

    let slash = run(&scope, "read", json!({"path": "mem://notes"})).await;
    envelope(&slash, "failure", &["mem://notes"]);
    assert_eq!(provider.0.lock().unwrap().default_action_calls.len(), 2);

    let star = run(&scope, "read", json!({"path": "mem://star.max"})).await;
    envelope(&star, "failure", &["mem://star.max"]);
    assert_eq!(provider.0.lock().unwrap().default_action_calls.len(), 3);

    let denied = run(&scope, "write", json!({"path": "mem://blocked/read", "content": "x"})).await;
    envelope(&denied, "failure", &["mem://blocked/read"]);
    assert_eq!(provider.0.lock().unwrap().default_action_calls.len(), 3);
}

#[tokio::test]
async fn move_prechecks_explicit_deny_before_default_action() {
    let (_temp, root, provider) = fixture(json!([
        {"path": "mem://destination", "action": "deny"}
    ]))
    .await;
    {
        let mut state = provider.0.lock().unwrap();
        state.default_action = Some(FileAction::Allow);
        state.files.insert("source".into(), ("old\n".into(), 1));
    }
    let scope = caller(&root);
    let input = "*** Begin Patch\n*** Update File: mem://source\n*** Move to: mem://destination\n@@\n-old\n+new\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input": input})).await;
    let value: Value = serde_json::from_str(&result.output).unwrap();
    assert!(result.is_error, "{}", result.output);
    assert_eq!(value["status"], "failure");
    let state = provider.0.lock().unwrap();
    assert!(
        state.default_action_calls.is_empty(),
        "explicit deny must be prechecked before default_action: {:?}",
        state.default_action_calls
    );
    assert!(state.requests.is_empty());
    assert!(state.commits.is_empty());
    assert_eq!(state.files["source"], ("old\n".into(), 1));
    assert!(!state.files.contains_key("destination"));
}

#[tokio::test]
async fn move_unmatched_default_action_allow_authorizes_both_endpoints_without_approval() {
    let (_temp, root, provider) = fixture(json!([])).await;
    {
        let mut state = provider.0.lock().unwrap();
        state.default_action = Some(FileAction::Allow);
        state.files.insert("source".into(), ("old\n".into(), 1));
    }
    let scope = caller(&root);
    let input = "*** Begin Patch\n*** Update File: mem://source\n*** Move to: mem://destination\n@@\n-old\n+new\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input": input})).await;
    envelope(&result, "success", &["mem://source", "mem://destination"]);
    let state = provider.0.lock().unwrap();
    assert_eq!(state.default_action_calls.len(), 2);
    assert!(state.default_action_calls.iter().all(|request| request.intent == FileOperation::Edit));
    assert!(state.default_action_calls.iter().any(|request| request.path == "source"));
    assert!(state.default_action_calls.iter().any(|request| request.path == "destination"));
    assert!(!state.files.contains_key("source"));
    assert_eq!(state.files["destination"], ("new\n".into(), 2));
    assert_eq!(state.commits.len(), 1);
    assert!(matches!(
        &state.commits[0].change,
        VirtualFileChange::Move { destination, .. } if destination == "destination"
    ));
}

#[tokio::test]
async fn move_unmatched_default_action_deny_rejects_without_provider_access() {
    let (_temp, root, provider) = fixture(json!([
        {"path": "mem://source", "action": "allow"}
    ]))
    .await;
    {
        let mut state = provider.0.lock().unwrap();
        state.default_action = Some(FileAction::Deny);
        state.files.insert("source".into(), ("old\n".into(), 1));
    }
    let scope = caller(&root);
    let input = "*** Begin Patch\n*** Update File: mem://source\n*** Move to: mem://destination\n@@\n-old\n+new\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input": input})).await;
    let value: Value = serde_json::from_str(&result.output).unwrap();
    assert!(result.is_error, "{}", result.output);
    assert_eq!(value["status"], "failure");
    let state = provider.0.lock().unwrap();
    assert_eq!(state.default_action_calls.len(), 1);
    assert_eq!(state.default_action_calls[0].intent, FileOperation::Edit);
    assert_eq!(state.default_action_calls[0].path, "destination");
    assert!(state.requests.is_empty());
    assert!(state.commits.is_empty());
    assert_eq!(state.files["source"], ("old\n".into(), 1));
    assert!(!state.files.contains_key("destination"));
}

#[tokio::test]
async fn move_combines_unmatched_ask_endpoints_into_one_approval() {
    let (_temp, root, provider) = fixture(json!([])).await;
    provider.0.lock().unwrap().files.insert("source".into(), ("old\n".into(), 1));
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);
    let provider_for_check = provider.clone();
    let input = "*** Begin Patch\n*** Update File: mem://source\n*** Move to: mem://destination\n@@\n-old\n+new\n*** End Patch\n";
    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call("move-ask", "edit", json!({"input": input}))],
        move |request| {
            let state = provider_for_check.0.lock().unwrap();
            assert!(state.requests.is_empty(), "no provider reads before move approval");
            assert_eq!(state.default_action_calls.len(), 2, "both endpoints resolve before approval");
            drop(state);
            match &request.operation {
                ApprovalOperation::VirtualFile { action, path, destination } => {
                    assert_eq!(*action, FileOperation::Edit);
                    assert_eq!(path, "mem://source");
                    assert_eq!(destination.as_deref(), Some("mem://destination"));
                }
                other => panic!("unexpected approval: {other:?}"),
            }
            ApprovalResponse::Allow
        },
    )
    .await;
    envelope(&results[0], "success", &["mem://source", "mem://destination"]);
    assert_eq!(approvals.len(), 1, "both ask endpoints combine into one approval request");
    let state = provider.0.lock().unwrap();
    assert_eq!(state.default_action_calls.len(), 2);
    assert!(state
        .default_action_calls
        .iter()
        .all(|request| request.intent == FileOperation::Edit));
    assert!(state.default_action_calls.iter().any(|request| request.path == "source"));
    assert!(state.default_action_calls.iter().any(|request| request.path == "destination"));
    assert!(!state.files.contains_key("source"));
    assert_eq!(state.files["destination"], ("new\n".into(), 2));
    assert_eq!(state.commits.len(), 1);
}

#[tokio::test]
async fn move_combines_explicit_and_default_ask_without_calling_default_for_matched_endpoint() {
    let (_temp, root, provider) = fixture(json!([
        {"path": "mem://source", "operation": "edit", "action": "ask"}
    ]))
    .await;
    provider.0.lock().unwrap().files.insert("source".into(), ("old\n".into(), 1));
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);
    let provider_for_check = provider.clone();
    let input = "*** Begin Patch\n*** Update File: mem://source\n*** Move to: mem://destination\n@@\n-old\n+new\n*** End Patch\n";
    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call("mixed-ask-move", "edit", json!({"input": input}))],
        move |request| {
            let state = provider_for_check.0.lock().unwrap();
            assert!(state.requests.is_empty(), "no provider reads before move approval");
            assert_eq!(state.default_action_calls.len(), 1);
            assert_eq!(state.default_action_calls[0].path, "destination");
            drop(state);
            match &request.operation {
                ApprovalOperation::VirtualFile { action, path, destination } => {
                    assert_eq!(*action, FileOperation::Edit);
                    assert_eq!(path, "mem://source");
                    assert_eq!(destination.as_deref(), Some("mem://destination"));
                }
                other => panic!("unexpected approval: {other:?}"),
            }
            ApprovalResponse::Allow
        },
    )
    .await;
    envelope(&results[0], "success", &["mem://source", "mem://destination"]);
    assert_eq!(approvals.len(), 1);
    let state = provider.0.lock().unwrap();
    assert_eq!(state.default_action_calls.len(), 1);
    assert_eq!(state.default_action_calls[0].path, "destination");
    assert!(!state.files.contains_key("source"));
    assert_eq!(state.files["destination"], ("new\n".into(), 2));
    assert_eq!(state.commits.len(), 1);
}

#[tokio::test]
async fn move_unmatched_ask_without_responder_denies_without_effects() {
    let (_temp, root, provider) = fixture(json!([])).await;
    provider.0.lock().unwrap().files.insert("source".into(), ("old\n".into(), 1));
    let scope = caller(&root);
    let input = "*** Begin Patch\n*** Update File: mem://source\n*** Move to: mem://destination\n@@\n-old\n+new\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input": input})).await;
    let value: Value = serde_json::from_str(&result.output).unwrap();
    assert!(result.is_error, "{}", result.output);
    assert_eq!(value["status"], "failure");
    let state = provider.0.lock().unwrap();
    assert_eq!(state.default_action_calls.len(), 2);
    assert!(state.requests.is_empty());
    assert!(state.commits.is_empty());
    assert_eq!(state.files["source"], ("old\n".into(), 1));
    assert!(!state.files.contains_key("destination"));
}

#[tokio::test]
async fn content_withheld_write_suppresses_raw_presentation_output_and_byte_counts() {
    let (_temp, root, provider) = fixture(json!([
        {"path": "mem://vault/write-target", "action": "allow"}
    ]))
    .await;
    let submitted = "sensitive submitted body\n";
    let feedback = VirtualFileFeedback {
        message: Some("accepted".into()),
        data: Some(json!({"status": "accepted"})),
        warnings: Vec::new(),
        suggestions: Vec::new(),
    };
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("vault/write-target".into(), ("old\n".into(), 1));
        state.withheld.insert("vault/write-target".into());
        state.commit_feedback.insert("vault/write-target".into(), feedback.clone());
    }
    let scope = caller(&root);
    let mut events = scope
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");
    let result = run(
        &scope,
        "write",
        json!({"path": "mem://vault/write-target", "content": submitted}),
    )
    .await;
    let value = envelope(&result, "success", &["mem://vault/write-target"]);
    let target = &value["results"][0];
    assert!(target["output"].is_null(), "withheld write output must be null: {}", result.output);
    assert_eq!(target["feedback"], serde_json::to_value(&feedback).unwrap());
    assert!(!result.output.contains("sensitive"), "{}", result.output);
    assert!(!result.output.contains("submitted body"), "{}", result.output);
    assert!(
        !result.output.to_ascii_lowercase().contains("byte"),
        "withheld write must not claim byte counts: {}",
        result.output
    );
    assert!(target.get("actual_text").is_none(), "{}", result.output);
    let completed = drain(&mut events);
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].status, ToolPresentationStatus::Succeeded);
    assert!(
        completed[0]
            .result_segments
            .iter()
            .all(|segment| segment.text.is_empty()),
        "withheld write must suppress content presentation: {:?}",
        completed[0].result_segments
    );
    {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.files["vault/write-target"], (submitted.to_string(), 2));
        assert_eq!(state.commits.len(), 1);
        assert_eq!(state.requests.len(), 2, "one write preimage and one conditional commit");
        assert!(state.requests.iter().all(|request| request.intent == FileOperation::Write));
    }

    provider.0.lock().unwrap().withheld.remove("vault/write-target");
    let normal = run(
        &scope,
        "write",
        json!({"path": "mem://vault/write-target", "content": "normal body\n"}),
    )
    .await;
    envelope(&normal, "success", &["mem://vault/write-target"]);
    assert!(!normal.output.contains("normal body"), "{}", normal.output);
    let completed = drain(&mut events);
    assert_eq!(completed.len(), 1);
    for segment in &completed[0].result_segments {
        let markdown = segment.text.as_str();
        assert!(!markdown.contains("normal body"), "virtual write rendered requested content: {markdown}");
        assert!(!markdown.contains("+normal"), "virtual write rendered raw additions diff: {markdown}");
    }
}

#[tokio::test]
async fn content_withheld_edit_suppresses_diff_output_and_presentation() {
    let (_temp, root, provider) = fixture(json!([])).await;
    let feedback = VirtualFileFeedback {
        message: Some("accepted".into()),
        data: Some(json!({"status": "accepted"})),
        warnings: Vec::new(),
        suggestions: Vec::new(),
    };
    {
        let mut state = provider.0.lock().unwrap();
        state.default_action = Some(FileAction::Allow);
        state.files.insert("vault/edit-target".into(), ("classified-old\n".into(), 1));
        state.withheld.insert("vault/edit-target".into());
        state.commit_feedback.insert("vault/edit-target".into(), feedback.clone());
    }
    let scope = caller(&root);
    let mut completed = scope
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");
    let input = "*** Begin Patch\n*** Update File: mem://vault/edit-target\n@@\n-classified-old\n+classified-new\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input": input})).await;
    let value = envelope(&result, "success", &["mem://vault/edit-target"]);
    let target = &value["results"][0];
    assert!(target["output"].is_null(), "withheld edit output must be null: {}", result.output);
    assert_eq!(target["feedback"], serde_json::to_value(&feedback).unwrap());
    assert!(!result.output.contains("classified-old"), "{}", result.output);
    assert!(!result.output.contains("classified-new"), "{}", result.output);
    assert!(!result.output.contains("-classified"), "{}", result.output);
    assert!(!result.output.contains("+classified"), "{}", result.output);
    assert!(
        !result.output.to_ascii_lowercase().contains("byte"),
        "withheld edit must not claim byte counts: {}",
        result.output
    );
    let completed = drain(&mut completed);
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].status, ToolPresentationStatus::Succeeded);
    for segment in &completed[0].result_segments {
        let markdown = segment.text.as_str();
        assert!(!markdown.contains("classified-old"), "withheld edit rendered diff: {markdown}");
        assert!(!markdown.contains("classified-new"), "withheld edit rendered diff: {markdown}");
        assert!(!markdown.contains("-classified"), "withheld edit rendered diff: {markdown}");
        assert!(!markdown.contains("+classified"), "withheld edit rendered diff: {markdown}");
        assert!(
            !markdown.to_ascii_lowercase().contains("byte"),
            "withheld edit presentation claimed byte counts: {markdown}"
        );
    }
    let state = provider.0.lock().unwrap();
    assert_eq!(state.files["vault/edit-target"], ("classified-new\n".into(), 2));
    assert_eq!(state.commits.len(), 1);
    assert!(state.requests.iter().all(|request| request.intent == FileOperation::Edit));
    assert_eq!(
        state.default_action_calls.len(),
        1,
        "default_action Allow does not override content_withheld"
    );
}

#[tokio::test]
async fn virtual_read_empty_config_uri_guides_agent_and_presents_short_non_json_heading() {
    let (_temp, root, _provider) = fixture(json!([])).await;
    let registry = root
        .get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let config = Arc::new(TextProvider::default());
    registry.register("config", config.clone()).unwrap();
    let scope = caller(&root);
    let request = call("config-empty", "read", json!({ "path": "config://" }));
    let owned = execute_owned(&root, &scope, request.clone()).await;

    let value = envelope(&owned.result, "failure", &["config://"]);
    let error = value["results"][0]["error"]
        .as_str()
        .expect("agent guidance error");
    let lines: Vec<&str> = error.lines().collect();
    assert_eq!(
        lines.len(),
        2,
        "malformed virtual target guidance must be two lines: {error:?}"
    );
    let heading = lines[0].trim();
    let guidance = lines[1].trim();
    assert!(!heading.is_empty());
    assert!(!heading.starts_with('{'), "heading must be plain text: {heading:?}");
    assert!(
        !heading.contains("\"status\""),
        "heading must not expose JSON: {heading:?}"
    );
    assert!(
        heading.contains("config://"),
        "heading must name the invalid target: {heading:?}"
    );
    let lower = heading.to_ascii_lowercase();
    assert!(
        lower.contains("suffix") || lower.contains("missing") || lower.contains("invalid"),
        "heading must state the defect: {heading:?}"
    );
    assert!(
        guidance.contains("prefix://nonempty-suffix"),
        "guidance must explain the generic recovery syntax: {guidance:?}"
    );
    assert!(
        guidance.contains("config://groups/"),
        "registered config provider should expose the config recovery example: {guidance:?}"
    );
    assert!(config.0.lock().unwrap().requests.is_empty());
    assert!(config.0.lock().unwrap().commits.is_empty());

    let live = &owned.presentation;
    assert_eq!(live.status, ToolPresentationStatus::Failed);
    assert_eq!(
        live.summary, heading,
        "summary must be the short non-JSON failure heading"
    );
    assert!(!live.summary.contains('\n'));
    assert!(!live.summary.starts_with('{'));
    assert!(!live.summary.contains("\"results\""));
    assert!(
        live.result_segments.iter().all(|segment| segment.text.is_empty()),
        "malformed virtual read must not render the JSON envelope: {:?}",
        live.result_segments
    );
    assert!(live.result_header_suffix.is_none());

    let replay = replay_owned_summary(&request, &owned);
    assert_eq!(replay.status, ToolPresentationStatus::Failed);
    assert_eq!(replay.summary, live.summary);
    let replay_display =
        replay_owned_display(&root, &request, &owned).expect("reason-only replay display");
    let replay_reason = replay_display
        .failure_reason
        .as_deref()
        .expect("direct replay failure reason");
    assert_eq!(
        replay_reason, heading,
        "replay must expose the short non-JSON failure reason"
    );
    assert!(!replay_reason.contains('\n'));
    assert!(!replay_reason.starts_with('{'));
    assert!(!replay_reason.contains("\"results\""));
    assert!(
        replay_display.segments.iter().all(|s| s.text.is_empty()),
        "reason-only replay must not render the JSON envelope: {:?}",
        replay_display.segments
    );
    assert!(replay_display.segments.iter().all(|s| s.max_lines.is_none()));
    assert!(replay_display.header_suffix.is_none());
}

#[tokio::test]
async fn virtual_partial_edit_presents_reason_count_and_retained_diff_without_envelope() {
    let (_temp, root, provider) = fixture(json!([
        {"path": "mem://note", "action": "allow"},
        {"path": "mem://other", "action": "allow"}
    ]))
    .await;
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("note".into(), ("old\n".into(), 1));
        state.files.insert("other".into(), ("keep\n".into(), 1));
    }
    let scope = caller(&root);
    let input = "*** Begin Patch\n*** Update File: mem://note\n@@\n-old\n+new\n*** Update File: mem://other\n@@\n-missing\n+changed\n*** End Patch\n";
    let request = call("partial-edit", "edit", json!({ "input": input }));
    let owned = execute_owned(&root, &scope, request.clone()).await;

    let value = envelope(&owned.result, "partial", &["mem://note", "mem://other"]);
    assert_eq!(value["results"][0]["status"], "success");
    assert_eq!(value["results"][1]["status"], "failure");
    let failure_heading = value["results"][1]["error"]
        .as_str()
        .expect("failing target error")
        .lines()
        .next()
        .expect("failing target heading")
        .trim();
    let collapsed_heading = failure_heading
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    assert!(!collapsed_heading.is_empty());
    {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.files["note"], ("new\n".into(), 2));
        assert_eq!(state.files["other"], ("keep\n".into(), 1));
    }

    let live = &owned.presentation;
    assert_eq!(live.status, ToolPresentationStatus::Failed);
    assert!(!live.summary.contains('\n'));
    assert!(!live.summary.starts_with('{'));
    assert!(!live.summary.contains("\"results\""));
    assert!(!live.summary.contains("\"status\""));
    assert_ne!(live.summary, "failed");
    assert!(
        live.summary.contains("1 of 2 targets failed"),
        "partial count missing from summary: {}",
        live.summary
    );
    assert!(
        live.summary.contains(&collapsed_heading),
        "partial summary must keep the failing reason: {}",
        live.summary
    );

    let markdown = live
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("confirmed diff must be retained");
    assert_eq!(live.result_segments[0].max_lines, NonZeroU16::new(8));
    assert!(markdown.contains("```diff"), "{markdown}");
    assert!(markdown.contains("-old"), "{markdown}");
    assert!(markdown.contains("+new"), "{markdown}");
    assert!(!markdown.contains("-missing"), "unapplied change advertised: {markdown}");
    assert!(!markdown.contains("+changed"), "unapplied change advertised: {markdown}");
    assert!(!markdown.contains("\"results\""), "envelope body leaked: {markdown}");
    assert!(!markdown.contains("\"status\""), "envelope body leaked: {markdown}");
    assert!(!markdown.contains("\"error\""), "envelope body leaked: {markdown}");
    assert!(!markdown.contains("{\""), "envelope body leaked: {markdown}");

    let replay_presentation = replay_owned_summary(&request, &owned);
    assert_eq!(replay_presentation.status, ToolPresentationStatus::Failed);
    assert_eq!(replay_presentation.summary, live.summary);
    let replay_display = replay_owned_display(&root, &request, &owned).expect("replayed edit display");
    assert_eq!(
        replay_display.segments.first().map(|segment| segment.text.as_str()),
        Some(markdown)
    );
    assert_eq!(replay_display.segments[0].max_lines, NonZeroU16::new(8));
}

#[tokio::test]
async fn approval_preview_virtual_config_write() {
    let (_temp, root, _mem) = fixture(json!([])).await;
    let registry = root
        .get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let config = Arc::new(TextProvider::default());
    registry.register("config", config.clone()).unwrap();
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);
    let path = "config://global/values/tool_runtime.default_timeout_ms";
    let content = "[tool_runtime]\ndefault_timeout_ms = \"30s\"\n# unicode ✓\n";
    let config_for_check = config.clone();
    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call(
            "preview-config-write",
            "write",
            json!({ "path": path, "content": content }),
        )],
        move |request| {
            let state = config_for_check.0.lock().unwrap();
            assert!(state.requests.is_empty(), "provider content I/O before approval");
            assert!(state.commits.is_empty(), "provider commit before approval");
            assert_eq!(state.default_action_calls.len(), 1);
            drop(state);
            match &request.operation {
                ApprovalOperation::VirtualFile {
                    action,
                    path: operation_path,
                    destination,
                } => {
                    assert_eq!(*action, FileOperation::Write);
                    assert_eq!(operation_path, path);
                    assert!(destination.is_none());
                }
                other => panic!("unexpected approval operation: {other:?}"),
            }
            assert_eq!(
                request.preview,
                Some(FileApprovalPreview::Write {
                    content: content.to_string(),
                })
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    let value = envelope(&results[0], "success", &[path]);
    assert_eq!(approvals.len(), 1);
    assert_eq!(
        value["results"][0]["output"],
        format!("wrote {} bytes to {path}", content.len())
    );
    let state = config.0.lock().unwrap();
    assert_eq!(state.files["global/values/tool_runtime.default_timeout_ms"].0, content);
    assert_eq!(state.commits.len(), 1);
    assert!(state.requests.iter().any(|request| request.intent == FileOperation::Write));
}

#[tokio::test]
async fn approval_preview_virtual_move_and_delete_paths_defer_provider_io() {
    let (_temp, root, provider) = fixture(json!([
        {"path": "mem://move-source", "operation": "edit", "action": "ask"},
        {"path": "mem://move-destination", "operation": "edit", "action": "ask"},
        {"path": "mem://delete-target", "operation": "edit", "action": "ask"}
    ]))
    .await;
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("move-source".into(), ("old\n".into(), 1));
        state.files.insert("delete-target".into(), ("gone\n".into(), 1));
    }
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);
    let move_input = "*** Begin Patch\n*** Update File: mem://move-source\n*** Move to: mem://move-destination\n@@\n-old\n+new\n*** End Patch\n";
    let provider_for_check = provider.clone();
    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call(
            "preview-virtual-move",
            "edit",
            json!({ "input": move_input }),
        )],
        move |request| {
            let state = provider_for_check.0.lock().unwrap();
            assert!(state.requests.is_empty(), "provider I/O before move approval");
            assert!(state.commits.is_empty(), "provider commit before move approval");
            drop(state);
            match &request.operation {
                ApprovalOperation::VirtualFile {
                    action,
                    path,
                    destination,
                } => {
                    assert_eq!(*action, FileOperation::Edit);
                    assert_eq!(path, "mem://move-source");
                    assert_eq!(destination.as_deref(), Some("mem://move-destination"));
                }
                other => panic!("unexpected move approval operation: {other:?}"),
            }
            assert_eq!(
                request.preview,
                Some(FileApprovalPreview::Edit {
                    mode: "apply_patch".to_string(),
                    changes: move_input.to_string(),
                })
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    envelope(
        &results[0],
        "success",
        &["mem://move-source", "mem://move-destination"],
    );
    assert_eq!(approvals.len(), 1, "move endpoints share one approval");
    {
        let mut state = provider.0.lock().unwrap();
        assert!(!state.files.contains_key("move-source"));
        assert_eq!(state.files["move-destination"].0, "new\n");
        assert_eq!(state.commits.len(), 1);
        state.requests.clear();
    }

    let delete_input = "*** Begin Patch\n*** Delete File: mem://delete-target\n*** End Patch\n";
    let provider_for_check = provider.clone();
    provider.0.lock().unwrap().commits.clear();
    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call(
            "preview-virtual-delete",
            "edit",
            json!({ "input": delete_input }),
        )],
        move |request| {
            let state = provider_for_check.0.lock().unwrap();
            assert!(state.requests.is_empty(), "provider I/O before delete approval");
            assert!(state.commits.is_empty(), "provider commit before delete approval");
            drop(state);
            match &request.operation {
                ApprovalOperation::VirtualFile {
                    action,
                    path,
                    destination,
                } => {
                    assert_eq!(*action, FileOperation::Edit);
                    assert_eq!(path, "mem://delete-target");
                    assert!(destination.is_none());
                }
                other => panic!("unexpected delete approval operation: {other:?}"),
            }
            assert_eq!(
                request.preview,
                Some(FileApprovalPreview::Edit {
                    mode: "apply_patch".to_string(),
                    changes: delete_input.to_string(),
                })
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    envelope(&results[0], "success", &["mem://delete-target"]);
    assert_eq!(approvals.len(), 1);
    let state = provider.0.lock().unwrap();
    assert!(!state.files.contains_key("delete-target"));
    assert_eq!(state.commits.len(), 1);
}

#[tokio::test]
async fn mixed_duplicate_direct_disk_target_authorizes_internal_preimage_read() {
    let temp = TempDir::new().unwrap();
    let workspace = temp.path();
    std::fs::write(workspace.join("disk.txt"), "alpha\nbeta\n").unwrap();
    let (root, _extension) = initialized(section_with(
        workspace,
        json!({
            "edit_mode": "apply_patch",
            "virtual_files": [
                {"path": "mem://note", "action": "allow"}
            ],
            "file_policy": [
                {"path": "disk.txt", "operation": "edit", "action": "allow"},
                {"path": "disk.txt", "operation": "read", "action": "ask"}
            ]
        }),
    ))
    .await;
    let registry = root
        .get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TextProvider::default());
    provider
        .0
        .lock()
        .unwrap()
        .files
        .insert("note".into(), ("old\n".into(), 1));
    registry.register("mem", provider.clone()).unwrap();
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);
    let input = "*** Begin Patch\n*** Update File: disk.txt\n@@\n-alpha\n+ALPHA\n*** Update File: mem://note\n@@\n-old\n+new\n*** Update File: disk.txt\n@@\n-alpha\n+ALPHA\n*** End Patch\n";
    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call(
            "duplicate-disk-mixed",
            "edit",
            json!({ "input": input }),
        )],
        |request| {
            match &request.operation {
                ApprovalOperation::File { action, .. } => {
                    assert_eq!(
                        *action,
                        FileOperation::Read,
                        "duplicate disk preimage read must use Read authorization"
                    );
                }
                other => panic!("unexpected approval: {other:?}"),
            }
            assert_eq!(
                request.preview,
                Some(FileApprovalPreview::EditPreimage),
                "internal preimage read preview must be EditPreimage"
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    envelope(&results[0], "success", &["disk.txt", "mem://note"]);
    assert!(
        !approvals.is_empty(),
        "duplicate direct disk preimage read must be independently authorized"
    );
    assert!(approvals.iter().all(|request| {
        matches!(
            &request.operation,
            ApprovalOperation::File { action, .. } if *action == FileOperation::Read
        ) && request.preview == Some(FileApprovalPreview::EditPreimage)
    }));
    assert_eq!(
        std::fs::read_to_string(workspace.join("disk.txt")).unwrap(),
        "ALPHA\nbeta\n"
    );
    let state = provider.0.lock().unwrap();
    assert_eq!(state.files["note"], ("new\n".into(), 2));
    assert_eq!(state.commits.len(), 1);
}
