//! `TOOL-API-04` / `TOOL-ACC-03`: configurable edit modes, authorization, pre-images, diffs,
//! per-agent hashline state, and deferred read credit.
//!
//! CTR-INV-07: every test owns a unique `TempDir` and caller scope; no global state is touched.

mod common;

use common::{
    call, caller, caller_with_policy, config_document, execute, init, initialized, policy,
    section_with, workspace_policy,
};
use rcode_core::{BoxFuture, CoreResult, EventReceiver, HookOutcome, Scope, ScopeFilter};
use rcode_protocol::{
    hooks, keys, topics, AgentContextState, AgentId, ApprovalBroker, ApprovalOperation,
    ApprovalOwner, ApprovalRequest, ContextMode, DialogMessage, FileAction, FileApprovalPreview,
    FileOperation, FilePolicy, FileRule, SessionId, Tool, ToolCallRequest, ToolCallResult, ToolPresentation,
    ToolExecuteHookPayload, ToolPresentationHandle, ToolPresentationOwner, ToolPresentationStatus,
    ToolRegistry, ToolResultDisplay, ToolResultHookPayload, TurnId, TurnState,
    TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES,
};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tempfile::TempDir;

fn workspace_dir(temp: &TempDir) -> PathBuf {
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    workspace.canonicalize().expect("canonical workspace dir")
}

fn write(path: &Path, contents: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create fixture parent");
    }
    std::fs::write(path, contents).expect("write fixture file");
}

fn drain<T: Clone + Send + Sync + 'static>(receiver: &mut EventReceiver<T>) -> Vec<T> {
    receiver
        .drain_observer_snapshot()
        .expect("observer subscription")
        .into_iter()
        .map(|envelope| (*envelope.payload).clone())
        .collect()
}

struct OwnedEdit {
    result: ToolCallResult,
    presentation: ToolPresentation,
    message: DialogMessage,
    extra: Option<Map<String, Value>>,
}

/// Runs the bound edit tool through an owned presentation handle and persists its accepted display
/// metadata exactly like the invocation owner, so tests can inspect both the extra and replay.
async fn execute_owned(root: &Scope, scope: &Scope, request: ToolCallRequest) -> OwnedEdit {
    let registry = common::registry(root);
    let tool: Arc<dyn Tool> = registry.get(&request.name).expect("edit tool");
    let owner = ToolPresentationOwner::new(ToolPresentation::running(
        SessionId::new("session-1"),
        AgentId::new("agent-1"),
        TurnId::new("turn-1"),
        format!("{}-exec", request.id),
        None,
        true,
        &request,
    ));
    let handle: ToolPresentationHandle = owner.handle();
    handle.bind_provider(Arc::clone(&tool), request.clone());
    let mut arguments = request.arguments.clone();
    arguments.insert(
        "__rcode_call_id".to_string(),
        Value::String(request.id.clone()),
    );
    let policy = workspace_policy(scope);
    let executed = tool
        .execute_presented(scope, &policy, arguments, handle.clone())
        .await;
    let (output, is_error) = match executed {
        Ok(output) => (output, false),
        Err(error) => (error.to_string(), true),
    };
    let result = ToolCallResult {
        call_id: request.id.clone(),
        name: request.name.clone(),
        output,
        is_error,
        truncated: false,
        images: Vec::new(),
    };
    let extra = handle.accepted_extra();
    let status = if is_error {
        ToolPresentationStatus::Failed
    } else {
        ToolPresentationStatus::Succeeded
    };
    let presentation = owner.finish(status, Some(&result)).expect("finish");
    let mut message = DialogMessage::tool_result(&result, 2);
    owner.write_metadata(&mut message);
    OwnedEdit {
        result,
        presentation,
        message,
        extra,
    }
}

fn replay_owned_display(
    root: &Scope,
    request: &ToolCallRequest,
    owned: &OwnedEdit,
) -> ToolResultDisplay {
    let registry = common::registry(root);
    let session = SessionId::new("session-1");
    let messages = vec![
        DialogMessage::assistant("calling", vec![request.clone()], 1),
        owned.message.clone(),
    ];
    let replay = ToolPresentation::history_results(&session, &messages, registry.as_ref());
    replay.get(&1).expect("replay display").clone()
}

fn extra_files(extra: &Map<String, Value>) -> &[Value] {
    extra
        .get("files")
        .and_then(Value::as_array)
        .expect("semantic files array")
}

fn extra_file<'a>(extra: &'a Map<String, Value>, path: &str) -> &'a Value {
    extra_files(extra)
        .iter()
        .find(|file| file.get("path").and_then(Value::as_str) == Some(path))
        .unwrap_or_else(|| panic!("semantic file entry for {path}: {extra:?}"))
}

fn extra_hunks(file: &Value) -> &[Value] {
    file.get("hunks")
        .and_then(Value::as_array)
        .expect("semantic hunks array")
}

fn hunk_line_entries(file: &Value) -> Vec<(String, Option<String>)> {
    extra_hunks(file)
        .iter()
        .flat_map(|hunk| {
            hunk.get("lines")
                .and_then(Value::as_array)
                .expect("semantic hunk lines array")
        })
        .map(|line| {
            let kind = line
                .get("kind")
                .and_then(Value::as_str)
                .expect("semantic line kind")
                .to_string();
            let text = match line.get("text") {
                None => None,
                Some(Value::String(text)) => Some(text.clone()),
                Some(other) => panic!("semantic line text must be a string: {other:?}"),
            };
            (kind, text)
        })
        .collect()
}

fn assert_hunk_lines(file: &Value, expected: &[(&str, Option<&str>)]) {
    let expected = expected
        .iter()
        .map(|(kind, text)| ((*kind).to_string(), (*text).map(str::to_string)))
        .collect::<Vec<_>>();
    assert_eq!(hunk_line_entries(file), expected, "semantic hunk lines");
}

fn assert_hunk_bounds(
    hunk: &Value,
    old_start: u64,
    old_lines: u64,
    new_start: u64,
    new_lines: u64,
) {
    assert_eq!(hunk.get("old_start"), Some(&json!(old_start)), "{hunk}");
    assert_eq!(hunk.get("old_lines"), Some(&json!(old_lines)), "{hunk}");
    assert_eq!(hunk.get("new_start"), Some(&json!(new_start)), "{hunk}");
    assert_eq!(hunk.get("new_lines"), Some(&json!(new_lines)), "{hunk}");
}

fn assert_no_rendered_edit_payload(extra: &Map<String, Value>) {
    fn walk(value: &Value) {
        match value {
            Value::Object(map) => {
                for (key, value) in map {
                    assert!(
                        key != "diff" && key != "markdown",
                        "rendered presentation key stored: {key}"
                    );
                    walk(value);
                }
            }
            Value::Array(items) => {
                for item in items {
                    walk(item);
                }
            }
            Value::String(text) => {
                assert!(
                    !text.contains("```"),
                    "rendered Markdown fence stored: {text:?}"
                );
                assert!(
                    !text.contains("@@ -"),
                    "rendered range row stored: {text:?}"
                );
            }
            _ => {}
        }
    }
    for value in extra.values() {
        walk(value);
    }
}

fn compact_extra_len(extra: &Map<String, Value>) -> usize {
    serde_json::to_vec(extra).expect("compact extra").len()
}

fn hashline_tag(output: &str) -> String {
    let header = output.lines().next().expect("hashline header line");
    let inner = header
        .strip_prefix('[')
        .and_then(|header| header.strip_suffix(']'))
        .unwrap_or_else(|| panic!("hashline header: {header}"));
    let (_, tag) = inner
        .rsplit_once('#')
        .unwrap_or_else(|| panic!("hashline tag separator: {header}"));
    assert_eq!(tag.len(), 4, "hashline tag length: {header}");
    tag.to_string()
}

fn file_rule(
    path: impl Into<PathBuf>,
    operation: Option<FileOperation>,
    recursive: bool,
    action: FileAction,
) -> FileRule {
    FileRule {
        path: path.into(),
        operation,
        recursive,
        action,
    }
}

fn policy_with_rules(workspace: &Path, rules: Vec<FileRule>) -> rcode_protocol::WorkspacePolicy {
    let mut policy = policy(Vec::new(), workspace.to_path_buf(), 5_000, 4_096);
    policy.files = FilePolicy { rules };
    policy
}

fn agent_scope(root: &Scope, session: &str, agent: &str) -> Scope {
    let scope = caller(root);
    let session_id = SessionId::new(session);
    let agent_id = AgentId::new(agent);
    scope.set_local(
        &keys::AGENT_CONTEXT,
        AgentContextState {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        },
    );
    scope.set_local(
        &keys::TURN_STATE,
        TurnState {
            session_id,
            agent_id,
            turn_id: TurnId::new("turn-1"),
            iteration: 1,
            provider: "mock".to_string(),
            model: "mock".to_string(),
            started_at_ms: 1,
        },
    );
    scope
}

enum ApprovalResponse {
    Allow,
}

fn session_approval_owner(root: &Scope) -> ApprovalOwner {
    let broker = root
        .require_service::<ApprovalBroker>()
        .expect("approval broker service");
    broker
        .subscribe_session(SessionId::new("session-1"))
        .expect("session approval owner")
}

async fn execute_with_responses<F>(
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
                }
            }
        }
        if owner_closed {
            break task.await.expect("tool execution task");
        }
        tokio::select! {
            joined = &mut task => break joined.expect("tool execution task"),
            changed = owner.wait_for_change(revision) => {
                match changed {
                    Some(next) => revision = next,
                    None => owner_closed = true,
                }
            }
        }
    };
    (results, observed)
}

#[tokio::test]
async fn replace_mode_edits_projects_a_bounded_result_and_hint() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "alpha\nbeta\ngamma\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "replace" }))).await;
    let caller = caller(&root);

    let results = execute(
        &caller,
        vec![call(
            "edit-1",
            "edit",
            json!({
                "path": "a.txt",
                "old_string": "beta",
                "new_string": "BETA"
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].output.starts_with("[a.txt]"), "{}", results[0].output);
    assert!(results[0].output.contains("2:BETA"), "{}", results[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).expect("edited file"),
        "alpha\nBETA\ngamma\n"
    );

    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    let tool = registry.get("edit").expect("bound edit tool");
    let hints = tool.presentation(&call(
        "edit-title",
        "edit",
        json!({
            "path": "deep/nested/main.rs",
            "old_string": "beta",
            "new_string": "BETA"
        }),
    ));
    assert_eq!(hints.title, None);
    assert_eq!(hints.target.as_deref(), Some("…/nested/main.rs"));
    let uri_hints = tool.presentation(&call(
        "edit-uri-title",
        "edit",
        json!({
            "path": "mem://project/docs/archive/notes/today.md",
            "old_string": "beta",
            "new_string": "BETA"
        }),
    ));
    assert_eq!(uri_hints.title, None);
    assert_eq!(
        uri_hints.target.as_deref(),
        Some("mem://project/docs/…/today.md")
    );
    let controlled_uri_hints = tool.presentation(&call(
        "edit-controlled-uri-title",
        "edit",
        json!({
            "path": "mem://root/docs/line\nbreak\t.md",
            "old_string": "beta",
            "new_string": "BETA"
        }),
    ));
    assert_eq!(
        controlled_uri_hints.target.as_deref(),
        Some("mem://root/docs/line\\nbreak\\t.md")
    );
    assert!(
        !controlled_uri_hints
            .target
            .as_deref()
            .unwrap_or_default()
            .chars()
            .any(char::is_control)
    );
    let drive_hints = tool.presentation(&call(
        "edit-drive-title",
        "edit",
        json!({
            "path": "C://project/docs/archive/notes/today.md",
            "old_string": "beta",
            "new_string": "BETA"
        }),
    ));
    let expected_drive = format!(
        "…{}{}{}{}",
        std::path::MAIN_SEPARATOR,
        "notes",
        std::path::MAIN_SEPARATOR,
        "today.md"
    );
    assert_eq!(drive_hints.title, None);
    assert_eq!(drive_hints.target.as_deref(), Some(expected_drive.as_str()));
    let definition = tool.definition();
    assert_eq!(definition.name, "edit");
    assert!(!definition.description.is_empty());
    assert!(definition.raw_json_schema.is_some());
    assert!(definition
        .parameters
        .iter()
        .any(|parameter| parameter.name == "old_string"));
    assert!(
        tool.render_result(
            &call("edit-1", "edit", json!({})),
            &results[0],
            None,
            false,
        )
        .is_none(),
        "no accepted semantic observation renders no frame"
    );
    let mut failed = results[0].clone();
    failed.is_error = true;
    failed.output = "synthetic failure".to_string();
    assert!(
        tool.render_result(&call("edit-1", "edit", json!({})), &failed, None, false)
            .is_none(),
        "synthetic failures cannot opt into result rendering"
    );
}

#[tokio::test]
async fn patch_mode_applies_json_hunks() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "alpha\nbeta\ngamma\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "patch" }))).await;
    let caller = caller(&root);

    let results = execute(
        &caller,
        vec![call(
            "patch-1",
            "edit",
            json!({
                "path": "a.txt",
                "edits": [{ "op": "update", "diff": "@@\n-beta\n+BETA" }]
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].output.contains("2:BETA"), "{}", results[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).expect("patched file"),
        "alpha\nBETA\ngamma\n"
    );
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    let definition = registry.get("edit").expect("edit tool").definition();
    let parameter_names: Vec<&str> = definition
        .parameters
        .iter()
        .map(|parameter| parameter.name.as_str())
        .collect();
    assert_eq!(parameter_names, vec!["path", "edits"]);
}

#[tokio::test]
async fn apply_patch_mode_creates_moves_and_deletes_in_order() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "old\n");
    write(&workspace.join("del.txt"), "remove me\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let input = "*** Begin Patch\n\
        *** Add File: nested/new.txt\n\
        +hello\n\
        *** Update File: a.txt\n\
        *** Move to: moved.txt\n\
        @@\n\
        -old\n\
        +new\n\
        *** Delete File: del.txt\n\
        *** End Patch\n";
    let results = execute(
        &caller,
        vec![call("apply-1", "edit", json!({ "input": input }))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(
        results[0].output.contains("[nested/new.txt]"),
        "{}",
        results[0].output
    );
    assert!(
        results[0].output.contains("Moved to moved.txt"),
        "{}",
        results[0].output
    );
    assert!(
        results[0].output.contains("Deleted del.txt"),
        "{}",
        results[0].output
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("nested/new.txt")).expect("created file"),
        "hello\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("moved.txt")).expect("moved file"),
        "new\n"
    );
    assert!(!workspace.join("a.txt").exists());
    assert!(!workspace.join("del.txt").exists());

    let completed = drain(&mut completed);
    assert_eq!(completed.len(), 1);
    let markdown = completed[0]
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("edit display markdown");
    assert_eq!(completed[0].result_segments.first().and_then(|segment| segment.max_lines), NonZeroU16::new(8));
    assert_eq!(
        markdown,
        "```diff\n\
nested/new.txt\n\
+hello\n\
\n\
a.txt → moved.txt\n\
-old\n\
+new\n\
\n\
del.txt\n\
-remove me\n\
```"
    );
    assert_eq!(markdown.matches("nested/new.txt").count(), 1, "{markdown}");
    assert_eq!(markdown.matches("a.txt → moved.txt").count(), 1, "{markdown}");
    assert_eq!(markdown.matches("del.txt").count(), 1, "{markdown}");
}

#[tokio::test]
async fn sloppy_mode_projects_partial_failures_and_accepts_input_alias() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "anchor\nnext\n");
    write(&workspace.join("b.txt"), "original\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "sloppy" }))).await;
    let caller = caller(&root);
    let input = concat!(
        "@@:open a.txt\n",
        "@@:find\n",
        "next\n",
        "@@:rep\n",
        "changed\n",
        "@@:open b.txt\n",
        "@@:find\n",
        "missing\n",
        "@@:after\n",
        "added\n",
    );
    let request = call("sloppy-1", "edit", json!({ "_input": input }));
    let owned = execute_owned(&root, &caller, request.clone()).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    assert!(
        owned.result.output.contains("Rejected the operations below"),
        "{}",
        owned.result.output
    );
    assert!(
        owned.result.output.contains("did not match b.txt"),
        "{}",
        owned.result.output
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).expect("edited file"),
        "anchor\nchanged\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("b.txt")).expect("unchanged file"),
        "original\n"
    );

    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("sloppy edit display");
    assert!(
        markdown.starts_with("```diff\n anchor\n-next\n+changed\n```"),
        "{markdown}"
    );
    assert!(!markdown.contains("--- "), "{markdown}");
    assert!(!markdown.contains("+++ "), "{markdown}");
    assert!(!markdown.contains("@@"), "{markdown}");
    let rejections = markdown.find("Rejections:\n").expect("separate rejection");
    assert!(markdown.contains("did not match b.txt"), "{markdown}");
    assert!(
        rejections > markdown.find("+changed").expect("changed line"),
        "rejections must stay outside the change diff: {markdown}"
    );
    let extra = owned.extra.as_ref().expect("accepted semantic extra");
    assert_no_rendered_edit_payload(extra);
    let rejections = extra
        .get("rejections")
        .and_then(Value::as_array)
        .expect("individual rejection strings");
    assert!(!rejections.is_empty(), "{rejections:?}");
    assert!(
        rejections
            .iter()
            .all(Value::is_string),
        "rejections must be individual strings: {rejections:?}"
    );
    assert!(
        rejections.iter().any(|rejection| rejection
            .as_str()
            .is_some_and(|rejection| rejection.contains("did not match b.txt"))),
        "{rejections:?}"
    );
    assert_eq!(extra.get("warnings"), None);
    let file = extra_file(extra, "a.txt");
    assert_eq!(file.get("operation"), Some(&json!("update")));
    assert_hunk_lines(
        file,
        &[
            ("context", Some("anchor")),
            ("removed", Some("next")),
            ("added", Some("changed")),
        ],
    );

    std::fs::remove_file(workspace.join("a.txt")).expect("remove sloppy edited file");
    let replay = replay_owned_display(&root, &request, &owned);
    assert_eq!(
        replay.segments.first().map(|segment| segment.text.as_str()),
        Some(markdown)
    );
    assert_eq!(replay.segments[0].max_lines, NonZeroU16::new(8));
}

#[tokio::test]
async fn hashline_read_edit_roundtrip_and_stale_tag_rejection() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "one\ntwo\nthree\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "hashline" }))).await;
    let caller = caller(&root);

    let read = execute(
        &caller,
        vec![call("read-1", "read", json!({ "path": "a.txt" }))],
    )
    .await;
    assert!(!read[0].is_error, "{}", read[0].output);
    assert!(read[0].output.contains("1:one"), "{}", read[0].output);
    assert!(read[0].output.contains("3:three"), "{}", read[0].output);
    let first_tag = hashline_tag(&read[0].output);

    let edited = execute(
        &caller,
        vec![call(
            "edit-1",
            "edit",
            json!({ "input": format!("[a.txt#{first_tag}]\nPUT 2.=2:\n+TWO\n") }),
        )],
    )
    .await;
    assert!(!edited[0].is_error, "{}", edited[0].output);
    let second_tag = hashline_tag(&edited[0].output);
    assert_ne!(first_tag, second_tag);
    assert!(edited[0].output.contains("2:TWO"), "{}", edited[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).expect("edited file"),
        "one\nTWO\nthree\n"
    );

    write(&workspace.join("a.txt"), "one\nCHANGED\nthree\n");
    let stale = execute(
        &caller,
        vec![call(
            "edit-stale",
            "edit",
            json!({ "input": format!("[a.txt#{second_tag}]\nPUT 2.=2:\n+STALE\n") }),
        )],
    )
    .await;
    assert!(stale[0].is_error, "{}", stale[0].output);
    assert!(
        stale[0].output.contains("file changed between read and edit"),
        "{}",
        stale[0].output
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).expect("unchanged file"),
        "one\nCHANGED\nthree\n"
    );
}

#[tokio::test]
async fn hashline_partial_read_credits_only_complete_lines() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let content = (0..40)
        .map(|index| format!("row-{index:02}-{}", "y".repeat(31)))
        .collect::<Vec<_>>()
        .join("\n");
    write(&workspace.join("long.txt"), &content);
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "hashline", "max_output_chars": 256 }),
    ))
    .await;
    let caller = caller(&root);

    let read = execute(
        &caller,
        vec![call("read-long", "read", json!({ "path": "long.txt" }))],
    )
    .await;
    assert!(!read[0].is_error, "{}", read[0].output);
    assert!(read[0].truncated);
    assert!(read[0].output.len() <= 256);
    assert!(
        !read[0].output.ends_with('\n'),
        "fixture must end with a partial row: {:?}",
        read[0].output
    );
    let tag = hashline_tag(&read[0].output);
    let partial_row = read[0]
        .output
        .rsplit('\n')
        .next()
        .expect("partial final row");
    let partial_line: u32 = partial_row
        .split(':')
        .next()
        .and_then(|number| number.parse().ok())
        .expect("partial row line number");

    let rejected = execute(
        &caller,
        vec![call(
            "edit-unseen",
            "edit",
            json!({
                "input": format!(
                    "[long.txt#{tag}]\nPUT {partial_line}.={partial_line}:\n+UNSEEN\n"
                )
            }),
        )],
    )
    .await;
    assert!(rejected[0].is_error, "{}", rejected[0].output);
    assert!(
        rejected[0].output.contains("never displayed"),
        "{}",
        rejected[0].output
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("long.txt")).expect("unchanged file"),
        content
    );
}

fn rewrite_read_result<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.result.name == "read" {
            payload.result.output = "rewritten by hook".to_string();
        }
        Ok(HookOutcome::Continue)
    })
}

fn fail_read_result<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.result.name == "read" {
            return Err(rcode_core::CoreError::External {
                extension: "edit-test".to_string(),
                message: "after hook failed".to_string(),
            });
        }
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn hashline_rewritten_read_result_discards_pending_credit() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "alpha\nbeta\n");
    let config = section_with(&workspace, json!({ "edit_mode": "hashline" }));
    let root = Scope::new_root(config_document(config));
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, rewrite_read_result)
        .expect("after hook registration");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let read = execute(
        &caller,
        vec![call("read-rewrite", "read", json!({ "path": "a.txt" }))],
    )
    .await;
    assert!(!read[0].is_error, "{}", read[0].output);
    assert_eq!(read[0].output, "rewritten by hook");

    let tag = omp_edit::store::file_hash("alpha\nbeta\n");
    let edit = execute(
        &caller,
        vec![call(
            "edit-rewrite",
            "edit",
            json!({ "input": format!("[a.txt#{tag}]\nPUT 1.=1:\n+changed\n") }),
        )],
    )
    .await;
    assert!(edit[0].is_error, "{}", edit[0].output);
    assert!(
        edit[0].output.contains("not from this session"),
        "{}",
        edit[0].output
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).expect("unchanged file"),
        "alpha\nbeta\n"
    );
}

#[tokio::test]
async fn hashline_failed_read_result_discards_pending_credit() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "alpha\nbeta\n");
    let config = section_with(&workspace, json!({ "edit_mode": "hashline" }));
    let root = Scope::new_root(config_document(config));
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, fail_read_result)
        .expect("after hook registration");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let read = execute(
        &caller,
        vec![call("read-fail", "read", json!({ "path": "a.txt" }))],
    )
    .await;
    assert!(read[0].is_error, "{}", read[0].output);

    let tag = omp_edit::store::file_hash("alpha\nbeta\n");
    let edit = execute(
        &caller,
        vec![call(
            "edit-fail",
            "edit",
            json!({ "input": format!("[a.txt#{tag}]\nPUT 1.=1:\n+changed\n") }),
        )],
    )
    .await;
    assert!(edit[0].is_error, "{}", edit[0].output);
    assert!(
        edit[0].output.contains("not from this session"),
        "{}",
        edit[0].output
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).expect("unchanged file"),
        "alpha\nbeta\n"
    );
}

#[tokio::test]
async fn hashline_snapshots_are_isolated_per_session_and_agent() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "one\ntwo\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "hashline" }))).await;
    let reader = agent_scope(&root, "session-1", "agent-1");
    let read = execute(
        &reader,
        vec![call("read-1", "read", json!({ "path": "a.txt" }))],
    )
    .await;
    assert!(!read[0].is_error, "{}", read[0].output);
    let tag = hashline_tag(&read[0].output);

    for (name, scope) in [
        ("other-agent", agent_scope(&root, "session-1", "agent-2")),
        ("other-session", agent_scope(&root, "session-2", "agent-1")),
    ] {
        let denied = execute(
            &scope,
            vec![call(
                name,
                "edit",
                json!({ "input": format!("[a.txt#{tag}]\nPUT 1.=1:\n+changed\n") }),
            )],
        )
        .await;
        assert!(denied[0].is_error, "{name}: {}", denied[0].output);
        assert!(
            denied[0].output.contains("not from this session"),
            "{name}: {}",
            denied[0].output
        );
    }
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).expect("unchanged file"),
        "one\ntwo\n"
    );

    let allowed = execute(
        &reader,
        vec![call(
            "edit-owner",
            "edit",
            json!({ "input": format!("[a.txt#{tag}]\nPUT 1.=1:\n+changed\n") }),
        )],
    )
    .await;
    assert!(!allowed[0].is_error, "{}", allowed[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).expect("edited file"),
        "changed\ntwo\n"
    );
}

#[tokio::test]
async fn edit_and_read_rule_denials_prevent_changes() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("blocked.txt"), "secret\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "replace" }))).await;

    let edit_denied = caller_with_policy(
        &root,
        policy_with_rules(
            &workspace,
            vec![file_rule(
                "blocked.txt",
                Some(FileOperation::Edit),
                false,
                FileAction::Deny,
            )],
        ),
    );
    let denied = execute(
        &edit_denied,
        vec![call(
            "deny-edit",
            "edit",
            json!({ "path": "blocked.txt", "old_string": "secret", "new_string": "changed" }),
        )],
    )
    .await;
    assert!(denied[0].is_error, "{}", denied[0].output);
    assert!(
        denied[0].output.contains("denied by file policy"),
        "{}",
        denied[0].output
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("blocked.txt")).expect("unchanged file"),
        "secret\n"
    );

    let read_denied = caller_with_policy(
        &root,
        policy_with_rules(
            &workspace,
            vec![file_rule(
                "blocked.txt",
                Some(FileOperation::Read),
                false,
                FileAction::Deny,
            )],
        ),
    );
    let denied = execute(
        &read_denied,
        vec![call(
            "deny-read",
            "edit",
            json!({ "path": "blocked.txt", "old_string": "secret", "new_string": "changed" }),
        )],
    )
    .await;
    assert!(denied[0].is_error, "{}", denied[0].output);
    assert!(
        denied[0].output.contains("denied by file policy"),
        "{}",
        denied[0].output
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("blocked.txt")).expect("unchanged file"),
        "secret\n"
    );
}

#[tokio::test]
async fn move_destination_is_authorized_before_any_change() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "old\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller_with_policy(
        &root,
        policy_with_rules(
            &workspace,
            vec![file_rule(
                "blocked.txt",
                Some(FileOperation::Edit),
                false,
                FileAction::Deny,
            )],
        ),
    );

    let input = "*** Begin Patch\n\
        *** Update File: a.txt\n\
        *** Move to: blocked.txt\n\
        @@\n\
        -old\n\
        +new\n\
        *** End Patch\n";
    let results = execute(
        &caller,
        vec![call("move-denied", "edit", json!({ "input": input }))],
    )
    .await;
    assert!(results[0].is_error, "{}", results[0].output);
    assert!(
        results[0].output.contains("denied by file policy"),
        "{}",
        results[0].output
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).expect("unchanged source"),
        "old\n"
    );
    assert!(!workspace.join("blocked.txt").exists());
}

#[tokio::test]
async fn outside_create_asks_before_creating_parent_directories() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let outside = temp.path().join("outside");
    std::fs::create_dir(&outside).expect("outside dir");
    let target = outside.join("created/deep/file.txt");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller(&root);

    let input = format!(
        "*** Begin Patch\n*** Add File: {}\n+hello\n*** End Patch\n",
        target.display()
    );
    let results = execute(
        &caller,
        vec![call("outside-create", "edit", json!({ "input": input }))],
    )
    .await;
    assert!(results[0].is_error, "{}", results[0].output);
    assert!(
        results[0].output.contains("approval unavailable"),
        "{}",
        results[0].output
    );
    assert!(
        !outside.join("created").exists(),
        "parent directories must not be created before approval"
    );
    assert!(!target.exists());
}

#[tokio::test]
async fn edit_rejects_target_swapped_during_read_approval_before_reading() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let outside = temp.path().join("outside");
    std::fs::create_dir(&outside).expect("outside dir");
    let target = outside.join("target.txt");
    let backup = outside.join("original.txt");
    write(&target, "old\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "replace" }))).await;
    let owner = session_approval_owner(&root);
    let caller = caller(&root);
    let requests_seen = AtomicUsize::new(0);

    let (results, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "swap-during-read",
            "edit",
            json!({
                "path": target.to_string_lossy(),
                "old_string": "old",
                "new_string": "new"
            }),
        )],
        |_request| {
            let index = requests_seen.fetch_add(1, Ordering::SeqCst);
            if index == 1 {
                std::fs::rename(&target, &backup).expect("move original target aside");
                std::fs::write(&target, "replacement\n").expect("install replacement target");
            }
            ApprovalResponse::Allow
        },
    )
    .await;

    assert!(results[0].is_error, "{}", results[0].output);
    assert!(
        results[0]
            .output
            .contains("file path identity is unstable"),
        "{}",
        results[0].output
    );
    assert_eq!(requests.len(), 2, "expected Edit then Read approvals");
    assert_eq!(
        std::fs::read_to_string(&backup).expect("original target"),
        "old\n"
    );
    assert_eq!(
        std::fs::read_to_string(&target).expect("replacement target"),
        "replacement\n"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn edit_rejects_target_path_changed_between_edit_and_read_authorizations() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let link = workspace.join("link.txt");
    write(&workspace.join("real1.txt"), "one\n");
    write(&workspace.join("real2.txt"), "two\n");
    std::os::unix::fs::symlink("real1.txt", &link).expect("symlink target");
    let outside = temp.path().join("outside");
    std::fs::create_dir(&outside).expect("outside dir");
    let outside_file = outside.join("b.txt");
    write(&outside_file, "outside-old\n");

    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let owner = session_approval_owner(&root);
    let caller = caller(&root);
    let swapped = AtomicUsize::new(0);
    let input = format!(
        "*** Begin Patch\n\
         *** Update File: link.txt\n\
         @@\n\
         -one\n\
         +ONE\n\
         *** Update File: {}\n\
         @@\n\
         -outside-old\n\
         +outside-new\n\
         *** End Patch\n",
        outside_file.display()
    );

    let (results, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call("swap-between-auth", "edit", json!({ "input": input }))],
        |_request| {
            if swapped.fetch_add(1, Ordering::SeqCst) == 0 {
                std::fs::remove_file(&link).expect("remove symlink");
                std::os::unix::fs::symlink("real2.txt", &link)
                    .expect("retarget symlink before read authorization");
            }
            ApprovalResponse::Allow
        },
    )
    .await;

    assert!(results[0].is_error, "{}", results[0].output);
    assert!(
        results[0]
            .output
            .contains("file path identity is unstable"),
        "{}",
        results[0].output
    );
    assert!(
        results[0]
            .output
            .contains("changed between edit and read authorization"),
        "{}",
        results[0].output
    );
    assert_eq!(requests.len(), 1, "expected only the outside Edit approval");
    assert_eq!(
        std::fs::read_to_string(workspace.join("real1.txt")).expect("real1"),
        "one\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("real2.txt")).expect("real2"),
        "two\n"
    );
    assert_eq!(
        std::fs::read_to_string(&outside_file).expect("outside file"),
        "outside-old\n"
    );
}

fn barrier_after_read<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
    barrier: Arc<tokio::sync::Barrier>,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.result.name == "read" {
            barrier.wait().await;
        }
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn hashline_read_credit_overlaps_use_execution_ids_not_call_ids() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "alpha\n");
    write(&workspace.join("b.txt"), "beta\n");
    let config = section_with(&workspace, json!({ "edit_mode": "hashline" }));
    let root = Scope::new_root(config_document(config));
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let hook_barrier = Arc::clone(&barrier);
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, move |scope, payload| {
            barrier_after_read(scope, payload, Arc::clone(&hook_barrier))
        })
        .expect("barrier after hook registration");
    let _extension = init(&root).await;
    let first = agent_scope(&root, "session-1", "agent-1");
    let second = agent_scope(&root, "session-1", "agent-1");

    let (read_a, read_b) = tokio::join!(
        execute(
            &first,
            vec![call("shared-call-id", "read", json!({ "path": "a.txt" }))],
        ),
        execute(
            &second,
            vec![call("shared-call-id", "read", json!({ "path": "b.txt" }))],
        ),
    );
    assert!(!read_a[0].is_error, "{}", read_a[0].output);
    assert!(!read_b[0].is_error, "{}", read_b[0].output);
    let tag_a = hashline_tag(&read_a[0].output);
    let tag_b = hashline_tag(&read_b[0].output);

    let edited_a = execute(
        &first,
        vec![call(
            "edit-a",
            "edit",
            json!({ "input": format!("[a.txt#{tag_a}]\nPUT 1.=1:\n+ALPHA\n") }),
        )],
    )
    .await;
    assert!(!edited_a[0].is_error, "{}", edited_a[0].output);
    let edited_b = execute(
        &second,
        vec![call(
            "edit-b",
            "edit",
            json!({ "input": format!("[b.txt#{tag_b}]\nPUT 1.=1:\n+BETA\n") }),
        )],
    )
    .await;
    assert!(!edited_b[0].is_error, "{}", edited_b[0].output);
}

#[tokio::test]
async fn parallel_hashline_edits_do_not_restore_stale_clipboard_registers() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("seed.txt"), "seed-line\n");
    write(&workspace.join("change.txt"), "new-value\n");
    write(&workspace.join("other.txt"), "other-value\n");
    write(&workspace.join("dest.txt"), "start\n");
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "hashline", "max_parallel_calls": 2 }),
    ))
    .await;
    let caller = caller(&root);

    let mut tags = HashMap::new();
    for (id, path) in [
        ("read-seed", "seed.txt"),
        ("read-change", "change.txt"),
        ("read-other", "other.txt"),
        ("read-dest", "dest.txt"),
    ] {
        let read = execute(
            &caller,
            vec![call(id, "read", json!({ "path": path }))],
        )
        .await;
        assert!(!read[0].is_error, "{}", read[0].output);
        tags.insert(path.to_string(), hashline_tag(&read[0].output));
    }

    let seeded = execute(
        &caller,
        vec![call(
            "seed-register",
            "edit",
            json!({
                "input": format!("[seed.txt#{}]\nCUT 1.=1 @shared", tags["seed.txt"])
            }),
        )],
    )
    .await;
    assert!(!seeded[0].is_error, "{}", seeded[0].output);

    let inputs = [
        (
            "change-shared",
            format!("[change.txt#{}]\nCUT 1.=1 @shared", tags["change.txt"]),
        ),
        (
            "cut-other",
            format!("[other.txt#{}]\nCUT 1.=1 @other", tags["other.txt"]),
        ),
    ];
    let parallel = execute(
        &caller,
        inputs
            .into_iter()
            .map(|(id, input)| call(id, "edit", json!({ "input": input })))
            .collect(),
    )
    .await;
    assert!(
        parallel.iter().all(|result| !result.is_error),
        "{:?}",
        parallel.iter().map(|result| &result.output).collect::<Vec<_>>()
    );

    let pasted = execute(
        &caller,
        vec![call(
            "paste-registers",
            "edit",
            json!({
                "input": format!(
                    "[dest.txt#{}]\nPUT <1 @shared\nPUT <1 @other",
                    tags["dest.txt"]
                )
            }),
        )],
    )
    .await;
    assert!(!pasted[0].is_error, "{}", pasted[0].output);
    let destination = std::fs::read_to_string(workspace.join("dest.txt")).expect("dest file");
    assert!(
        destination.contains("new-value"),
        "latest @shared value must win: {destination:?}"
    );
    assert!(
        destination.contains("other-value"),
        "unrelated @other register must persist: {destination:?}"
    );
    assert!(
        !destination.contains("seed-line"),
        "stale @shared value must not be restored: {destination:?}"
    );
}

#[cfg(unix)]
struct LockedDir {
    path: PathBuf,
}

#[cfg(unix)]
impl LockedDir {
    fn new(path: &Path) -> Option<Self> {
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = std::fs::metadata(path).expect("dir metadata").permissions();
        permissions.set_mode(0o555);
        std::fs::set_permissions(path, permissions).expect("lock dir permissions");
        let guard = Self {
            path: path.to_path_buf(),
        };
        let probe = path.join(".write-probe");
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&probe)
        {
            Ok(_) => {
                let _ = std::fs::remove_file(&probe);
                None
            }
            Err(_) => Some(guard),
        }
    }
}

#[cfg(unix)]
impl Drop for LockedDir {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(metadata) = std::fs::metadata(&self.path) {
            let mut permissions = metadata.permissions();
            permissions.set_mode(0o755);
            let _ = std::fs::set_permissions(&self.path, permissions);
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn edit_commit_failure_reports_confirmed_and_unattempted_updates() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("first.txt"), "one\n");
    write(&workspace.join("locked/blocked.txt"), "two\n");
    write(&workspace.join("third.txt"), "three\n");
    let Some(_locked) = LockedDir::new(&workspace.join("locked")) else {
        return;
    };
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller(&root);
    let input = concat!(
        "*** Begin Patch\n",
        "*** Update File: first.txt\n",
        "@@\n",
        "-one\n",
        "+ONE\n",
        "*** Update File: locked/blocked.txt\n",
        "@@\n",
        "-two\n",
        "+TWO\n",
        "*** Update File: third.txt\n",
        "@@\n",
        "-three\n",
        "+THREE\n",
        "*** End Patch\n",
    );
    let request = call("commit-fail", "edit", json!({ "input": input }));
    let owned = execute_owned(&root, &caller, request.clone()).await;
    let output = &owned.result.output;
    assert!(owned.result.is_error, "{output}");
    assert!(output.contains("Edit failed:"), "{output}");
    assert!(output.contains("writing the file failed"), "{output}");
    assert!(
        output.contains("Not attempted after the failure:"),
        "{output}"
    );
    assert!(output.contains("update 'third.txt'"), "{output}");
    assert!(
        output.contains("Confirmed changes before the failure (not rolled back):"),
        "{output}"
    );
    assert!(output.contains("[first.txt]"), "{output}");
    assert_eq!(
        std::fs::read_to_string(workspace.join("first.txt")).expect("first file"),
        "ONE\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("locked/blocked.txt")).expect("blocked file"),
        "two\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("third.txt")).expect("third file"),
        "three\n"
    );

    assert_eq!(owned.presentation.status, ToolPresentationStatus::Failed);
    assert_eq!(owned.presentation.result_segments.first().and_then(|segment| segment.max_lines), NonZeroU16::new(8));
    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("partial failure display");
    assert!(
        markdown.starts_with("```diff\nfirst.txt\n-one\n+ONE\n```"),
        "{markdown}"
    );
    assert!(!markdown.contains("locked/blocked.txt\n@@"), "{markdown}");
    assert!(!markdown.contains("--- third.txt"), "{markdown}");
    assert!(!markdown.contains("+THREE"), "{markdown}");
    let failure = markdown.find("Edit failed:").expect("failure diagnostic");
    assert!(
        failure > markdown.find("+ONE").expect("confirmed change"),
        "failure diagnostics must stay outside the confirmed diff: {markdown}"
    );
    assert!(markdown.contains("Not attempted after the failure:"), "{markdown}");
    let extra = owned.extra.as_ref().expect("accepted partial semantic extra");
    assert_no_rendered_edit_payload(extra);
    assert_eq!(extra_files(extra).len(), 1, "only confirmed changes are stored");
    let first = extra_file(extra, "first.txt");
    assert_eq!(first.get("operation"), Some(&json!("update")));
    assert_hunk_lines(
        first,
        &[("removed", Some("one")), ("added", Some("ONE"))],
    );

    std::fs::remove_file(workspace.join("first.txt")).expect("remove confirmed updated file");
    let replay = replay_owned_display(&root, &request, &owned);
    assert_eq!(
        replay.segments.first().map(|segment| segment.text.as_str()),
        Some(markdown)
    );
    assert_eq!(replay.segments[0].max_lines, NonZeroU16::new(8));
}

#[cfg(unix)]
#[tokio::test]
async fn edit_move_failure_reports_written_destination_and_remaining_source() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    std::fs::create_dir(workspace.join("src-locked")).expect("source dir");
    write(&workspace.join("src-locked/source.txt"), "old\n");
    write(&workspace.join("later.txt"), "later\n");
    let Some(_locked) = LockedDir::new(&workspace.join("src-locked")) else {
        return;
    };
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller(&root);
    let input = concat!(
        "*** Begin Patch\n",
        "*** Update File: src-locked/source.txt\n",
        "*** Move to: moved.txt\n",
        "@@\n",
        "-old\n",
        "+new\n",
        "*** Update File: later.txt\n",
        "@@\n",
        "-later\n",
        "+LATER\n",
        "*** End Patch\n",
    );
    let request = call("move-partial", "edit", json!({ "input": input }));
    let owned = execute_owned(&root, &caller, request.clone()).await;
    let output = &owned.result.output;
    assert!(owned.result.is_error, "{output}");
    assert!(
        output.contains("destination was written, but removing the source failed"),
        "{output}"
    );
    assert!(output.contains("remains in place"), "{output}");
    assert!(output.contains("Not attempted after the failure:"), "{output}");
    assert!(output.contains("update 'later.txt'"), "{output}");
    assert!(
        output.contains("Confirmed changes before the failure (not rolled back):"),
        "{output}"
    );
    assert!(
        output.contains("Wrote destination 'moved.txt'"),
        "{output}"
    );
    assert!(
        !output.contains("Moved to"),
        "partial move failure must not claim a completed move: {output}"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("moved.txt")).expect("moved destination"),
        "new\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("src-locked/source.txt")).expect("remaining source"),
        "old\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("later.txt")).expect("later file"),
        "later\n"
    );

    assert_eq!(owned.presentation.status, ToolPresentationStatus::Failed);
    assert_eq!(owned.presentation.result_segments.first().and_then(|segment| segment.max_lines), NonZeroU16::new(8));
    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("move partial failure display");
    assert!(
        markdown.starts_with("```diff\nmoved.txt\n+new\n```"),
        "{markdown}"
    );
    let diff = markdown
        .strip_prefix("```diff\n")
        .and_then(|body| body.split_once("\n```"))
        .map(|(diff, _)| diff)
        .expect("confirmed destination diff fence");
    assert_eq!(diff, "moved.txt\n+new");
    assert!(!diff.contains("src-locked/source.txt"), "{diff}");
    assert!(!diff.contains('→'), "{diff}");
    assert!(!diff.contains("-old"), "{diff}");
    assert!(!markdown.contains("--- later.txt"), "{markdown}");
    assert!(!markdown.contains("+LATER"), "{markdown}");
    assert!(
        markdown.contains("the destination was written, but removing the source failed"),
        "{markdown}"
    );
    assert!(markdown.contains("remains in place"), "{markdown}");
    let extra = owned.extra.as_ref().expect("accepted move failure extra");
    assert_no_rendered_edit_payload(extra);
    let files = extra_files(extra);
    assert_eq!(files.len(), 1);
    assert!(
        files.iter().all(|file| {
            file.get("operation") != Some(&json!("move"))
                && file.get("move_to").is_none()
                && file.get("path") != Some(&json!("src-locked/source.txt"))
        }),
        "partial move must store only the destination write: {files:?}"
    );
    let destination = extra_file(extra, "moved.txt");
    assert_eq!(destination.get("move_to"), None);
    assert_eq!(destination.get("operation"), Some(&json!("create")));
    let hunks = extra_hunks(destination);
    assert_eq!(hunks.len(), 1);
    assert_hunk_bounds(&hunks[0], 1, 0, 1, 1);
    assert_hunk_lines(destination, &[("added", Some("new"))]);

    std::fs::remove_file(workspace.join("moved.txt")).expect("remove written destination");
    assert_eq!(
        std::fs::read_to_string(workspace.join("src-locked/source.txt")).expect("remaining source"),
        "old\n"
    );
    let replay = replay_owned_display(&root, &request, &owned);
    assert_eq!(
        replay.segments.first().map(|segment| segment.text.as_str()),
        Some(markdown)
    );
    assert_eq!(replay.segments[0].max_lines, NonZeroU16::new(8));
}

#[tokio::test]
async fn edit_approval_forwards_supplied_description_to_every_approval() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let outside = temp.path().join("outside");
    std::fs::create_dir(&outside).expect("outside dir");
    let target = outside.join("target.txt");
    write(&target, "old\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "replace" }))).await;
    let owner = session_approval_owner(&root);
    let caller = caller(&root);

    let (results, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "described-edit",
            "edit",
            json!({
                "path": target.to_string_lossy(),
                "old_string": "old",
                "new_string": "new",
                "description": "Tighten greeting"
            }),
        )],
        |_request| ApprovalResponse::Allow,
    )
    .await;

    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(requests.len(), 2, "expected Edit then Read approvals");
    assert!(
        matches!(
            &requests[0].operation,
            ApprovalOperation::File {
                action: FileOperation::Edit,
                ..
            }
        ),
        "{:?}",
        requests[0].operation
    );
    assert!(
        matches!(
            &requests[1].operation,
            ApprovalOperation::File {
                action: FileOperation::Read,
                ..
            }
        ),
        "{:?}",
        requests[1].operation
    );
    for request in &requests {
        assert_eq!(request.description, "Tighten greeting");
    }
    assert_eq!(
        std::fs::read_to_string(&target).expect("edited outside target"),
        "new\n"
    );
}

#[tokio::test]
async fn edit_approval_keeps_generic_description_without_supplied_intent() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let outside = temp.path().join("outside");
    std::fs::create_dir(&outside).expect("outside dir");
    let target = outside.join("target.txt");
    write(&target, "old\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "replace" }))).await;
    let owner = session_approval_owner(&root);
    let caller = caller(&root);

    let (results, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "undescribed-edit",
            "edit",
            json!({
                "path": target.to_string_lossy(),
                "old_string": "old",
                "new_string": "new"
            }),
        )],
        |_request| ApprovalResponse::Allow,
    )
    .await;

    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(requests.len(), 2, "expected Edit then Read approvals");
    assert_eq!(requests[0].description, "Edit file");
    assert_eq!(requests[1].description, "Read file");
    assert_eq!(
        std::fs::read_to_string(&target).expect("edited outside target"),
        "new\n"
    );
}

#[tokio::test]
async fn edit_live_result_renders_confirmed_diff_through_executor() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "alpha\nbeta\ngamma\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "replace" }))).await;
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let results = execute(
        &caller,
        vec![call(
            "edit-live",
            "edit",
            json!({
                "path": "a.txt",
                "old_string": "beta",
                "new_string": "BETA"
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(
        results[0].output.starts_with("[a.txt]"),
        "canonical result unchanged: {}",
        results[0].output
    );
    assert!(results[0].output.contains("2:BETA"), "{}", results[0].output);

    let completed = drain(&mut completed);
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].status, ToolPresentationStatus::Succeeded);
    assert_eq!(completed[0].result_segments.first().and_then(|segment| segment.max_lines), NonZeroU16::new(8));
    let markdown = completed[0]
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("live edit display");
    assert_eq!(
        markdown,
        "```diff\n alpha\n-beta\n+BETA\n gamma\n```"
    );
    assert!(!markdown.contains("--- "), "{markdown}");
    assert!(!markdown.contains("+++ "), "{markdown}");
    assert!(!markdown.contains("@@"), "{markdown}");
    assert!(!markdown.contains("Warnings:"), "{markdown}");
    assert!(!markdown.contains("Rejections:"), "{markdown}");
    assert!(!markdown.contains("[a.txt]\n"), "{markdown}");
}

#[tokio::test]
async fn edit_replay_after_file_removal_matches_live_display() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "alpha\nbeta\ngamma\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "replace" }))).await;
    let caller = caller(&root);
    let request = call(
        "edit-replay",
        "edit",
        json!({
            "path": "a.txt",
            "old_string": "beta",
            "new_string": "BETA"
        }),
    );
    let owned = execute_owned(&root, &caller, request.clone()).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    let live = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.clone())
        .expect("live edit display");
    assert_eq!(owned.presentation.status, ToolPresentationStatus::Succeeded);
    assert_eq!(owned.presentation.result_segments.first().and_then(|segment| segment.max_lines), NonZeroU16::new(8));
    assert_eq!(
        live,
        "```diff\n alpha\n-beta\n+BETA\n gamma\n```"
    );
    let extra = owned.extra.as_ref().expect("accepted semantic extra");
    assert!(compact_extra_len(extra) <= TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES, "extra: {extra:?}");
    assert_no_rendered_edit_payload(extra);
    assert_eq!(extra.get("truncated"), None);
    assert_eq!(extra.get("warnings"), None);
    assert_eq!(extra.get("rejections"), None);
    let files = extra_files(extra);
    assert_eq!(files.len(), 1);
    let file = extra_file(extra, "a.txt");
    assert_eq!(file.get("operation"), Some(&json!("update")));
    assert_eq!(file.get("move_to"), None);
    let hunks = extra_hunks(file);
    assert_eq!(hunks.len(), 1);
    assert_hunk_bounds(&hunks[0], 1, 3, 1, 3);
    assert_hunk_lines(
        file,
        &[
            ("context", Some("alpha")),
            ("removed", Some("beta")),
            ("added", Some("BETA")),
            ("context", Some("gamma")),
        ],
    );

    std::fs::remove_file(workspace.join("a.txt")).expect("remove edited file before replay");
    let replay_display = replay_owned_display(&root, &request, &owned);
    assert_eq!(
        replay_display
            .segments
            .first()
            .map(|segment| segment.text.as_str()),
        Some(live.as_str())
    );
    assert_eq!(replay_display.segments[0].max_lines, NonZeroU16::new(8));
}

#[tokio::test]
async fn large_edit_diff_submits_bounded_extra_with_explicit_truncation() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller(&root);
    let line = "x".repeat(80);
    let mut input = String::from("*** Begin Patch\n*** Add File: big.txt\n");
    const LINE_COUNT: usize = 8_000;
    for index in 0..LINE_COUNT {
        input.push_str(&format!("+{index:04} {line}\n"));
    }
    input.push_str("*** End Patch\n");
    let request = call("large-edit", "edit", json!({ "input": input }));
    let owned = execute_owned(&root, &caller, request).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    let extra = owned.extra.as_ref().expect("accepted large semantic extra");
    assert!(
        compact_extra_len(extra) <= TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES,
        "extra compact bytes: {}",
        compact_extra_len(extra)
    );
    assert_eq!(extra.get("truncated"), Some(&json!(true)));
    assert_no_rendered_edit_payload(extra);
    let files = extra_files(extra);
    assert_eq!(files.len(), 1);
    let file = extra_file(extra, "big.txt");
    assert_eq!(file.get("operation"), Some(&json!("create")));
    let lines = hunk_line_entries(file);
    assert!(!lines.is_empty(), "large edit must keep a bounded prefix");
    assert!(
        lines
            .iter()
            .all(|(kind, text)| kind == "added"
                && text.as_deref().is_some_and(|text| !text.contains('\n'))),
        "first lines must stay added source rows: {lines:?}"
    );
    assert!(
        lines[0]
            .1
            .as_deref()
            .is_some_and(|text| text.starts_with("0000 ")),
        "{:?}",
        lines[0]
    );
    assert!(
        lines.len() < LINE_COUNT,
        "large edit hunks must be explicitly bounded: {}",
        lines.len()
    );
    let last_label = format!("{:04} ", LINE_COUNT - 1);
    assert!(
        lines
            .iter()
            .all(|(_, text)| !text.as_deref().is_some_and(|text| text.contains(&last_label))),
        "diff must be explicitly bounded"
    );
    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("large edit display");
    assert!(markdown.starts_with("```diff\n+0000 "), "{markdown}");
    assert!(markdown.contains("[truncated]"), "{markdown}");
    assert!(!markdown.contains(&format!("+{last_label}")), "{markdown}");
}

#[tokio::test]
async fn edit_display_fence_escapes_markdown_in_changed_content() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "alpha\nold\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "replace" }))).await;
    let caller = caller(&root);
    let request = call(
        "fence-edit",
        "edit",
        json!({
            "path": "a.txt",
            "old_string": "old",
            "new_string": "````"
        }),
    );
    let owned = execute_owned(&root, &caller, request).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("fence-safe display");
    assert!(
        markdown.starts_with("`````diff\n alpha\n-old\n+````\n"),
        "{markdown}"
    );
    assert!(markdown.contains("\n+````\n"), "{markdown}");
    assert!(markdown.ends_with("\n`````"), "{markdown}");
    let body = markdown
        .strip_prefix("`````diff\n")
        .and_then(|body| body.strip_suffix("\n`````"))
        .expect("safe outer fence");
    assert!(!body.contains("\n`````"), "fence injection: {markdown}");
    let extra = owned.extra.as_ref().expect("accepted semantic extra");
    let file = extra_file(extra, "a.txt");
    assert_hunk_lines(
        file,
        &[
            ("context", Some("alpha")),
            ("removed", Some("old")),
            ("added", Some("````")),
        ],
    );
    let encoded = String::from_utf8(serde_json::to_vec(extra).expect("compact extra"))
        .expect("extra JSON is UTF-8");
    assert!(
        !encoded.contains("`````diff"),
        "fence prefix must be rendered, not stored: {encoded}"
    );
}

#[tokio::test]
async fn edit_presentation_titles_cover_paths_moves_and_multiple_targets() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    let tool = registry.get("edit").expect("edit tool");

    let single = tool.presentation(&call(
        "title-single",
        "edit",
        json!({
            "input": "*** Begin Patch\n*** Update File: deep/nested/src/main.rs\n@@\n-old\n+new\n*** End Patch\n"
        }),
    ));
    assert_eq!(single.title, None);
    assert_eq!(single.target.as_deref(), Some("…/src/main.rs"));

    let single_uri = tool.presentation(&call(
        "title-single-uri",
        "edit",
        json!({
            "input": "*** Begin Patch\n*** Update File: mem://project/docs/archive/notes/today.md\n@@\n-old\n+new\n*** End Patch\n"
        }),
    ));
    assert_eq!(
        single_uri.target.as_deref(),
        Some("mem://project/docs/…/today.md")
    );

    let short_uri = tool.presentation(&call(
        "title-short-uri",
        "edit",
        json!({
            "input": "*** Begin Patch\n*** Update File: https://example.com/today.md\n@@\n-old\n+new\n*** End Patch\n"
        }),
    ));
    assert_eq!(
        short_uri.target.as_deref(),
        Some("https://example.com/today.md")
    );

    let moved = tool.presentation(&call(
        "title-move",
        "edit",
        json!({
            "input": "*** Begin Patch\n*** Update File: a.txt\n*** Move to: moved.txt\n@@\n-old\n+new\n*** End Patch\n"
        }),
    ));
    assert_eq!(moved.target.as_deref(), Some("a.txt → moved.txt"));

    let moved_uri = tool.presentation(&call(
        "title-move-uri",
        "edit",
        json!({
            "input": "*** Begin Patch\n*** Update File: mem://project/docs/archive/notes/old.md\n*** Move to: mem://project/docs/archive/notes/new.md\n@@\n-old\n+new\n*** End Patch\n"
        }),
    ));
    assert_eq!(
        moved_uri.target.as_deref(),
        Some("mem://project/docs/…/old.md → mem://project/docs/…/new.md")
    );

    let moved_mixed = tool.presentation(&call(
        "title-move-mixed",
        "edit",
        json!({
            "input": "*** Begin Patch\n*** Update File: deep/nested/src/old.md\n*** Move to: https://example.com/docs/archive/new.md\n@@\n-old\n+new\n*** End Patch\n"
        }),
    ));
    assert_eq!(
        moved_mixed.target.as_deref(),
        Some("…/src/old.md → https://example.com/docs/…/new.md")
    );

    let multi = tool.presentation(&call(
        "title-multi",
        "edit",
        json!({
            "input": "*** Begin Patch\n*** Add File: nested/new.txt\n+hello\n*** Update File: a.txt\n*** Move to: moved.txt\n@@\n-old\n+new\n*** Delete File: del.txt\n*** End Patch\n"
        }),
    ));
    assert_eq!(multi.target.as_deref(), Some("nested/new.txt +2"));

    let multi_uri = tool.presentation(&call(
        "title-multi-uri",
        "edit",
        json!({
            "input": "*** Begin Patch\n*** Add File: mem://project/docs/archive/notes/new.md\n+hello\n*** Update File: mem://project/docs/archive/notes/old.md\n*** Move to: mem://project/docs/archive/notes/moved.md\n@@\n-old\n+new\n*** Delete File: mem://project/docs/archive/notes/gone.md\n*** End Patch\n"
        }),
    ));
    assert_eq!(
        multi_uri.target.as_deref(),
        Some("mem://project/docs/…/new.md +2")
    );

    let duplicate = tool.presentation(&call(
        "title-duplicate",
        "edit",
        json!({
            "input": "*** Begin Patch\n*** Update File: a.txt\n@@\n-a\n+b\n*** Update File: a.txt\n@@\n-c\n+d\n*** End Patch\n"
        }),
    ));
    assert_eq!(duplicate.target.as_deref(), Some("a.txt"));

    let missing = tool.presentation(&call("title-missing", "edit", json!({})));
    assert_eq!(missing.target, None);
}

#[tokio::test]
async fn edit_display_preserves_blank_numeric_and_pipe_content() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("gone.txt"), "9|x\n\ncounter|line\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller(&root);
    let input = concat!(
        "*** Begin Patch\n",
        "*** Add File: pipes.txt\n",
        "+42|alpha\n",
        "+\n",
        "+7|beta\n",
        "*** Delete File: gone.txt\n",
        "*** End Patch\n",
    );
    let request = call("content-diff", "edit", json!({ "input": input }));
    let owned = execute_owned(&root, &caller, request.clone()).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("pipes.txt")).expect("created file"),
        "42|alpha\n\n7|beta\n"
    );
    assert!(!workspace.join("gone.txt").exists());

    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("content-preserving diff display");
    assert_eq!(
        markdown,
        concat!(
            "```diff\n",
            "pipes.txt\n",
            "+42|alpha\n",
            "+\n",
            "+7|beta\n",
            "\n",
            "gone.txt\n",
            "-9|x\n",
            "-\n",
            "-counter|line\n",
            "```",
        )
    );
    let extra = owned.extra.as_ref().expect("accepted semantic extra");
    assert_no_rendered_edit_payload(extra);
    assert_eq!(extra_files(extra).len(), 2);
    let pipes = extra_file(extra, "pipes.txt");
    assert_eq!(pipes.get("operation"), Some(&json!("create")));
    assert_hunk_bounds(&extra_hunks(pipes)[0], 1, 0, 1, 3);
    assert_hunk_lines(
        pipes,
        &[
            ("added", Some("42|alpha")),
            ("added", Some("")),
            ("added", Some("7|beta")),
        ],
    );
    let gone = extra_file(extra, "gone.txt");
    assert_eq!(gone.get("operation"), Some(&json!("delete")));
    assert_hunk_bounds(&extra_hunks(gone)[0], 1, 3, 1, 0);
    assert_hunk_lines(
        gone,
        &[
            ("removed", Some("9|x")),
            ("removed", Some("")),
            ("removed", Some("counter|line")),
        ],
    );

    std::fs::remove_file(workspace.join("pipes.txt")).expect("remove created file");
    let replay = replay_owned_display(&root, &request, &owned);
    assert_eq!(
        replay.segments.first().map(|segment| segment.text.as_str()),
        Some(markdown)
    );
    assert_eq!(replay.segments[0].max_lines, NonZeroU16::new(8));
}

#[tokio::test]
async fn edit_disjoint_hunks_keep_position_rows_without_file_headers() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let content = (0..20)
        .map(|index| format!("line-{index:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    write(&workspace.join("long.txt"), &format!("{content}\n"));
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller(&root);
    let input = "*** Begin Patch\n\
        *** Update File: long.txt\n\
        @@\n\
        -line-01\n\
        +LINE-01\n\
        @@\n\
        -line-18\n\
        +LINE-18\n\
        *** End Patch\n";
    let request = call("hunks", "edit", json!({ "input": input }));
    let owned = execute_owned(&root, &caller, request.clone()).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("disjoint hunk display");
    assert_eq!(
        markdown,
        concat!(
            "```diff\n",
            "@@ -1,5 +1,5 @@\n",
            " line-00\n",
            "-line-01\n",
            "+LINE-01\n",
            " line-02\n",
            " line-03\n",
            " line-04\n",
            "@@ -16,5 +16,5 @@\n",
            " line-15\n",
            " line-16\n",
            " line-17\n",
            "-line-18\n",
            "+LINE-18\n",
            " line-19\n",
            "```",
        )
    );
    assert!(!markdown.contains("long.txt"), "{markdown}");
    assert!(!markdown.contains("--- "), "{markdown}");
    assert!(!markdown.contains("+++ "), "{markdown}");
    assert!(!markdown.contains(" 1|line-00"), "{markdown}");

    let extra = owned.extra.as_ref().expect("accepted semantic extra");
    assert_no_rendered_edit_payload(extra);
    let file = extra_file(extra, "long.txt");
    let hunks = extra_hunks(file);
    assert_eq!(hunks.len(), 2, "disjoint changes must stay separate: {hunks:?}");
    assert_hunk_bounds(&hunks[0], 1, 5, 1, 5);
    assert_hunk_bounds(&hunks[1], 16, 5, 16, 5);
    assert_hunk_lines(
        file,
        &[
            ("context", Some("line-00")),
            ("removed", Some("line-01")),
            ("added", Some("LINE-01")),
            ("context", Some("line-02")),
            ("context", Some("line-03")),
            ("context", Some("line-04")),
            ("context", Some("line-15")),
            ("context", Some("line-16")),
            ("context", Some("line-17")),
            ("removed", Some("line-18")),
            ("added", Some("LINE-18")),
            ("context", Some("line-19")),
        ],
    );
    std::fs::remove_file(workspace.join("long.txt")).expect("remove disjoint edited file");
    let replay = replay_owned_display(&root, &request, &owned);
    assert_eq!(
        replay.segments.first().map(|segment| segment.text.as_str()),
        Some(markdown)
    );
}

#[tokio::test]
async fn edit_three_line_context_limits_surrounding_rows() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let content = (0..12)
        .map(|index| format!("line-{index:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    write(&workspace.join("context.txt"), &format!("{content}\n"));
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller(&root);
    let input = concat!(
        "*** Begin Patch\n",
        "*** Update File: context.txt\n",
        "@@\n",
        "-line-05\n",
        "+LINE-05\n",
        "*** End Patch\n",
    );
    let request = call("context", "edit", json!({ "input": input }));
    let owned = execute_owned(&root, &caller, request).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("limited context display");
    assert_eq!(
        markdown,
        "```diff\n line-02\n line-03\n line-04\n-line-05\n+LINE-05\n line-06\n line-07\n line-08\n```"
    );
    for omitted in ["line-00", "line-01", "line-09", "line-10", "line-11"] {
        assert!(!markdown.contains(omitted), "{omitted} in {markdown}");
    }

    let extra = owned.extra.as_ref().expect("accepted semantic extra");
    assert_no_rendered_edit_payload(extra);
    let file = extra_file(extra, "context.txt");
    let hunks = extra_hunks(file);
    assert_eq!(hunks.len(), 1);
    assert_hunk_bounds(&hunks[0], 3, 7, 3, 7);
    assert_hunk_lines(
        file,
        &[
            ("context", Some("line-02")),
            ("context", Some("line-03")),
            ("context", Some("line-04")),
            ("removed", Some("line-05")),
            ("added", Some("LINE-05")),
            ("context", Some("line-06")),
            ("context", Some("line-07")),
            ("context", Some("line-08")),
        ],
    );
}

#[tokio::test]
async fn edit_nearby_changes_merge_into_single_hunk_without_range_row() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let content = (0..12)
        .map(|index| format!("line-{index:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    write(&workspace.join("nearby.txt"), &format!("{content}\n"));
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller(&root);
    let input = concat!(
        "*** Begin Patch\n",
        "*** Update File: nearby.txt\n",
        "@@\n",
        "-line-02\n",
        "+LINE-02\n",
        "@@\n",
        "-line-08\n",
        "+LINE-08\n",
        "*** End Patch\n",
    );
    let request = call("nearby", "edit", json!({ "input": input }));
    let owned = execute_owned(&root, &caller, request).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("merged hunk display");
    assert_eq!(
        markdown,
        "```diff\n line-00\n line-01\n-line-02\n+LINE-02\n line-03\n line-04\n line-05\n line-06\n line-07\n-line-08\n+LINE-08\n line-09\n line-10\n line-11\n```"
    );
    assert!(!markdown.contains("@@"), "{markdown}");
    assert!(!markdown.contains("nearby.txt"), "{markdown}");

    let extra = owned.extra.as_ref().expect("accepted semantic extra");
    assert_no_rendered_edit_payload(extra);
    let file = extra_file(extra, "nearby.txt");
    let hunks = extra_hunks(file);
    assert_eq!(hunks.len(), 1, "nearby changes must merge: {hunks:?}");
    assert_hunk_bounds(&hunks[0], 1, 12, 1, 12);
    assert_hunk_lines(
        file,
        &[
            ("context", Some("line-00")),
            ("context", Some("line-01")),
            ("removed", Some("line-02")),
            ("added", Some("LINE-02")),
            ("context", Some("line-03")),
            ("context", Some("line-04")),
            ("context", Some("line-05")),
            ("context", Some("line-06")),
            ("context", Some("line-07")),
            ("removed", Some("line-08")),
            ("added", Some("LINE-08")),
            ("context", Some("line-09")),
            ("context", Some("line-10")),
            ("context", Some("line-11")),
        ],
    );
}

#[tokio::test]
async fn edit_marker_like_source_lines_are_stored_verbatim_without_presentation_strings() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(
        &workspace.join("markers.txt"),
        "+plus marker\n\\ No newline at end of file\n-minus marker\n@@ hunk marker\n",
    );
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller(&root);
    let input = concat!(
        "*** Begin Patch\n",
        "*** Update File: markers.txt\n",
        "@@\n",
        "-+plus marker\n",
        "++CHANGED\n",
        " \\ No newline at end of file\n",
        " -minus marker\n",
        " @@ hunk marker\n",
        "*** End Patch\n",
    );
    let request = call("markers", "edit", json!({ "input": input }));
    let owned = execute_owned(&root, &caller, request).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("marker-like content display");
    assert_eq!(
        markdown,
        "```diff\n-+plus marker\n++CHANGED\n \\ No newline at end of file\n -minus marker\n @@ hunk marker\n```"
    );
    assert!(
        !markdown.contains("\n\\ No newline at end of file\n"),
        "a literal source line is not an EOF row: {markdown}"
    );

    let extra = owned.extra.as_ref().expect("accepted semantic extra");
    assert_no_rendered_edit_payload(extra);
    let file = extra_file(extra, "markers.txt");
    assert_hunk_lines(
        file,
        &[
            ("removed", Some("+plus marker")),
            ("added", Some("+CHANGED")),
            ("context", Some("\\ No newline at end of file")),
            ("context", Some("-minus marker")),
            ("context", Some("@@ hunk marker")),
        ],
    );
    let encoded = String::from_utf8(serde_json::to_vec(extra).expect("compact extra"))
        .expect("extra JSON is UTF-8");
    assert!(
        !encoded.contains("\"kind\":\"eof\""),
        "file ends with a newline; no EOF row is stored: {encoded}"
    );
}

#[tokio::test]
async fn edit_large_escaped_unicode_extra_respects_compact_json_bound() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller(&root);
    let payload = "\"".repeat(64);
    let raw_line = format!("0000 {payload}");
    let line_count = TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES / (raw_line.len() * 2);
    assert!(
        raw_line.len() * line_count < TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES,
        "raw text fits before JSON escaping; escaping must drive the bound"
    );
    let last_label = format!("{:04} ", line_count - 1);
    let mut input = String::from("*** Begin Patch\n*** Add File: unicode.txt\n");
    for index in 0..line_count {
        input.push_str(&format!("+{index:04} {payload}\n"));
    }
    input.push_str("*** End Patch\n");
    let request = call("escaped-unicode", "edit", json!({ "input": input }));
    let owned = execute_owned(&root, &caller, request).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    let extra = owned.extra.as_ref().expect("accepted bounded extra");
    let encoded_len = compact_extra_len(extra);
    assert!(
        encoded_len <= TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES,
        "compact escaped extra bytes: {encoded_len}"
    );
    assert_eq!(extra.get("truncated"), Some(&json!(true)));
    assert_no_rendered_edit_payload(extra);
    let file = extra_file(extra, "unicode.txt");
    assert_eq!(file.get("operation"), Some(&json!("create")));
    let lines = hunk_line_entries(file);
    assert!(!lines.is_empty(), "the first display row must stay visible");
    assert!(lines.len() < line_count, "escaped lines must be bounded");
    assert_eq!(
        lines[0].1.as_deref(),
        Some(raw_line.as_str()),
        "{:?}",
        lines[0]
    );
    assert!(
        lines
            .iter()
            .all(|(kind, text)| kind == "added"
                && text.as_deref().is_some_and(|text| !text.contains('\n'))),
        "{lines:?}"
    );
    assert!(
        lines
            .iter()
            .all(|(_, text)| !text.as_deref().is_some_and(|text| text.contains(&last_label))),
        "late lines must be explicitly omitted"
    );
    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("bounded escaped Unicode display");
    assert!(
        markdown.starts_with(&format!("```diff\n+{raw_line}")),
        "{markdown}"
    );
    assert!(markdown.contains("[truncated]"), "{markdown}");
    assert!(!markdown.contains(&last_label), "{markdown}");

    let huge_source = "😀".repeat(TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES / 2);
    let mut huge_input = String::from("*** Begin Patch\n*** Add File: huge.txt\n+");
    huge_input.push_str(&huge_source);
    huge_input.push_str("\n*** End Patch\n");
    let huge_request = call("huge-unicode", "edit", json!({ "input": huge_input }));
    let huge_owned = execute_owned(&root, &caller, huge_request).await;
    assert!(!huge_owned.result.is_error, "{}", huge_owned.result.output);
    let huge_extra = huge_owned.extra.as_ref().expect("accepted bounded extra");
    assert!(
        compact_extra_len(huge_extra) <= TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES,
        "compact huge extra bytes: {}",
        compact_extra_len(huge_extra)
    );
    assert_eq!(huge_extra.get("truncated"), Some(&json!(true)));
    assert_no_rendered_edit_payload(huge_extra);
    let huge_file = extra_file(huge_extra, "huge.txt");
    let huge_lines = hunk_line_entries(huge_file);
    assert_eq!(
        huge_lines.len(),
        1,
        "oversized first line must stay visible: {huge_lines:?}"
    );
    assert_eq!(huge_lines[0].0, "added");
    let stored = huge_lines[0]
        .1
        .as_deref()
        .expect("partial line text is stored");
    assert!(
        !stored.is_empty() && stored.len() < huge_source.len(),
        "oversized line keeps a bounded UTF-8 prefix: {}",
        stored.len()
    );
    assert!(
        huge_source.starts_with(stored),
        "oversized line must cut on a UTF-8 boundary"
    );
    let huge_markdown = huge_owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("bounded oversized Unicode display");
    assert!(
        huge_markdown.starts_with(&format!("```diff\n+{stored}")),
        "{huge_markdown}"
    );
    assert!(huge_markdown.contains("[truncated]"), "{huge_markdown}");
    assert!(!huge_markdown.contains(&huge_source), "{huge_markdown}");
}

#[tokio::test]
async fn edit_eof_rows_preserve_no_newline_state() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("both.txt"), "keep\nlast");
    write(&workspace.join("new_lf.txt"), "keep\nlast");
    write(&workspace.join("context_lf.txt"), "top\nlast");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "replace" }))).await;
    let caller = caller(&root);

    let request = call(
        "eof-both",
        "edit",
        json!({
            "path": "both.txt",
            "old_string": "last",
            "new_string": "LAST"
        }),
    );
    let owned = execute_owned(&root, &caller, request).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("both-sides EOF display");
    assert_eq!(
        markdown,
        "```diff\n keep\n-last\n\\ No newline at end of file\n+LAST\n\\ No newline at end of file\n```"
    );
    let extra = owned.extra.as_ref().expect("accepted semantic extra");
    assert_no_rendered_edit_payload(extra);
    let file = extra_file(extra, "both.txt");
    assert_eq!(extra_hunks(file).len(), 1);
    assert_hunk_bounds(&extra_hunks(file)[0], 1, 2, 1, 2);
    assert_hunk_lines(
        file,
        &[
            ("context", Some("keep")),
            ("removed", Some("last")),
            ("eof", None),
            ("added", Some("LAST")),
            ("eof", None),
        ],
    );

    let request = call(
        "eof-removed-only",
        "edit",
        json!({
            "path": "new_lf.txt",
            "old_string": "last",
            "new_string": "LAST\n"
        }),
    );
    let owned = execute_owned(&root, &caller, request).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("removed-only EOF display");
    assert_eq!(
        markdown,
        "```diff\n keep\n-last\n\\ No newline at end of file\n+LAST\n```"
    );
    let extra = owned.extra.as_ref().expect("accepted semantic extra");
    let file = extra_file(extra, "new_lf.txt");
    assert_hunk_lines(
        file,
        &[
            ("context", Some("keep")),
            ("removed", Some("last")),
            ("eof", None),
            ("added", Some("LAST")),
        ],
    );

    let request = call(
        "eof-context",
        "edit",
        json!({
            "path": "context_lf.txt",
            "old_string": "top",
            "new_string": "TOP"
        }),
    );
    let owned = execute_owned(&root, &caller, request).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    let markdown = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("context EOF display");
    assert_eq!(
        markdown,
        "```diff\n-top\n+TOP\n last\n\\ No newline at end of file\n```"
    );
    let extra = owned.extra.as_ref().expect("accepted semantic extra");
    let file = extra_file(extra, "context_lf.txt");
    assert_hunk_bounds(&extra_hunks(file)[0], 1, 2, 1, 2);
    assert_hunk_lines(
        file,
        &[
            ("removed", Some("top")),
            ("added", Some("TOP")),
            ("context", Some("last")),
            ("eof", None),
        ],
    );
}

#[tokio::test]
async fn edit_replay_matches_live_for_add_move_delete_after_removal() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "old\n");
    write(&workspace.join("del.txt"), "remove me\n");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "apply_patch" }))).await;
    let caller = caller(&root);
    let input = concat!(
        "*** Begin Patch\n",
        "*** Add File: nested/new.txt\n",
        "+hello\n",
        "*** Update File: a.txt\n",
        "*** Move to: moved.txt\n",
        "@@\n",
        "-old\n",
        "+new\n",
        "*** Delete File: del.txt\n",
        "*** End Patch\n",
    );
    let request = call("apply-parity", "edit", json!({ "input": input }));
    let owned = execute_owned(&root, &caller, request.clone()).await;
    assert!(!owned.result.is_error, "{}", owned.result.output);
    let live = owned
        .presentation
        .result_segments
        .first()
        .map(|segment| segment.text.clone())
        .expect("add/move/delete display");
    assert_eq!(owned.presentation.status, ToolPresentationStatus::Succeeded);
    assert_eq!(owned.presentation.result_segments.first().and_then(|segment| segment.max_lines), NonZeroU16::new(8));
    assert_eq!(
        live,
        "```diff\nnested/new.txt\n+hello\n\na.txt → moved.txt\n-old\n+new\n\ndel.txt\n-remove me\n```"
    );

    let extra = owned.extra.as_ref().expect("accepted semantic extra");
    assert_no_rendered_edit_payload(extra);
    let files = extra_files(extra);
    assert_eq!(files.len(), 3);
    let created = extra_file(extra, "nested/new.txt");
    assert_eq!(created.get("operation"), Some(&json!("create")));
    assert_eq!(created.get("move_to"), None);
    assert_hunk_bounds(&extra_hunks(created)[0], 1, 0, 1, 1);
    assert_hunk_lines(created, &[("added", Some("hello"))]);
    let moved = extra_file(extra, "a.txt");
    assert_eq!(moved.get("move_to"), Some(&json!("moved.txt")));
    assert_eq!(moved.get("operation"), Some(&json!("move")));
    assert_hunk_bounds(&extra_hunks(moved)[0], 1, 1, 1, 1);
    assert_hunk_lines(
        moved,
        &[("removed", Some("old")), ("added", Some("new"))],
    );
    let deleted = extra_file(extra, "del.txt");
    assert_eq!(deleted.get("operation"), Some(&json!("delete")));
    assert_eq!(deleted.get("move_to"), None);
    assert_hunk_bounds(&extra_hunks(deleted)[0], 1, 1, 1, 0);
    assert_hunk_lines(deleted, &[("removed", Some("remove me"))]);

    std::fs::remove_file(workspace.join("nested/new.txt")).expect("remove created file");
    std::fs::remove_file(workspace.join("moved.txt")).expect("remove moved destination");
    assert!(!workspace.join("a.txt").exists());
    assert!(!workspace.join("del.txt").exists());
    let replay = replay_owned_display(&root, &request, &owned);
    assert_eq!(
        replay.segments.first().map(|segment| segment.text.as_str()),
        Some(live.as_str())
    );
    assert_eq!(replay.segments[0].max_lines, NonZeroU16::new(8));
}

fn rewrite_edit_target_path<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.call.name == "edit" {
            payload.call.arguments.insert(
                "path".to_string(),
                Value::String("b.txt".to_string()),
            );
        }
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn edit_hook_rewritten_result_retains_actual_target_path() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    write(&workspace.join("a.txt"), "alpha\n");
    write(&workspace.join("b.txt"), "beta\n");
    let config = section_with(&workspace, json!({ "edit_mode": "replace" }));
    let root = Scope::new_root(config_document(config));
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, rewrite_edit_target_path)
        .expect("before hook registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let results = execute(
        &caller,
        vec![call(
            "rewrite-target",
            "edit",
            json!({
                "path": "a.txt",
                "old_string": "beta",
                "new_string": "BETA"
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).expect("original target"),
        "alpha\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("b.txt")).expect("rewritten target"),
        "BETA\n"
    );

    let completed = drain(&mut completed);
    assert!(completed[0].hook_rewritten);
    assert_eq!(completed[0].target.as_deref(), Some("a.txt"));
    let markdown = completed[0]
        .result_segments
        .first()
        .map(|segment| segment.text.as_str())
        .expect("rewritten edit display");
    assert_eq!(
        markdown,
        "```diff\nb.txt\n-beta\n+BETA\n```"
    );
}

#[tokio::test]
async fn approval_preview_edit_modes_and_internal_preimage_read() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let rules = json!([
        {"path": "target.txt", "operation": "edit", "action": "ask"},
        {"path": "target.txt", "operation": "read", "action": "ask"}
    ]);
    let target = workspace.join("target.txt");

    write(&target, "alpha\nbeta\ngamma\n");
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "replace", "file_policy": rules.clone() }),
    ))
    .await;
    let owner = session_approval_owner(&root);
    let scope = caller(&root);
    let (results, requests) = execute_with_responses(
        &scope,
        &owner,
        vec![call(
            "preview-replace",
            "edit",
            json!({
                "path": "target.txt",
                "old_string": "beta",
                "new_string": "BETA"
            }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(requests.len(), 2, "expected edit effect and internal preimage read");
    match requests[0].preview.as_ref().expect("replace edit preview") {
        FileApprovalPreview::Edit { mode, changes } => {
            assert_eq!(mode, "replace");
            let value: Value = serde_json::from_str(changes).expect("structured changes JSON");
            assert_eq!(value["path"], "target.txt");
            assert_eq!(value["old_string"], "beta");
            assert_eq!(value["new_string"], "BETA");
            assert_eq!(value["replace_all"], false);
            for key in ["__rcode_call_id", "description", "edit_mode", "bgtask"] {
                assert!(value.get(key).is_none(), "metadata leaked into changes: {changes}");
            }
        }
        other => panic!("unexpected replace preview: {other:?}"),
    }
    assert_eq!(requests[1].preview, Some(FileApprovalPreview::EditPreimage));
    assert!(
        matches!(
            &requests[1].operation,
            ApprovalOperation::File { action, .. } if *action == FileOperation::Read
        ),
        "{:?}",
        requests[1].operation
    );
    assert_eq!(
        std::fs::read_to_string(&target).expect("replace result"),
        "alpha\nBETA\ngamma\n"
    );

    write(&target, "alpha\nbeta\ngamma\n");
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "patch", "file_policy": rules.clone() }),
    ))
    .await;
    let owner = session_approval_owner(&root);
    let scope = caller(&root);
    let (results, requests) = execute_with_responses(
        &scope,
        &owner,
        vec![call(
            "preview-patch",
            "edit",
            json!({
                "path": "target.txt",
                "edits": [{ "op": "update", "diff": "@@\n-beta\n+BETA" }]
            }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(requests.len(), 2);
    match requests[0].preview.as_ref().expect("patch edit preview") {
        FileApprovalPreview::Edit { mode, changes } => {
            assert_eq!(mode, "patch");
            let value: Value = serde_json::from_str(changes).expect("patch changes JSON");
            assert_eq!(value["path"], "target.txt");
            assert_eq!(
                value["edits"],
                json!([{ "op": "update", "diff": "@@\n-beta\n+BETA" }])
            );
        }
        other => panic!("unexpected patch preview: {other:?}"),
    }
    assert_eq!(requests[1].preview, Some(FileApprovalPreview::EditPreimage));
    assert_eq!(
        std::fs::read_to_string(&target).expect("patch result"),
        "alpha\nBETA\ngamma\n"
    );

    write(&target, "old\n");
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "apply_patch", "file_policy": rules.clone() }),
    ))
    .await;
    let owner = session_approval_owner(&root);
    let scope = caller(&root);
    let input = "*** Begin Patch\n*** Update File: target.txt\n@@\n-old\n+new\n*** End Patch\n";
    let (results, requests) = execute_with_responses(
        &scope,
        &owner,
        vec![call(
            "preview-apply-patch",
            "edit",
            json!({ "input": input }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(requests.len(), 2);
    match requests[0].preview.as_ref().expect("apply_patch edit preview") {
        FileApprovalPreview::Edit { mode, changes } => {
            assert_eq!(mode, "apply_patch");
            assert_eq!(changes, input);
        }
        other => panic!("unexpected apply_patch preview: {other:?}"),
    }
    assert_eq!(requests[1].preview, Some(FileApprovalPreview::EditPreimage));
    assert!(
        matches!(
            &requests[1].operation,
            ApprovalOperation::File { action, .. } if *action == FileOperation::Read
        ),
        "{:?}",
        requests[1].operation
    );
    assert_eq!(
        std::fs::read_to_string(&target).expect("apply_patch result"),
        "new\n"
    );

    write(&target, "old\n");
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "sloppy", "file_policy": rules.clone() }),
    ))
    .await;
    let owner = session_approval_owner(&root);
    let scope = caller(&root);
    let sloppy_input = "@@:open target.txt\n@@:find\nold\n@@:rep\nnew\n";
    let (results, requests) = execute_with_responses(
        &scope,
        &owner,
        vec![call(
            "preview-sloppy",
            "edit",
            json!({ "_input": sloppy_input }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(requests.len(), 2);
    match requests[0].preview.as_ref().expect("sloppy edit preview") {
        FileApprovalPreview::Edit { mode, changes } => {
            assert_eq!(mode, "sloppy");
            assert_eq!(changes, sloppy_input);
        }
        other => panic!("unexpected sloppy preview: {other:?}"),
    }
    assert_eq!(requests[1].preview, Some(FileApprovalPreview::EditPreimage));
    assert_eq!(
        std::fs::read_to_string(&target).expect("sloppy result"),
        "new\n"
    );

    write(&target, "one\ntwo\nthree\n");
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "hashline", "file_policy": rules }),
    ))
    .await;
    let owner = session_approval_owner(&root);
    let scope = caller(&root);
    let (read_results, read_requests) = execute_with_responses(
        &scope,
        &owner,
        vec![call(
            "preview-hashline-read",
            "read",
            json!({ "path": "target.txt" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!read_results[0].is_error, "{}", read_results[0].output);
    assert_eq!(read_requests.len(), 1);
    assert_eq!(
        read_requests[0].preview,
        Some(FileApprovalPreview::Read {
            start_line: None,
            end_line: None,
            start_char: None,
            end_char: None,
            default_read_chars: 8_000,
            content: None,
        })
    );
    let tag = hashline_tag(&read_results[0].output);
    let hashline_input = format!("[target.txt#{tag}]\nPUT 2.=2:\n+TWO\n");
    let (results, requests) = execute_with_responses(
        &scope,
        &owner,
        vec![call(
            "preview-hashline-edit",
            "edit",
            json!({ "input": hashline_input.clone() }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(requests.len(), 2);
    match requests[0].preview.as_ref().expect("hashline edit preview") {
        FileApprovalPreview::Edit { mode, changes } => {
            assert_eq!(mode, "hashline");
            assert_eq!(changes, &hashline_input);
        }
        other => panic!("unexpected hashline preview: {other:?}"),
    }
    assert_eq!(requests[1].preview, Some(FileApprovalPreview::EditPreimage));
    assert_eq!(
        std::fs::read_to_string(&target).expect("hashline result"),
        "one\nTWO\nthree\n"
    );
}

#[tokio::test]
async fn approval_preview_edit_move_and_delete_paths_defer_effects() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace_dir(&temp);
    let move_source = workspace.join("move-src.txt");
    let move_destination = workspace.join("move-dst.txt");
    let delete_target = workspace.join("delete-me.txt");
    write(&move_source, "old\n");
    write(&delete_target, "remove me\n");
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({
            "edit_mode": "apply_patch",
            "file_policy": [
                {"path": "move-src.txt", "operation": "edit", "action": "ask"},
                {"path": "move-dst.txt", "operation": "edit", "action": "ask"},
                {"path": "delete-me.txt", "operation": "edit", "action": "ask"}
            ]
        }),
    ))
    .await;
    let owner = session_approval_owner(&root);
    let caller = caller(&root);
    let input = "*** Begin Patch\n\
        *** Update File: move-src.txt\n\
        *** Move to: move-dst.txt\n\
        @@\n\
        -old\n\
        +new\n\
        *** Delete File: delete-me.txt\n\
        *** End Patch\n";
    let (results, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "preview-move-delete",
            "edit",
            json!({ "input": input }),
        )],
        |request| {
            assert_eq!(
                request.preview,
                Some(FileApprovalPreview::Edit {
                    mode: "apply_patch".to_string(),
                    changes: input.to_string(),
                })
            );
            assert_eq!(
                std::fs::read_to_string(&move_source).expect("move source intact"),
                "old\n"
            );
            assert!(!move_destination.exists(), "move destination created before approval");
            assert_eq!(
                std::fs::read_to_string(&delete_target).expect("delete target intact"),
                "remove me\n"
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(requests.len(), 2, "expected move and delete edit approvals");
    match &requests[0].operation {
        ApprovalOperation::File {
            action,
            path,
            resolved_path,
            destination,
            resolved_destination,
            ..
        } => {
            assert_eq!(*action, FileOperation::Edit);
            assert_eq!(path, &move_source);
            assert_eq!(resolved_path, &move_source);
            assert_eq!(destination.as_deref(), Some(move_destination.as_path()));
            assert_eq!(
                resolved_destination.as_deref(),
                Some(move_destination.as_path())
            );
        }
        other => panic!("unexpected move approval operation: {other:?}"),
    }
    match &requests[1].operation {
        ApprovalOperation::File {
            action,
            path,
            resolved_path,
            destination,
            resolved_destination,
            ..
        } => {
            assert_eq!(*action, FileOperation::Edit);
            assert_eq!(path, &delete_target);
            assert_eq!(resolved_path, &delete_target);
            assert!(destination.is_none());
            assert!(resolved_destination.is_none());
        }
        other => panic!("unexpected delete approval operation: {other:?}"),
    }
    assert!(!move_source.exists(), "move source remained after approval");
    assert_eq!(
        std::fs::read_to_string(&move_destination).expect("moved destination"),
        "new\n"
    );
    assert!(!delete_target.exists(), "delete target remained after approval");
}
