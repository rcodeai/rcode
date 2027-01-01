//! `TOOL-ACC-03`: read/write containment, atomic same-directory writes, traversal rejection, and
//! strict multi-level ancestry-chain/symlink boundary checks.
//!
//! CTR-INV-07: every test owns a unique `TempDir`; symlink cases are Unix-gated.

mod common;

use async_trait::async_trait;
use common::{
    call, caller, caller_with_policy, config_document, execute, init, initialized, policy,
    register_tool, section, section_with, workspace_policy, EchoTool, PinnedRun,
};
use rcode_core::{
    BoxFuture, CoreError, CoreResult, EventReceiver, HookOutcome, Scope, ScopeFilter, StateKey,
};
use rcode_protocol::{
    hooks, topics, AgentId, ApprovalBroker, ApprovalOperation, ApprovalOwner, ApprovalRequest,
    DialogMessage, FileAction, FileApprovalPreview, FileOperation, FilePolicy, FileRule, ParamType, SessionId,
    ToolCallRequest, ToolCallResult, ToolErrorHookPayload, ToolExecuteHookPayload,
    ToolPresentation, ToolPresentationOwner, ToolPresentationStatus, ToolRegistry,
    ToolResultDisplay, TurnId, VirtualFileChange, VirtualFileCommit, VirtualFileCommitResult,
    VirtualFileExpected, VirtualFileProvider, VirtualFileRegistry, VirtualFileRequest,
    VirtualFileSnapshot, VirtualFileVersion, WorkspacePolicy,
};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

const POLICY_ERRORS: StateKey<Vec<String>> = StateKey::new("test.policy.errors");

#[derive(Default)]
struct TitleFileProvider(Mutex<HashMap<String, (String, u64)>>);

fn title_provider_conflict() -> CoreError {
    CoreError::External {
        extension: "title_test".to_string(),
        message: "version conflict".to_string(),
    }
}

#[async_trait]
impl VirtualFileProvider for TitleFileProvider {
    async fn read(&self, _scope: &Scope, request: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> {
        let files = self.0.lock().expect("title provider lock");
        Ok(files.get(&request.path).map(|(text, version)| VirtualFileSnapshot {
            text: text.clone(),
            version: VirtualFileVersion(version.to_string()),
            feedback: None,
        }))
    }

    async fn commit(
        &self,
        _scope: &Scope,
        request: &VirtualFileRequest,
        commit: VirtualFileCommit,
    ) -> CoreResult<VirtualFileCommitResult> {
        let mut files = self.0.lock().expect("title provider lock");
        match &commit.expected {
            VirtualFileExpected::Missing => {
                if files.contains_key(&request.path) {
                    return Err(title_provider_conflict());
                }
            }
            VirtualFileExpected::Version(version) => {
                if files
                    .get(&request.path)
                    .map(|(_, current)| current.to_string())
                    != Some(version.0.clone())
                {
                    return Err(title_provider_conflict());
                }
            }
        }
        if let VirtualFileChange::Move { destination, destination_expected, .. } = &commit.change {
            match destination_expected {
                VirtualFileExpected::Missing => {
                    if files.contains_key(destination) {
                        return Err(title_provider_conflict());
                    }
                }
                VirtualFileExpected::Version(version) => {
                    if files
                        .get(destination)
                        .map(|(_, current)| current.to_string())
                        != Some(version.0.clone())
                    {
                        return Err(title_provider_conflict());
                    }
                }
            }
        }
        let next = files.get(&request.path).map_or(1, |(_, version)| version + 1);
        let version = match commit.change {
            VirtualFileChange::Put { text } => {
                files.insert(request.path.clone(), (text, next));
                Some(VirtualFileVersion(next.to_string()))
            }
            VirtualFileChange::Delete => {
                files.remove(&request.path);
                None
            }
            VirtualFileChange::Move { destination, text, .. } => {
                files.remove(&request.path);
                files.insert(destination, (text, next));
                Some(VirtualFileVersion(next.to_string()))
            }
        };
        Ok(VirtualFileCommitResult {
            version,
            actual_text: None,
            content_withheld: false,
            feedback: None,
        })
    }
}

fn record_policy_error<'a>(
    scope: &'a Scope,
    payload: &'a mut ToolErrorHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let _ = scope.update_local(&POLICY_ERRORS, |errors| errors.push(payload.error.clone()));
        Ok(HookOutcome::Continue)
    })
}

fn write(path: &Path, contents: &str) {
    std::fs::write(path, contents).expect("write fixture file");
}

fn directory_names(directory: &Path) -> Vec<String> {
    let mut names = std::fs::read_dir(directory)
        .expect("read fixture directory")
        .map(|entry| {
            entry
                .expect("directory entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect::<Vec<_>>();
    names.sort();
    names
}

fn path_display(parts: &[&str]) -> String {
    let mut output = String::new();
    for (index, part) in parts.iter().enumerate() {
        if index > 0 {
            output.push(std::path::MAIN_SEPARATOR);
        }
        output.push_str(part);
    }
    output
}

fn elided_display(parts: &[&str]) -> String {
    format!("…{}{}", std::path::MAIN_SEPARATOR, path_display(parts))
}

#[cfg(unix)]
fn symlink(target: &Path, link: &Path) {
    std::os::unix::fs::symlink(target, link).expect("create symlink");
}

#[tokio::test]
async fn write_then_read_inside_workspace() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller(&root);

    let written = execute(
        &caller,
        vec![call(
            "1",
            "write",
            json!({ "path": "notes/a.txt", "content": "hello" }),
        )],
    )
    .await;
    assert!(!written[0].is_error, "{}", written[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("notes/a.txt")).expect("written file"),
        "hello"
    );
    assert_eq!(directory_names(&workspace.join("notes")), vec!["a.txt"]);

    let read = execute(
        &caller,
        vec![call("2", "read", json!({ "path": "notes/a.txt" }))],
    )
    .await;
    assert!(!read[0].is_error, "{}", read[0].output);
    assert_eq!(read[0].output, "hello");

    let overwritten = execute(
        &caller,
        vec![call(
            "3",
            "write",
            json!({ "path": "notes/a.txt", "content": "second\nline" }),
        )],
    )
    .await;
    assert!(!overwritten[0].is_error, "{}", overwritten[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("notes/a.txt")).expect("overwritten file"),
        "second\nline"
    );
    assert_eq!(directory_names(&workspace.join("notes")), vec!["a.txt"]);

    let refused = execute(
        &caller,
        vec![call(
            "4",
            "write",
            json!({
                "path": "missing/deep/file.txt",
                "content": "nope",
                "create_parents": false
            }),
        )],
    )
    .await;
    assert!(refused[0].is_error);
    assert!(!workspace.join("missing").exists());
}
#[tokio::test]
async fn write_omitted_default_matches_explicit_create_parents() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller(&root);

    let definition = common::registry(&root)
        .get("write")
        .expect("write tool")
        .definition();
    let create_parents = definition
        .parameters
        .iter()
        .find(|parameter| parameter.name == "create_parents")
        .expect("create_parents parameter");
    assert!(!create_parents.required);
    assert_eq!(create_parents.param_type, ParamType::Boolean);
    assert_eq!(create_parents.default, Some(json!(true)));
    assert!(definition.raw_json_schema.is_none());

    let omitted = execute(
        &caller,
        vec![call(
            "omitted-default",
            "write",
            json!({ "path": "omitted/nested.txt", "content": "same" }),
        )],
    )
    .await;
    let explicit = execute(
        &caller,
        vec![call(
            "explicit-default",
            "write",
            json!({
                "path": "explicit/nested.txt",
                "content": "same",
                "create_parents": true
            }),
        )],
    )
    .await;

    assert!(!omitted[0].is_error, "{}", omitted[0].output);
    assert!(!explicit[0].is_error, "{}", explicit[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("omitted/nested.txt")).expect("omitted write"),
        std::fs::read_to_string(workspace.join("explicit/nested.txt")).expect("explicit write")
    );
}

#[tokio::test]
async fn read_output_is_capped_and_flagged() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    write(&workspace.join("big.txt"), &"a".repeat(300));

    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller_with_policy(
        &root,
        policy(Vec::new(), workspace.clone(), 5_000, 16),
    );

    let results = execute(
        &caller,
        vec![call("1", "read", json!({ "path": "big.txt" }))],
    )
    .await;

    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].truncated);
    assert_eq!(results[0].output.len(), 16);
    assert_eq!(results[0].output, "a".repeat(16));
}

#[tokio::test]
async fn rejects_traversal_and_absolute_escapes() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    write(&temp.path().join("secret.txt"), "secret");

    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller(&root);

    let relative = execute(
        &caller,
        vec![call("1", "read", json!({ "path": "../secret.txt" }))],
    )
    .await;
    assert!(relative[0].is_error);

    let absolute = execute(
        &caller,
        vec![call(
            "2",
            "read",
            json!({ "path": temp.path().join("secret.txt").to_string_lossy() }),
        )],
    )
    .await;
    assert!(absolute[0].is_error);

    let write_escape = execute(
        &caller,
        vec![call(
            "3",
            "write",
            json!({ "path": "../escape.txt", "content": "escaped" }),
        )],
    )
    .await;
    assert!(write_escape[0].is_error);
    assert!(!temp.path().join("escape.txt").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_symlink_escapes_for_reads_and_writes() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    let outside = temp.path().join("outside");
    std::fs::create_dir(&workspace).expect("workspace dir");
    std::fs::create_dir(&outside).expect("outside dir");
    write(&outside.join("secret.txt"), "secret");
    symlink(&outside, &workspace.join("link"));

    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller(&root);

    let read = execute(
        &caller,
        vec![call("1", "read", json!({ "path": "link/secret.txt" }))],
    )
    .await;
    assert!(read[0].is_error);

    let write_escape = execute(
        &caller,
        vec![call(
            "2",
            "write",
            json!({ "path": "link/new.txt", "content": "escaped" }),
        )],
    )
    .await;
    assert!(write_escape[0].is_error);
    assert!(!outside.join("new.txt").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn ancestry_chain_accepts_contained_symlink_and_rejects_escapes() {
    let temp = TempDir::new().expect("temp dir");
    let base = temp.path().join("base");
    std::fs::create_dir(&base).expect("base workspace");

    let outer = temp.path().join("outer");
    let mid = outer.join("mid");
    let inner = mid.join("inner");
    let sub = inner.join("sub");
    let other = outer.join("other");
    let outside = temp.path().join("outside");
    for directory in [&outer, &mid, &inner, &sub, &other, &outside] {
        std::fs::create_dir_all(directory).expect("fixture directory");
    }
    write(&sub.join("file.txt"), "inside");
    symlink(&inner, &mid.join("link"));
    symlink(&outside, &mid.join("escape"));
    symlink(&other, &mid.join("jump"));

    let deep = mid.join("deep");
    let adjacent = mid.join("adjacent");
    std::fs::create_dir_all(&deep).expect("deep dir");
    std::fs::create_dir_all(&adjacent).expect("adjacent dir");
    symlink(&adjacent, &deep.join("side"));

    let (root, _extension) = initialized(section(&base)).await;
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("echo tool");
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, record_policy_error)
        .expect("policy error hook");

    // A boundary symlink whose canonical target stays inside its canonical parent is accepted.
    let accepted = caller_with_policy(
        &root,
        policy(
            vec![outer.clone(), mid.clone()],
            mid.join("link").join("sub"),
            5_000,
            4_096,
        ),
    );
    let results = execute(&accepted, vec![call("1", "echo", json!({ "tag": "ok" }))]).await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);
    let read = execute(
        &accepted,
        vec![call(
            "2",
            "read",
            json!({ "path": mid.join("link").join("sub").join("file.txt").to_string_lossy() }),
        )],
    )
    .await;
    assert!(!read[0].is_error, "{}", read[0].output);
    assert_eq!(read[0].output, "inside");

    // Resolving outside the immediate parent is rejected even while remaining under `outer`.
    let escaped_parent = caller_with_policy(
        &root,
        policy(
            vec![outer.clone(), mid.clone()],
            mid.join("jump"),
            5_000,
            4_096,
        ),
    );
    escaped_parent.set_local(&POLICY_ERRORS, Vec::new());
    let results = execute(
        &escaped_parent,
        vec![call("3", "echo", json!({ "tag": "rejected" }))],
    )
    .await;
    assert!(results[0].is_error);
    assert!(results[0].output.contains("workspace policy violation"));
    let recorded = escaped_parent
        .get_local(&POLICY_ERRORS)
        .expect("policy error state type")
        .expect("policy error state");
    assert_eq!(recorded.len(), 1);
    assert!(recorded[0].contains("workspace policy violation"));
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);

    // Resolving outside the outer root is rejected as well.
    let escaped_outer = caller_with_policy(
        &root,
        policy(
            vec![outer.clone(), mid.clone()],
            mid.join("escape"),
            5_000,
            4_096,
        ),
    );
    let results = execute(
        &escaped_outer,
        vec![call("4", "echo", json!({ "tag": "rejected" }))],
    )
    .await;
    assert!(results[0].is_error);
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);

    // A deeper link can escape an intermediate parent even though the session root is the same.
    let escaped_deep = caller_with_policy(
        &root,
        policy(
            vec![outer.clone(), mid.clone(), deep.clone()],
            deep.join("side"),
            5_000,
            4_096,
        ),
    );
    let results = execute(
        &escaped_deep,
        vec![call("5", "echo", json!({ "tag": "rejected" }))],
    )
    .await;
    assert!(results[0].is_error);
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);

    // Built-in tools re-check independently of the executor.
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    let read = registry.get("read").expect("read tool");
    let direct = read
        .execute(
            &escaped_deep,
            &common::workspace_policy(&escaped_deep),
            json!({ "path": outer.join("other").join("missing.txt").to_string_lossy() })
                .as_object()
                .cloned()
                .unwrap_or_default(),
        )
        .await;
    assert!(direct.is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn legitimate_symlink_workspace_root_is_preserved() {
    let temp = TempDir::new().expect("temp dir");
    let base = temp.path().join("base");
    let real = temp.path().join("real");
    std::fs::create_dir(&base).expect("base workspace");
    std::fs::create_dir(&real).expect("real workspace");
    write(&real.join("rooted.txt"), "rooted");
    let linked = temp.path().join("linked");
    symlink(&real, &linked);

    let (root, _extension) = initialized(section(&base)).await;
    let caller = caller_with_policy(
        &root,
        policy(Vec::new(), linked, 5_000, 4_096),
    );
    let results = execute(
        &caller,
        vec![call("1", "read", json!({ "path": "rooted.txt" }))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "rooted");
}

fn drain<T: Clone + Send + Sync + 'static>(receiver: &mut EventReceiver<T>) -> Vec<T> {
    receiver
        .drain_observer_snapshot()
        .expect("observer subscription")
        .into_iter()
        .map(|envelope| (*envelope.payload).clone())
        .collect()
}

fn rewrite_write_content<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.call.name == "write" {
            payload
                .call
                .arguments
                .insert("content".to_string(), json!("rewritten-value!"));
        }
        Ok(HookOutcome::Continue)
    })
}

fn replay_result_display(
    registry: &ToolRegistry,
    request: &ToolCallRequest,
    result: &ToolCallResult,
    hook_rewritten: bool,
) -> ToolResultDisplay {
    let session_id = SessionId::new("session-1");
    let owner = ToolPresentationOwner::new(ToolPresentation::running(
        session_id.clone(),
        AgentId::new("session-1.agent-0"),
        TurnId::new("turn-1"),
        format!("replay-{}", request.id),
        None,
        true,
        request,
    ));
    let tool = registry.get(&request.name).expect("registered replay tool");
    owner
        .handle()
        .bind_provider(Arc::clone(&tool), request.clone());
    if hook_rewritten {
        owner.handle().mark_hook_rewritten();
    }
    owner
        .finish(ToolPresentationStatus::Succeeded, Some(result))
        .expect("sealed replay snapshot");
    let mut message = DialogMessage::tool_result(result, 2);
    owner.write_metadata(&mut message);
    let messages = vec![
        DialogMessage::assistant("replay", vec![request.clone()], 1),
        message,
    ];
    let mut replay = ToolPresentation::history_results(&session_id, &messages, registry);
    replay.remove(&1).expect("replayed tool result display")
}

#[tokio::test]
async fn write_projects_original_requested_content_as_additions_only_diff() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let content = "first\n\n```third\nlast";
    let request = call(
        "write-diff",
        "write",
        json!({ "path": "notes/diff.txt", "content": content }),
    );
    let results = execute(&caller, vec![request.clone()]).await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("notes/diff.txt")).expect("written file"),
        content
    );

    let write_completed = drain(&mut completed);
    assert_eq!(write_completed.len(), 1);
    assert_eq!(write_completed[0].status, ToolPresentationStatus::Succeeded);
    assert!(!write_completed[0].hook_rewritten);
    assert_eq!(write_completed[0].result_header_suffix, None);
    assert_eq!(write_completed[0].result_segments.first().and_then(|segment| segment.max_lines), NonZeroU16::new(8));
    assert_eq!(
        write_completed[0].result_segments.first().map(|segment| segment.text.as_str()),
        Some("````diff\n+first\n+\n+```third\n+last\n````")
    );

    let empty = execute(
        &caller,
        vec![call(
            "write-empty",
            "write",
            json!({ "path": "notes/empty.txt", "content": "" }),
        )],
    )
    .await;
    assert!(!empty[0].is_error, "{}", empty[0].output);
    let empty_completed = drain(&mut completed);
    assert_eq!(empty_completed.len(), 1);
    assert_eq!(empty_completed[0].status, ToolPresentationStatus::Succeeded);
    assert!(empty_completed[0]
        .result_segments
        .iter()
        .all(|segment| segment.text.is_empty() && segment.max_lines.is_none()));
    assert_eq!(empty_completed[0].result_header_suffix, None);
    assert!(workspace.join("notes/empty.txt").is_file());

    // The live result replays through persisted presentation metadata and history projection.
    let registry = common::registry(&root);
    let replay = replay_result_display(&registry, &request, &results[0], false);
    assert_eq!(
        replay.segments.first().map(|segment| segment.text.as_str()),
        Some("````diff\n+first\n+\n+```third\n+last\n````")
    );
    assert_eq!(replay.segments[0].max_lines, NonZeroU16::new(8));
    assert_eq!(replay.header_suffix, None);
}

#[tokio::test]
async fn write_rewritten_request_is_labelled_as_original_request() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, _extension) = initialized(section(&workspace)).await;
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, rewrite_write_content)
        .expect("before_execute hook registration");
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    // Ordinary success starts directly with the diff fence; a rewritten invocation labels the
    // original requested content as such, even when a hook rewrote what was actually written.
    let request = call(
        "write-rewritten",
        "write",
        json!({ "path": "notes/rewritten.txt", "content": "original-content" }),
    );
    let results = execute(&caller, vec![request.clone()]).await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("notes/rewritten.txt")).expect("rewritten file"),
        "rewritten-value!"
    );

    let completed = drain(&mut completed);
    assert_eq!(completed.len(), 1);
    assert!(completed[0].hook_rewritten);
    assert_eq!(completed[0].title, "write");
    assert_eq!(
        completed[0].target.as_deref(),
        Some(path_display(&["notes", "rewritten.txt"]).as_str())
    );
    assert_eq!(completed[0].result_header_suffix, None);
    assert_eq!(completed[0].result_segments.first().and_then(|segment| segment.max_lines), NonZeroU16::new(8));
    assert_eq!(
        completed[0].result_segments.first().map(|segment| segment.text.as_str()),
        Some("Requested additions\n\n```diff\n+original-content\n```")
    );

    // Replay receives the persisted rewrite flag and keeps the same labelled display.
    let registry = common::registry(&root);
    let replay = replay_result_display(&registry, &request, &results[0], true);
    assert_eq!(
        replay.segments.first().map(|segment| segment.text.as_str()),
        Some("Requested additions\n\n```diff\n+original-content\n```")
    );
    assert_eq!(replay.segments[0].max_lines, NonZeroU16::new(8));
    assert_eq!(replay.header_suffix, None);

    // Legacy history without persisted rewrite provenance defaults to the ordinary layout.
    let legacy_messages = vec![
        DialogMessage::assistant("rewritten", vec![request], 1),
        DialogMessage::tool_result(&results[0], 2),
    ];
    let legacy = ToolPresentation::history_results(
        &SessionId::new("session-1"),
        &legacy_messages,
        registry.as_ref(),
    );
    assert_eq!(
        legacy
            .get(&1)
            .expect("legacy replay display")
            .segments
            .first()
            .map(|segment| segment.text.as_str()),
        Some("```diff\n+original-content\n```")
    );
}

#[tokio::test]
async fn read_suffix_distinguishes_whole_and_partial_reads() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let content = "alpha\nbeta\ngamma\n";
    write(&workspace.join("info.txt"), content);
    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let whole = execute(
        &caller,
        vec![call("whole", "read", json!({ "path": "info.txt" }))],
    )
    .await;
    assert!(!whole[0].is_error, "{}", whole[0].output);
    assert_eq!(whole[0].output, content);
    let whole_presentations = drain(&mut completed);
    assert_eq!(whole_presentations.len(), 1);
    assert_eq!(whole_presentations[0].status, ToolPresentationStatus::Succeeded);
    assert!(whole_presentations[0]
        .result_segments
        .iter()
        .all(|segment| segment.text.is_empty() && segment.max_lines.is_none()));
    assert_eq!(whole_presentations[0].result_header_suffix.as_deref(), Some("3 lines, 17 B"));

    let partial_caller = caller_with_policy(
        &root,
        policy(Vec::new(), workspace.clone(), 5_000, 8),
    );
    let mut partial_completed = partial_caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("partial presentation completed subscription");
    let partial = execute(
        &partial_caller,
        vec![call("partial", "read", json!({ "path": "info.txt" }))],
    )
    .await;
    assert!(!partial[0].is_error, "{}", partial[0].output);
    assert!(partial[0].truncated);
    assert_eq!(partial[0].output.len(), 8);
    let partial_presentations = drain(&mut partial_completed);
    assert_eq!(partial_presentations.len(), 1);
    assert_eq!(partial_presentations[0].status, ToolPresentationStatus::Succeeded);
    assert!(partial_presentations[0]
        .result_segments
        .iter()
        .all(|segment| segment.text.is_empty() && segment.max_lines.is_none()));
    assert_eq!(
        partial_presentations[0].result_header_suffix.as_deref(),
        Some("2 of 3 lines (partial), 17 B file")
    );

    // An explicit selection reports returned versus total lines without calling it truncation.
    let _ = drain(&mut completed);
    let selected = execute(
        &caller,
        vec![call(
            "selected",
            "read",
            json!({ "path": "info.txt", "start_line": 2, "end_line": 3 }),
        )],
    )
    .await;
    assert!(!selected[0].is_error, "{}", selected[0].output);
    assert!(!selected[0].truncated);
    assert_eq!(selected[0].output, "beta\ngamma\n");
    let selected_completed = drain(&mut completed);
    let selected_presentation = selected_completed
        .iter()
        .find(|presentation| presentation.call_id == "selected")
        .expect("selected read presentation");
    assert_eq!(selected_presentation.status, ToolPresentationStatus::Succeeded);
    assert_eq!(selected_presentation.title, "read");
    assert_eq!(
        selected_presentation.target.as_deref(),
        Some("info.txt:2-3")
    );
    assert_eq!(
        selected_presentation.result_header_suffix.as_deref(),
        Some("2 of 3 lines")
    );

    // Without the observed file length only the verifiable returned-line count is shown.
    let registry = common::registry(&root);
    let tool = registry.get("read").expect("read tool");
    let request = call("direct", "read", json!({ "path": "info.txt" }));
    let result = ToolCallResult {
        call_id: "direct".to_string(),
        name: "read".to_string(),
        output: "one\ntwo".to_string(),
        is_error: false,
        truncated: false,
        images: Vec::new(),
    };
    let display = tool
        .render_result(&request, &result, None, false)
        .expect("whole read display");
    assert!(display.segments.iter().all(|s| s.text.is_empty() && s.max_lines.is_none()));
    assert_eq!(display.header_suffix.as_deref(), Some("2 lines"));
    let partial_result = ToolCallResult {
        truncated: true,
        ..result
    };
    let display = tool
        .render_result(&request, &partial_result, None, false)
        .expect("partial read display");
    assert_eq!(display.header_suffix.as_deref(), Some("2 lines shown (partial)"));
}

#[tokio::test]
async fn read_suffix_replays_from_saved_observation_metadata() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    write(&workspace.join("replay.txt"), "one\ntwo\n");
    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller(&root);
    let registry = common::registry(&root);
    let tool = registry.get("read").expect("read tool");
    let request = call("read-replay", "read", json!({ "path": "replay.txt" }));
    let owner = ToolPresentationOwner::new(ToolPresentation::running(
        SessionId::new("session-1"),
        AgentId::new("session-1.agent-0"),
        TurnId::new("turn-1"),
        "read-replay-exec".to_string(),
        None,
        true,
        &request,
    ));
    owner
        .handle()
        .bind_provider(Arc::clone(&tool), request.clone());
    let workspace_policy = policy(Vec::new(), workspace.clone(), 5_000, 4_096);
    let output = tool
        .execute_presented(
            &caller,
            &workspace_policy,
            request.arguments.clone(),
            owner.handle(),
        )
        .await
        .expect("presented read");
    let result = ToolCallResult {
        call_id: request.id.clone(),
        name: request.name.clone(),
        output,
        is_error: false,
        truncated: false,
        images: Vec::new(),
    };
    let snapshot = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("sealed snapshot");
    assert!(snapshot
        .result_segments
        .iter()
        .all(|segment| segment.text.is_empty() && segment.max_lines.is_none()));
    assert_eq!(snapshot.result_header_suffix.as_deref(), Some("2 lines, 8 B"));

    let mut tool_message = DialogMessage::tool_result(&result, 2);
    owner.write_metadata(&mut tool_message);
    let messages = vec![
        DialogMessage::assistant("read it", vec![request], 1),
        tool_message,
    ];
    let replay = ToolPresentation::history_results(
        &SessionId::new("session-1"),
        &messages,
        registry.as_ref(),
    );
    let display = replay.get(&1).expect("replayed read display");
    assert!(display.segments.iter().all(|s| s.text.is_empty() && s.max_lines.is_none()));
    assert_eq!(display.header_suffix.as_deref(), Some("2 lines, 8 B"));
}

enum ApprovalResponse {
    Allow,
    Deny(Option<String>),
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

fn policy_with_rules(workspace: &Path, rules: Vec<FileRule>) -> WorkspacePolicy {
    let mut policy = policy(Vec::new(), workspace.to_path_buf(), 5_000, 4_096);
    policy.files = FilePolicy { rules };
    policy
}

fn create_canonical_dir(temp: &TempDir, name: &str) -> PathBuf {
    let path = temp.path().join(name);
    std::fs::create_dir_all(&path).expect("create fixture directory");
    path.canonicalize().expect("canonical fixture directory")
}

fn session_approval_owner(root: &Scope) -> ApprovalOwner {
    let broker = root
        .require_service::<ApprovalBroker>()
        .expect("approval broker service");
    broker
        .subscribe_session(SessionId::new("session-1"))
        .expect("session approval owner")
}

/// Spawns one tool execution and synchronously answers each pending approval request through
/// deterministic revision notifications (no sleeps or polling).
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

fn hashline_tag(output: &str) -> String {
    let header = output.lines().next().expect("hashline header line");
    let inner = header
        .strip_prefix('[')
        .and_then(|header| header.strip_suffix(']'))
        .unwrap_or_else(|| panic!("hashline header: {header}"));
    let (_, tag) = inner
        .rsplit_once('#')
        .unwrap_or_else(|| panic!("hashline tag separator: {header}"));
    assert!(!tag.is_empty(), "hashline tag: {header}");
    tag.to_string()
}

#[tokio::test]
async fn broker_approval_authorizes_outside_read_and_write_with_operation_details() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let outside = create_canonical_dir(&temp, "outside");
    let secret = outside.join("secret.txt");
    write(&secret, "classified");

    let (root, _extension) = initialized(section(&workspace)).await;
    let owner = session_approval_owner(&root);
    let caller = caller(&root);

    let (results, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "approval-read",
            "read",
            json!({ "path": secret.to_string_lossy() }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "classified");
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.session_id, SessionId::new("session-1"));
    assert_eq!(request.agent_id, AgentId::new("agent-1"));
    assert_eq!(request.turn_id, TurnId::new("turn-1"));
    assert_eq!(request.call_id, "approval-read");
    assert_eq!(request.description, "Read file");
    match &request.operation {
        ApprovalOperation::File {
            action,
            workspace_root,
            path,
            resolved_path,
            destination,
            resolved_destination,
        } => {
            assert_eq!(*action, FileOperation::Read);
            assert_eq!(workspace_root, &workspace);
            assert_eq!(path, &secret);
            assert_eq!(resolved_path, &secret);
            assert_eq!(destination, &None);
            assert_eq!(resolved_destination, &None);
        }
        other => panic!("unexpected approval operation: {other:?}"),
    }

    let created = outside.join("nested/new.txt");
    let pending_parent = outside.join("nested");
    let (results, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "approval-write",
            "write",
            json!({ "path": created.to_string_lossy(), "content": "created" }),
        )],
        move |_| {
            assert!(
                !pending_parent.exists(),
                "parent directory created before approval"
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        std::fs::read_to_string(&created).expect("written file"),
        "created"
    );
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].call_id, "approval-write");
    assert_eq!(requests[0].description, "Write file");
    match &requests[0].operation {
        ApprovalOperation::File {
            action,
            workspace_root,
            path,
            resolved_path,
            ..
        } => {
            assert_eq!(*action, FileOperation::Write);
            assert_eq!(workspace_root, &workspace);
            assert_eq!(path, &created);
            assert_eq!(resolved_path, &created);
        }
        other => panic!("unexpected approval operation: {other:?}"),
    }
}

#[tokio::test]
async fn missing_responder_is_unavailable_and_denied_writes_leave_no_effects() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let outside = create_canonical_dir(&temp, "outside");
    let secret = outside.join("secret.txt");
    write(&secret, "classified");

    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller(&root);

    let read = execute(
        &caller,
        vec![call(
            "no-responder-read",
            "read",
            json!({ "path": secret.to_string_lossy() }),
        )],
    )
    .await;
    assert!(read[0].is_error);
    assert!(read[0].output.contains("approval unavailable"), "{}", read[0].output);
    assert!(
        read[0].output.contains("no approval responder"),
        "{}",
        read[0].output
    );
    assert!(!read[0].output.contains("User "), "{}", read[0].output);

    let denied_target = outside.join("denied/deep/file.txt");
    let write_result = execute(
        &caller,
        vec![call(
            "no-responder-write",
            "write",
            json!({
                "path": denied_target.to_string_lossy(),
                "content": "nope",
                "create_parents": true
            }),
        )],
    )
    .await;
    assert!(write_result[0].is_error);
    assert!(
        write_result[0].output.contains("approval unavailable"),
        "{}",
        write_result[0].output
    );
    assert!(!outside.join("denied").exists());
}

#[tokio::test]
async fn explicit_user_denial_and_advice_prevent_effects() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let outside = create_canonical_dir(&temp, "outside");
    let secret = outside.join("secret.txt");
    write(&secret, "classified");

    let (root, _extension) = initialized(section(&workspace)).await;
    let owner = session_approval_owner(&root);
    let caller = caller(&root);

    let (denied_read, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "deny-read",
            "read",
            json!({ "path": secret.to_string_lossy() }),
        )],
        |_| ApprovalResponse::Deny(None),
    )
    .await;
    assert!(denied_read[0].is_error);
    assert!(
        denied_read[0]
            .output
            .contains("User explicitly denied this file operation."),
        "{}",
        denied_read[0].output
    );
    assert!(
        !denied_read[0].output.contains("approval unavailable"),
        "{}",
        denied_read[0].output
    );
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].call_id, "deny-read");

    let denied_target = outside.join("denied/advice.txt");
    let (denied_write, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "deny-write",
            "write",
            json!({
                "path": denied_target.to_string_lossy(),
                "content": "nope",
                "create_parents": true
            }),
        )],
        |_| ApprovalResponse::Deny(Some("choose another path".to_string())),
    )
    .await;
    assert!(denied_write[0].is_error);
    assert!(
        denied_write[0]
            .output
            .contains("User denied. What to do instead:"),
        "{}",
        denied_write[0].output
    );
    assert!(
        denied_write[0].output.contains("choose another path"),
        "{}",
        denied_write[0].output
    );
    assert_eq!(requests.len(), 1);
    assert!(!outside.join("denied").exists());
}

#[tokio::test]
async fn file_rules_apply_ordered_overrides_components_and_operations() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let outside = create_canonical_dir(&temp, "outside");
    std::fs::create_dir_all(workspace.join("shallow")).expect("shallow dir");
    write(&workspace.join("shallow/child.txt"), "child");
    write(&workspace.join("blocked.txt"), "blocked");
    write(&workspace.join("foobar.txt"), "foobar");
    let outside_allowed = outside.join("allowed.txt");
    write(&outside_allowed, "allowed");
    let outside_ordered = outside.join("ordered.txt");
    write(&outside_ordered, "ordered");

    let rules = vec![
        file_rule(
            outside_allowed.clone(),
            Some(FileOperation::Read),
            false,
            FileAction::Allow,
        ),
        file_rule(workspace.join("blocked.txt"), None, false, FileAction::Deny),
        file_rule(outside_ordered.clone(), None, false, FileAction::Deny),
        file_rule(outside_ordered.clone(), None, false, FileAction::Allow),
        file_rule(workspace.join("locked"), None, true, FileAction::Deny),
        file_rule(workspace.join("shallow"), None, false, FileAction::Deny),
        file_rule(workspace.join("foo"), None, false, FileAction::Deny),
    ];
    let policy = policy_with_rules(&workspace, rules);
    let (root, _extension) = initialized(section(&workspace)).await;
    let owner = session_approval_owner(&root);
    let caller = caller_with_policy(&root, policy);

    let (allowed_read, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "rule-allow-outside",
            "read",
            json!({ "path": outside_allowed.to_string_lossy() }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!allowed_read[0].is_error, "{}", allowed_read[0].output);
    assert_eq!(allowed_read[0].output, "allowed");
    assert!(requests.is_empty());

    let blocked_read = execute(
        &caller,
        vec![call(
            "rule-deny-read",
            "read",
            json!({ "path": "blocked.txt" }),
        )],
    )
    .await;
    assert!(blocked_read[0].is_error);
    assert!(
        blocked_read[0].output.contains("denied by file policy"),
        "{}",
        blocked_read[0].output
    );

    let (blocked_write, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "rule-deny-write",
            "write",
            json!({ "path": "blocked.txt", "content": "overwrite" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(blocked_write[0].is_error);
    assert!(
        blocked_write[0].output.contains("denied by file policy"),
        "{}",
        blocked_write[0].output
    );
    assert!(requests.is_empty());
    assert_eq!(
        std::fs::read_to_string(workspace.join("blocked.txt")).expect("blocked file"),
        "blocked"
    );

    let shallow_child = execute(
        &caller,
        vec![call(
            "rule-exact-shallow",
            "read",
            json!({ "path": "shallow/child.txt" }),
        )],
    )
    .await;
    assert!(!shallow_child[0].is_error, "{}", shallow_child[0].output);
    assert_eq!(shallow_child[0].output, "child");

    let prefix_sibling = execute(
        &caller,
        vec![call(
            "rule-no-prefix",
            "read",
            json!({ "path": "foobar.txt" }),
        )],
    )
    .await;
    assert!(!prefix_sibling[0].is_error, "{}", prefix_sibling[0].output);
    assert_eq!(prefix_sibling[0].output, "foobar");

    let ordered_read = execute(
        &caller,
        vec![call(
            "rule-first-match",
            "read",
            json!({ "path": outside_ordered.to_string_lossy() }),
        )],
    )
    .await;
    assert!(ordered_read[0].is_error);
    assert!(
        ordered_read[0].output.contains("denied by file policy"),
        "{}",
        ordered_read[0].output
    );

    let (recursive_write, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "rule-recursive",
            "write",
            json!({
                "path": "locked/deep/file.txt",
                "content": "nope",
                "create_parents": true
            }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(recursive_write[0].is_error);
    assert!(
        recursive_write[0].output.contains("denied by file policy"),
        "{}",
        recursive_write[0].output
    );
    assert!(requests.is_empty());
    assert!(!workspace.join("locked").exists());

    // The outside allow rule covers reads only; a write still defaults to ask outside the root.
    let (allowed_write, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "rule-write-asks",
            "write",
            json!({ "path": outside_allowed.to_string_lossy(), "content": "written" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!allowed_write[0].is_error, "{}", allowed_write[0].output);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].description, "Write file");
    assert_eq!(
        std::fs::read_to_string(&outside_allowed).expect("written outside file"),
        "written"
    );
}

#[tokio::test]
async fn relative_file_rules_anchor_to_original_root_and_narrowed_children_enforce_ceiling() {
    let temp = TempDir::new().expect("temp dir");
    let root_workspace = create_canonical_dir(&temp, "workspace");
    std::fs::create_dir_all(root_workspace.join("sub")).expect("child workspace");
    std::fs::create_dir_all(root_workspace.join("other")).expect("other directory");
    write(&root_workspace.join("other/file.txt"), "other");
    let outside_root = create_canonical_dir(&temp, "outside");
    let outside_allowed = outside_root.join("outside.txt");
    write(&outside_allowed, "outside");

    let rules = vec![
        file_rule("secret.txt", None, false, FileAction::Deny),
        file_rule("sub/blocked.txt", None, false, FileAction::Deny),
        file_rule(root_workspace.join("other"), None, true, FileAction::Allow),
        file_rule(
            outside_allowed.clone(),
            Some(FileOperation::Read),
            false,
            FileAction::Allow,
        ),
    ];
    let root_policy = policy_with_rules(&root_workspace, rules);
    let (root, _extension) = initialized(section(&root_workspace)).await;
    let owner = session_approval_owner(&root);

    let root_caller = caller_with_policy(&root, root_policy.clone());
    let (root_secret, requests) = execute_with_responses(
        &root_caller,
        &owner,
        vec![call(
            "root-secret",
            "write",
            json!({ "path": "secret.txt", "content": "nope" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(root_secret[0].is_error);
    assert!(
        root_secret[0].output.contains("denied by file policy"),
        "{}",
        root_secret[0].output
    );
    assert!(requests.is_empty());
    assert!(!root_workspace.join("secret.txt").exists());

    let child_workspace = root_workspace
        .join("sub")
        .canonicalize()
        .expect("canonical child workspace");
    let child_requested = policy(Vec::new(), child_workspace.clone(), 5_000, 4_096);
    let child_policy = root_policy.narrow(&child_requested).expect("narrow child");
    assert_eq!(
        child_policy.ancestor_roots.as_ref(),
        &[root_workspace.clone()]
    );
    assert_eq!(child_policy.files, root_policy.files);
    let child_caller = caller_with_policy(&root, child_policy);

    // A relative deny anchored at the original root is not shifted into the narrowed child.
    let (child_secret, requests) = execute_with_responses(
        &child_caller,
        &owner,
        vec![call(
            "child-secret",
            "write",
            json!({ "path": "secret.txt", "content": "child" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!child_secret[0].is_error, "{}", child_secret[0].output);
    assert_eq!(
        std::fs::read_to_string(child_workspace.join("secret.txt")).expect("child secret"),
        "child"
    );
    assert!(requests.is_empty());

    // A relative rule targeting the narrowed subtree still applies from the original root.
    let (child_blocked, requests) = execute_with_responses(
        &child_caller,
        &owner,
        vec![call(
            "child-blocked",
            "write",
            json!({ "path": "blocked.txt", "content": "nope" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(child_blocked[0].is_error);
    assert!(
        child_blocked[0].output.contains("denied by file policy"),
        "{}",
        child_blocked[0].output
    );
    assert!(requests.is_empty());
    assert!(!child_workspace.join("blocked.txt").exists());

    // Even an explicit allow inside the original root cannot cross the narrowed ceiling.
    let (child_ceiling, requests) = execute_with_responses(
        &child_caller,
        &owner,
        vec![call(
            "child-ceiling",
            "read",
            json!({ "path": "../other/file.txt" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(child_ceiling[0].is_error);
    assert!(
        child_ceiling[0].output.contains("workspace policy violation"),
        "{}",
        child_ceiling[0].output
    );
    assert!(
        child_ceiling[0].output.contains("narrowed"),
        "{}",
        child_ceiling[0].output
    );
    assert!(requests.is_empty());

    let (child_outside, requests) = execute_with_responses(
        &child_caller,
        &owner,
        vec![call(
            "child-outside-allow",
            "read",
            json!({ "path": outside_allowed.to_string_lossy() }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(child_outside[0].is_error);
    assert!(
        child_outside[0].output.contains("workspace policy violation"),
        "{}",
        child_outside[0].output
    );
    assert!(requests.is_empty());

    // A same-root child adds no hard ceiling, so an explicit outside allow still applies.
    let equal_requested = policy(Vec::new(), root_workspace.clone(), 5_000, 4_096);
    let equal_policy = root_policy.narrow(&equal_requested).expect("narrow equal child");
    assert!(equal_policy.ancestor_roots.is_empty());
    let equal_caller = caller_with_policy(&root, equal_policy);
    let (equal_outside, requests) = execute_with_responses(
        &equal_caller,
        &owner,
        vec![call(
            "equal-outside-allow",
            "read",
            json!({ "path": outside_allowed.to_string_lossy() }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!equal_outside[0].is_error, "{}", equal_outside[0].output);
    assert_eq!(equal_outside[0].output, "outside");
    assert!(requests.is_empty());
}

#[tokio::test]
async fn relative_rules_resolve_against_captured_session_base() {
    let temp = TempDir::new().expect("temp dir");
    let base = create_canonical_dir(&temp, "session");
    let workspace = base.join("workspace");
    std::fs::create_dir(&workspace).expect("relative workspace");
    let workspace = workspace.canonicalize().expect("canonical workspace");

    let mut parent_policy = policy(Vec::new(), PathBuf::from("."), 5_000, 4_096);
    parent_policy.base_directory = Some(base.clone());
    parent_policy.files = FilePolicy {
        rules: vec![file_rule(
            "blocked.txt",
            None,
            false,
            FileAction::Deny,
        )],
    };
    let child_requested = policy(Vec::new(), PathBuf::from("workspace"), 5_000, 4_096);
    let child_policy = parent_policy
        .narrow(&child_requested)
        .expect("narrow relative child");
    assert_eq!(child_policy.ancestor_roots.as_ref(), &[PathBuf::from(".")]);
    assert_eq!(child_policy.workspace_root, PathBuf::from("workspace"));

    let (root, _extension) = initialized(section(&workspace)).await;
    let owner = session_approval_owner(&root);

    let parent_caller = caller_with_policy(&root, parent_policy);
    let (parent_blocked, requests) = execute_with_responses(
        &parent_caller,
        &owner,
        vec![call(
            "parent-blocked",
            "write",
            json!({ "path": "blocked.txt", "content": "nope" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(parent_blocked[0].is_error);
    assert!(
        parent_blocked[0].output.contains("denied by file policy"),
        "{}",
        parent_blocked[0].output
    );
    assert!(requests.is_empty());
    assert!(!base.join("blocked.txt").exists());

    let child_caller = caller_with_policy(&root, child_policy);
    let (child_allowed, requests) = execute_with_responses(
        &child_caller,
        &owner,
        vec![call(
            "child-allowed",
            "write",
            json!({ "path": "blocked.txt", "content": "child" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!child_allowed[0].is_error, "{}", child_allowed[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("blocked.txt")).expect("child file"),
        "child"
    );
    assert!(requests.is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_targets_use_approval_and_retargeting_is_rejected() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let outside = create_canonical_dir(&temp, "outside");
    let secret = outside.join("secret.txt");
    write(&secret, "secret");
    let safe = workspace.join("safe.txt");
    write(&safe, "safe");
    symlink(&outside, &workspace.join("link_dir"));
    symlink(&secret, &workspace.join("link_file"));
    symlink(&outside.join("missing.txt"), &workspace.join("broken_link"));

    let (root, _extension) = initialized(section(&workspace)).await;
    let owner = session_approval_owner(&root);
    let caller = caller(&root);

    let (read_link, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "read-link",
            "read",
            json!({ "path": "link_file" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!read_link[0].is_error, "{}", read_link[0].output);
    assert_eq!(read_link[0].output, "secret");
    assert_eq!(requests.len(), 1);
    match &requests[0].operation {
        ApprovalOperation::File {
            action,
            workspace_root,
            path,
            resolved_path,
            destination,
            resolved_destination,
        } => {
            assert_eq!(*action, FileOperation::Read);
            assert_eq!(workspace_root, &workspace);
            assert_eq!(path, &workspace.join("link_file"));
            assert_eq!(resolved_path, &secret);
            assert_eq!(destination, &None);
            assert_eq!(resolved_destination, &None);
        }
        other => panic!("unexpected approval operation: {other:?}"),
    }

    let linked_write = outside.join("nested/through-link.txt");
    let (write_link, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "write-link",
            "write",
            json!({
                "path": "link_dir/nested/through-link.txt",
                "content": "through",
                "create_parents": true
            }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!write_link[0].is_error, "{}", write_link[0].output);
    assert_eq!(
        std::fs::read_to_string(&linked_write).expect("linked write"),
        "through"
    );
    assert_eq!(requests.len(), 1);
    match &requests[0].operation {
        ApprovalOperation::File {
            action,
            resolved_path,
            ..
        } => {
            assert_eq!(*action, FileOperation::Write);
            assert_eq!(resolved_path, &linked_write);
        }
        other => panic!("unexpected approval operation: {other:?}"),
    }

    // A dangling symlink resolves through its target location and is still policy-checked.
    let (broken_read, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "read-broken",
            "read",
            json!({ "path": "broken_link" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(broken_read[0].is_error);
    assert_eq!(requests.len(), 1);

    // Retargeting the symlink while approval is pending invalidates the resolved identity.
    let swap_link = workspace.join("swap");
    symlink(&secret, &swap_link);
    let link_for_swap = swap_link.clone();
    let safe_for_swap = safe.clone();
    let (retargeted, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "retarget-link",
            "read",
            json!({ "path": "swap" }),
        )],
        move |_| {
            std::fs::remove_file(&link_for_swap).expect("remove symlink");
            symlink(&safe_for_swap, &link_for_swap);
            ApprovalResponse::Allow
        },
    )
    .await;
    assert_eq!(requests.len(), 1);
    assert!(retargeted[0].is_error);
    assert!(
        retargeted[0].output.contains("unstable"),
        "{}",
        retargeted[0].output
    );
    assert_ne!(retargeted[0].output, "secret");
    assert_ne!(retargeted[0].output, "safe");

    // Replacing an existing target file while approval is pending invalidates its identity.
    let replace_target = outside.join("replace.txt");
    write(&replace_target, "old");
    let replacement = outside.join("replacement.tmp");
    write(&replacement, "new");
    let target_for_replace = replace_target.clone();
    let replacement_for_replace = replacement.clone();
    let (replaced, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "replace-target",
            "read",
            json!({ "path": replace_target.to_string_lossy() }),
        )],
        move |_| {
            std::fs::rename(&replacement_for_replace, &target_for_replace)
                .expect("replace target file");
            ApprovalResponse::Allow
        },
    )
    .await;
    assert_eq!(requests.len(), 1);
    assert!(replaced[0].is_error);
    assert!(
        replaced[0].output.contains("unstable"),
        "{}",
        replaced[0].output
    );
    assert_ne!(replaced[0].output, "new");
}

#[cfg(unix)]
#[tokio::test]
async fn narrowed_child_rejects_symlink_escape_even_with_allowing_rule() {
    let temp = TempDir::new().expect("temp dir");
    let root_workspace = create_canonical_dir(&temp, "workspace");
    let child_workspace = root_workspace.join("sub");
    let other = root_workspace.join("other");
    std::fs::create_dir_all(&child_workspace).expect("child workspace");
    std::fs::create_dir_all(&other).expect("other directory");
    write(&other.join("file.txt"), "other");
    symlink(&other, &child_workspace.join("escape"));

    let root_policy = policy_with_rules(
        &root_workspace,
        vec![file_rule(other.clone(), None, true, FileAction::Allow)],
    );
    let child_requested = policy(Vec::new(), child_workspace, 5_000, 4_096);
    let child_policy = root_policy.narrow(&child_requested).expect("narrow child");
    let (root, _extension) = initialized(section(&root_workspace)).await;
    let owner = session_approval_owner(&root);
    let caller = caller_with_policy(&root, child_policy);

    let (results, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "child-escape",
            "read",
            json!({ "path": "escape/file.txt" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(results[0].is_error);
    assert!(
        results[0].output.contains("workspace policy violation"),
        "{}",
        results[0].output
    );
    assert!(
        results[0].output.contains("narrowed"),
        "{}",
        results[0].output
    );
    assert!(requests.is_empty());
}

#[tokio::test]
async fn mixed_batch_paths_keep_order_and_denied_writes_leave_no_effects() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    write(&workspace.join("existing.txt"), "keep");
    let policy = policy_with_rules(
        &workspace,
        vec![
            file_rule(workspace.join("blocked.txt"), None, false, FileAction::Deny),
            file_rule(
                workspace.join("denied/deep/file.txt"),
                None,
                false,
                FileAction::Deny,
            ),
        ],
    );
    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller_with_policy(&root, policy);

    let results = execute(
        &caller,
        vec![
            call(
                "blocked",
                "write",
                json!({ "path": "blocked.txt", "content": "nope" }),
            ),
            call(
                "allowed",
                "write",
                json!({ "path": "allowed.txt", "content": "ok" }),
            ),
            call(
                "denied-deep",
                "write",
                json!({
                    "path": "denied/deep/file.txt",
                    "content": "nope",
                    "create_parents": true
                }),
            ),
            call(
                "read-existing",
                "read",
                json!({ "path": "existing.txt" }),
            ),
        ],
    )
    .await;
    assert!(results[0].is_error);
    assert!(
        results[0].output.contains("denied by file policy"),
        "{}",
        results[0].output
    );
    assert!(!results[1].is_error, "{}", results[1].output);
    assert!(results[2].is_error);
    assert!(
        results[2].output.contains("denied by file policy"),
        "{}",
        results[2].output
    );
    assert!(!results[3].is_error, "{}", results[3].output);
    assert_eq!(results[3].output, "keep");
    assert_eq!(
        std::fs::read_to_string(workspace.join("allowed.txt")).expect("allowed file"),
        "ok"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("existing.txt")).expect("existing file"),
        "keep"
    );
    assert!(!workspace.join("blocked.txt").exists());
    assert!(!workspace.join("denied").exists());
    assert_eq!(
        directory_names(&workspace),
        vec!["allowed.txt", "existing.txt"]
    );
}

#[tokio::test]
async fn captured_policy_argument_authorizes_not_live_scope_policy() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller(&root);
    let restrictive = policy_with_rules(
        &workspace,
        vec![file_rule(
            workspace.join("captured.txt"),
            None,
            false,
            FileAction::Deny,
        )],
    );
    let registry = common::registry(&root);
    let tool = registry.get("write").expect("write tool");
    let arguments = json!({
        "path": "captured.txt",
        "content": "nope",
        "create_parents": true
    })
    .as_object()
    .cloned()
    .unwrap_or_default();
    let direct = tool.execute(&caller, &restrictive, arguments).await;
    assert!(direct.is_err(), "restrictive captured policy must deny");
    let direct_error = direct.expect_err("captured policy denial").to_string();
    assert!(
        direct_error.contains("denied by file policy"),
        "unexpected captured policy error: {direct_error}"
    );
    assert!(!workspace.join("captured.txt").exists());

    // The caller's live inherited policy allows the same write; only the passed snapshot applied.
    let live = execute(
        &caller,
        vec![call(
            "live-write",
            "write",
            json!({ "path": "captured.txt", "content": "ok" }),
        )],
    )
    .await;
    assert!(!live[0].is_error, "{}", live[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("captured.txt")).expect("live written file"),
        "ok"
    );
}

#[tokio::test]
async fn concurrent_write_calls_serialize_atomically() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let (root, _extension) =
        initialized(section_with(&workspace, json!({ "max_parallel_calls": 6 }))).await;
    let caller = caller(&root);
    let mut payloads = HashSet::new();
    let calls = (0..6)
        .map(|index| {
            let content = format!("payload-{index}-{}", "z".repeat(128));
            payloads.insert(content.clone());
            call(
                &format!("write-{index}"),
                "write",
                json!({ "path": "shared.txt", "content": content }),
            )
        })
        .collect::<Vec<_>>();
    let results = execute(&caller, calls).await;
    for result in &results {
        assert!(!result.is_error, "{}", result.output);
    }
    let actual = std::fs::read_to_string(workspace.join("shared.txt")).expect("shared file");
    assert!(payloads.contains(&actual), "unexpected final content");
    assert_eq!(directory_names(&workspace), vec!["shared.txt"]);
}

#[tokio::test]
async fn hashline_read_numbers_lines_and_uses_full_file_tag() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let content = (0..60)
        .map(|index| format!("line-{index:02}-{}", "x".repeat(16)))
        .collect::<Vec<_>>()
        .join("\n");
    write(&workspace.join("big.txt"), &content);

    let (full_root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "hashline", "max_output_chars": 4_096 }),
    ))
    .await;
    let full = execute(
        &caller(&full_root),
        vec![call("full", "read", json!({ "path": "big.txt" }))],
    )
    .await;
    assert!(!full[0].is_error, "{}", full[0].output);
    assert!(!full[0].truncated);
    assert!(
        full[0].output.contains("1:line-00-"),
        "{}",
        full[0].output
    );
    assert!(
        full[0].output.contains("60:line-59-"),
        "{}",
        full[0].output
    );

    let (small_root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "hashline", "max_output_chars": 256 }),
    ))
    .await;
    let small = execute(
        &caller(&small_root),
        vec![call("small", "read", json!({ "path": "big.txt" }))],
    )
    .await;
    assert!(!small[0].is_error, "{}", small[0].output);
    assert!(small[0].truncated);
    assert!(small[0].output.len() <= 256);
    assert_eq!(hashline_tag(&full[0].output), hashline_tag(&small[0].output));
    assert!(
        small[0].output.contains("1:line-00-"),
        "{}",
        small[0].output
    );
}

#[cfg(unix)]
#[tokio::test]
async fn strict_ancestry_ceiling_applies_when_symlink_child_aliases_original_root() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let outside = create_canonical_dir(&temp, "outside");
    write(&workspace.join("inside.txt"), "inside");
    write(&outside.join("outside.txt"), "outside");
    let alias = workspace.join("alias");
    symlink(&workspace, &alias);

    let parent_policy = policy_with_rules(
        &workspace,
        vec![file_rule(outside.clone(), None, true, FileAction::Allow)],
    );
    let child_requested = policy(Vec::new(), alias.clone(), 5_000, 4_096);
    let child_policy = parent_policy
        .narrow(&child_requested)
        .expect("narrow symlink alias child");
    assert_eq!(
        child_policy.ancestor_roots.as_ref(),
        &[workspace.clone()]
    );
    assert_eq!(child_policy.workspace_root, alias);

    let (root, _extension) = initialized(section(&workspace)).await;
    let owner = session_approval_owner(&root);
    let caller = caller_with_policy(&root, child_policy);

    let (inside, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "strict-alias-inside",
            "read",
            json!({ "path": "inside.txt" }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!inside[0].is_error, "{}", inside[0].output);
    assert_eq!(inside[0].output, "inside");
    assert!(requests.is_empty());

    let via_alias = alias.join("inside.txt");
    let (through_alias, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "strict-alias-spelling",
            "read",
            json!({ "path": via_alias.to_string_lossy() }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!through_alias[0].is_error, "{}", through_alias[0].output);
    assert_eq!(through_alias[0].output, "inside");
    assert!(requests.is_empty());

    // The allow rule and subscriber cannot override the strict-ancestry ceiling.
    let outside_file = outside.join("outside.txt");
    let (blocked, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "strict-alias-outside",
            "read",
            json!({ "path": outside_file.to_string_lossy() }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(blocked[0].is_error);
    assert!(
        blocked[0].output.contains("workspace policy violation"),
        "{}",
        blocked[0].output
    );
    assert!(
        blocked[0].output.contains("narrowed"),
        "{}",
        blocked[0].output
    );
    assert!(requests.is_empty());
}

#[tokio::test]
async fn read_replay_uses_persisted_rendering_mode_and_conservative_legacy_extra() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    write(&workspace.join("replay.txt"), "alpha\nbeta\ngamma\n");

    let (hashline_root, _hashline_extension) =
        initialized(section_with(&workspace, json!({ "edit_mode": "hashline" }))).await;
    let hashline_caller = caller(&hashline_root);
    let hashline_registry = common::registry(&hashline_root);
    let hashline_tool = hashline_registry.get("read").expect("read tool");
    let request = call(
        "read-hash-replay",
        "read",
        json!({ "path": "replay.txt" }),
    );
    let owner = ToolPresentationOwner::new(ToolPresentation::running(
        SessionId::new("session-1"),
        AgentId::new("session-1.agent-0"),
        TurnId::new("turn-1"),
        "hash-replay-exec".to_string(),
        None,
        true,
        &request,
    ));
    owner
        .handle()
        .bind_provider(Arc::clone(&hashline_tool), request.clone());
    let workspace_policy = policy(Vec::new(), workspace.clone(), 5_000, 4_096);
    let output = hashline_tool
        .execute_presented(
            &hashline_caller,
            &workspace_policy,
            request.arguments.clone(),
            owner.handle(),
        )
        .await
        .expect("presented hashline read");
    assert!(output.starts_with("[replay.txt#"), "{}", output);
    let expected_suffix = format!("{} lines", output.lines().count() - 1);
    let result = ToolCallResult {
        call_id: request.id.clone(),
        name: request.name.clone(),
        output,
        is_error: false,
        truncated: false,
        images: Vec::new(),
    };
    let snapshot = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("sealed snapshot");
    assert_eq!(
        snapshot.result_header_suffix.as_deref(),
        Some(expected_suffix.as_str())
    );

    let mut message = DialogMessage::tool_result(&result, 2);
    owner.write_metadata(&mut message);
    let messages = vec![
        DialogMessage::assistant("read it", vec![request.clone()], 1),
        message,
    ];
    // Replay under a restarted sloppy-mode provider keeps the original hashline line count.
    let (sloppy_root, _sloppy_extension) = initialized(section(&workspace)).await;
    let sloppy_registry = common::registry(&sloppy_root);
    let replay = ToolPresentation::history_results(
        &SessionId::new("session-1"),
        &messages,
        sloppy_registry.as_ref(),
    );
    let display = replay.get(&1).expect("replayed read display");
    assert_eq!(
        display.header_suffix.as_deref(),
        Some(expected_suffix.as_str())
    );

    let replay_hash = ToolPresentation::history_results(
        &SessionId::new("session-1"),
        &messages,
        hashline_registry.as_ref(),
    );
    assert_eq!(
        replay_hash
            .get(&1)
            .expect("replayed hashline display")
            .header_suffix
            .as_deref(),
        Some(expected_suffix.as_str())
    );

    // Legacy extra without the persisted format is interpreted conservatively and identically
    // regardless of the live tool's rendering mode.
    let legacy_result = ToolCallResult {
        call_id: "direct".to_string(),
        name: "read".to_string(),
        output: "one\ntwo".to_string(),
        is_error: false,
        truncated: false,
        images: Vec::new(),
    };
    let legacy_extra = json!({ "file_len": 7 })
        .as_object()
        .cloned()
        .unwrap_or_default();
    let sloppy_tool = sloppy_registry.get("read").expect("sloppy read tool");
    let sloppy_display = sloppy_tool
        .render_result(&request, &legacy_result, Some(&legacy_extra), false)
        .expect("legacy sloppy display");
    let hashline_display = hashline_tool
        .render_result(&request, &legacy_result, Some(&legacy_extra), false)
        .expect("legacy hashline display");
    assert_eq!(
        sloppy_display.header_suffix.as_deref(),
        Some("2 lines, 7 B")
    );
    assert_eq!(
        hashline_display.header_suffix.as_deref(),
        Some("2 lines, 7 B")
    );
    let absent_extra = hashline_tool
        .render_result(&request, &legacy_result, None, false)
        .expect("legacy absent display");
    assert_eq!(absent_extra.header_suffix.as_deref(), Some("2 lines"));
}

#[tokio::test]
async fn file_approvals_forward_supplied_description_with_generic_fallback() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let outside = create_canonical_dir(&temp, "outside");
    let secret = outside.join("secret.txt");
    write(&secret, "classified");

    let (root, _extension) = initialized(section(&workspace)).await;
    let owner = session_approval_owner(&root);
    let caller = caller(&root);

    let (read, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "described-read",
            "read",
            json!({
                "path": secret.to_string_lossy(),
                "description": "Inspect release notes"
            }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!read[0].is_error, "{}", read[0].output);
    assert_eq!(read[0].output, "classified");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].description, "Inspect release notes");

    let created = outside.join("notes/new.txt");
    let pending_parent = outside.join("notes");
    let (written, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "described-write",
            "write",
            json!({
                "path": created.to_string_lossy(),
                "content": "note",
                "create_parents": true,
                "description": "Record release summary"
            }),
        )],
        move |_| {
            assert!(
                !pending_parent.exists(),
                "parent directory created before approval"
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(!written[0].is_error, "{}", written[0].output);
    assert_eq!(
        std::fs::read_to_string(&created).expect("written described file"),
        "note"
    );
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].description, "Record release summary");

    let (fallback, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "undescribed-read",
            "read",
            json!({ "path": secret.to_string_lossy() }),
        )],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(!fallback[0].is_error, "{}", fallback[0].output);
    assert_eq!(fallback[0].output, "classified");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].description, "Read file");
}

#[tokio::test]
async fn read_and_write_provider_targets_are_compact_paths_only() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, _extension) = initialized(section(&workspace)).await;
    let registry = common::registry(&root);
    let read = registry.get("read").expect("read tool");
    let write = registry.get("write").expect("write tool");

    let separator = std::path::MAIN_SEPARATOR;
    let controlled = format!("dir{separator}line\nbreak\t.txt");
    let controlled_hints = read.presentation(&call(
        "controlled",
        "read",
        json!({ "path": controlled }),
    ));
    let expected_controlled = format!("dir{separator}line\\nbreak\\t.txt");
    assert_eq!(controlled_hints.title, None);
    assert_eq!(
        controlled_hints.target.as_deref(),
        Some(expected_controlled.as_str())
    );
    assert!(
        !controlled_hints
            .target
            .as_deref()
            .unwrap_or_default()
            .chars()
            .any(char::is_control)
    );

    for arguments in [json!({}), json!({ "path": "" }), json!({ "path": "   " })] {
        let hints = read.presentation(&call("missing-target", "read", arguments));
        assert_eq!(hints.title, None);
        assert_eq!(hints.target, None);
    }

    let range_targets = [
        (
            json!({
                "path": "file.rs",
                "start_line": 10,
                "end_line": 10,
                "start_char": 301,
                "end_char": 600
            }),
            "file.rs:10@301-600",
        ),
        (
            json!({ "path": "file.rs", "start_line": 10, "end_line": 20 }),
            "file.rs:10-20",
        ),
        (json!({ "path": "file.rs", "start_line": 10 }), "file.rs:10-"),
        (json!({ "path": "file.rs", "end_line": 20 }), "file.rs:-20"),
        (
            json!({ "path": "file.rs", "start_char": 301, "end_char": 301 }),
            "file.rs@301",
        ),
        (json!({ "path": "file.rs", "start_char": 301 }), "file.rs@301-"),
        (json!({ "path": "file.rs", "end_char": 600 }), "file.rs@-600"),
        (
            json!({ "path": "file.rs", "start_line": 0, "start_char": 2 }),
            "file.rs@2-",
        ),
        (
            json!({ "path": "file.rs", "start_line": 1.5 }),
            "file.rs",
        ),
    ];
    for (arguments, expected) in range_targets {
        let hints = read.presentation(&call("range-target", "read", arguments));
        assert_eq!(hints.title, None);
        assert_eq!(hints.target.as_deref(), Some(expected));
    }

    let content = "raw payload must not become a target";
    let write_hints = write.presentation(&call(
        "path-only",
        "write",
        json!({ "path": "notes/draft.txt", "content": content }),
    ));
    let expected_write = path_display(&["notes", "draft.txt"]);
    assert_eq!(write_hints.title, None);
    assert_eq!(
        write_hints.target.as_deref(),
        Some(expected_write.as_str())
    );
    assert!(!write_hints
        .target
        .as_deref()
        .unwrap_or_default()
        .contains(content));

    let uri_targets = [
        (
            "mem://project/docs/archive/notes/today.md",
            "mem://project/docs/…/today.md",
        ),
        (
            "https://example.com/docs/archive/notes/today.md",
            "https://example.com/docs/…/today.md",
        ),
        (
            "Mem+Store://Root/Docs/Archive/Notes/Today.md",
            "Mem+Store://Root/Docs/…/Today.md",
        ),
        (
            "https://example.com/docs/archive/new.md",
            "https://example.com/docs/…/new.md",
        ),
        ("mem://one/two/three", "mem://one/two/three"),
        ("mem://project/today.md", "mem://project/today.md"),
        ("mem://today.md", "mem://today.md"),
    ];
    for (target, expected) in uri_targets {
        let read_hints = read.presentation(&call("uri-read", "read", json!({ "path": target })));
        assert_eq!(read_hints.title, None, "read URI target {target}");
        assert_eq!(
            read_hints.target.as_deref(),
            Some(expected),
            "read URI target {target}"
        );
        let write_uri_hints = write.presentation(&call(
            "uri-write",
            "write",
            json!({ "path": target, "content": content }),
        ));
        assert_eq!(write_uri_hints.title, None, "write URI target {target}");
        assert_eq!(
            write_uri_hints.target.as_deref(),
            Some(expected),
            "write URI target {target}"
        );
        assert!(!write_uri_hints
            .target
            .as_deref()
            .unwrap_or_default()
            .contains(content));
    }

    let controlled_uri = "mem://root/docs/line\nbreak\t.txt";
    let controlled_uri_hints = read.presentation(&call(
        "controlled-uri",
        "read",
        json!({ "path": controlled_uri }),
    ));
    assert_eq!(
        controlled_uri_hints.target.as_deref(),
        Some("mem://root/docs/line\\nbreak\\t.txt")
    );
    assert!(
        !controlled_uri_hints
            .target
            .as_deref()
            .unwrap_or_default()
            .chars()
            .any(char::is_control)
    );

    // Windows drive precedence: `C://...` is an OS path, not a virtual URI.
    let drive_hints = read.presentation(&call(
        "drive-precedence",
        "read",
        json!({ "path": "C://project/docs/archive/notes/today.md" }),
    ));
    let expected_drive = elided_display(&["notes", "today.md"]);
    assert_eq!(drive_hints.title, None);
    assert_eq!(
        drive_hints.target.as_deref(),
        Some(expected_drive.as_str())
    );
}

#[tokio::test]
async fn read_and_write_titles_compose_description_compact_paths_and_replay() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    std::fs::create_dir_all(workspace.join("deep/level/src")).expect("deep fixture dirs");
    std::fs::create_dir_all(workspace.join("目录")).expect("multibyte fixture dir");
    write(&workspace.join("deep/level/src/main.rs"), "fn main() {}\n");
    write(&workspace.join("main.rs"), "root\n");
    write(&workspace.join("目录/入口文件.rs"), "入口\n");

    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({
            "virtual_files": [
                {"path": "mem://project/docs/archive/notes/today.md", "action": "allow"},
                {"path": "mem://project/docs/archive/notes/draft.md", "action": "allow"}
            ]
        }),
    ))
    .await;
    let virtual_registry = root
        .get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(TitleFileProvider::default());
    provider
        .0
        .lock()
        .expect("title provider lock")
        .insert(
            "project/docs/archive/notes/today.md".to_string(),
            ("virtual entry\n".to_string(), 1),
        );
    virtual_registry
        .register("mem", provider.clone())
        .expect("register title provider");
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let absolute = workspace.join("notes/draft.txt");
    let results = execute(
        &caller,
        vec![
            call(
                "described-deep-read",
                "read",
                json!({
                    "path": "deep/level/src/main.rs",
                    "description": "Inspect entry"
                }),
            ),
            call(
                "described-absolute-write",
                "write",
                json!({
                    "path": absolute.to_string_lossy(),
                    "content": "draft",
                    "create_parents": true,
                    "description": "Record draft"
                }),
            ),
            call(
                "undescribed-relative-write",
                "write",
                json!({ "path": "src/main.rs", "content": "relative" }),
            ),
            call(
                "equivalent-description-read",
                "read",
                json!({ "path": "main.rs", "description": "main.rs" }),
            ),
            call(
                "multibyte-read",
                "read",
                json!({ "path": "目录/入口文件.rs" }),
            ),
            call(
                "described-uri-read",
                "read",
                json!({
                    "path": "mem://project/docs/archive/notes/today.md",
                    "description": "Inspect entry"
                }),
            ),
            call(
                "described-uri-write",
                "write",
                json!({
                    "path": "mem://project/docs/archive/notes/draft.md",
                    "content": "virtual draft",
                    "description": "Record draft"
                }),
            ),
            call(
                "equivalent-description-uri-read",
                "read",
                json!({
                    "path": "mem://project/docs/archive/notes/today.md",
                    "description": "mem://project/…/today.md"
                }),
            ),
        ],
    )
    .await;
    for result in &results {
        assert!(!result.is_error, "{}", result.output);
    }
    assert_eq!(
        std::fs::read_to_string(&absolute).expect("draft file"),
        "draft"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("src/main.rs")).expect("relative write"),
        "relative"
    );
    {
        let files = provider.0.lock().expect("title provider lock");
        assert_eq!(
            files
                .get("project/docs/archive/notes/draft.md")
                .map(|(text, _)| text.as_str()),
            Some("virtual draft")
        );
    }

    let presentations = drain(&mut completed);
    let presentation_for = |call_id: &str| {
        presentations
            .iter()
            .find(|presentation| presentation.call_id == call_id)
            .unwrap_or_else(|| panic!("missing completed presentation for {call_id}"))
    };
    let described_deep = presentation_for("described-deep-read");
    assert_eq!(described_deep.title, "Inspect entry");
    assert_eq!(
        described_deep.target.as_deref(),
        Some(elided_display(&["src", "main.rs"]).as_str())
    );
    let described_absolute = presentation_for("described-absolute-write");
    assert_eq!(described_absolute.title, "Record draft");
    assert_eq!(
        described_absolute.target.as_deref(),
        Some(elided_display(&["notes", "draft.txt"]).as_str())
    );
    let undescribed_relative = presentation_for("undescribed-relative-write");
    assert_eq!(undescribed_relative.title, "write");
    assert_eq!(
        undescribed_relative.target.as_deref(),
        Some(path_display(&["src", "main.rs"]).as_str())
    );
    let equivalent_description = presentation_for("equivalent-description-read");
    assert_eq!(
        equivalent_description.title, "read",
        "a description equal to the separate target is not repeated as the title"
    );
    assert_eq!(equivalent_description.target.as_deref(), Some("main.rs"));
    let multibyte = presentation_for("multibyte-read");
    assert_eq!(multibyte.title, "read");
    assert_eq!(
        multibyte.target.as_deref(),
        Some(path_display(&["目录", "入口文件.rs"]).as_str())
    );
    let described_uri = presentation_for("described-uri-read");
    assert_eq!(described_uri.title, "Inspect entry");
    assert_eq!(
        described_uri.target.as_deref(),
        Some("mem://project/docs/…/today.md")
    );
    let described_uri_write = presentation_for("described-uri-write");
    assert_eq!(described_uri_write.title, "Record draft");
    assert_eq!(
        described_uri_write.target.as_deref(),
        Some("mem://project/docs/…/draft.md")
    );
    let equivalent_description_uri = presentation_for("equivalent-description-uri-read");
    assert_eq!(
        equivalent_description_uri.title,
        "mem://project/…/today.md"
    );
    assert_eq!(
        equivalent_description_uri.target.as_deref(),
        Some("mem://project/docs/…/today.md")
    );

    // Replay reconstructs the same title and target from persisted presentation metadata.
    let replay_request = call(
        "replayed-read",
        "read",
        json!({
            "path": "deep/level/src/main.rs",
            "description": "Inspect entry",
            "start_line": 1,
            "end_line": 1
        }),
    );
    let replay_results = execute(&caller, vec![replay_request.clone()]).await;
    assert!(
        !replay_results[0].is_error,
        "{}",
        replay_results[0].output
    );
    let replay_snapshot = drain(&mut completed).pop().expect("replay source snapshot");
    let expected_replay_title = "Inspect entry";
    let expected_replay_target = format!("{}:1", elided_display(&["src", "main.rs"]));
    assert_eq!(replay_snapshot.title, expected_replay_title);
    assert_eq!(
        replay_snapshot.target.as_deref(),
        Some(expected_replay_target.as_str())
    );
    let mut tool_message = DialogMessage::tool_result(&replay_results[0], 2);
    replay_snapshot.write_metadata(&mut tool_message);
    let messages = vec![
        DialogMessage::assistant("replay", vec![replay_request], 1),
        tool_message,
    ];
    let replay = ToolPresentation::history_indexed(&SessionId::new("session-1"), &messages);
    let replayed = replay.get(&1).expect("replayed presentation");
    assert_eq!(replayed.title, expected_replay_title);
    assert_eq!(
        replayed.target.as_deref(),
        Some(expected_replay_target.as_str())
    );

    let replay_uri_request = call(
        "replayed-uri-read",
        "read",
        json!({
            "path": "mem://project/docs/archive/notes/today.md",
            "description": "Inspect entry",
            "start_line": 1,
            "end_line": 1
        }),
    );
    let replay_uri_results = execute(&caller, vec![replay_uri_request.clone()]).await;
    assert!(
        !replay_uri_results[0].is_error,
        "{}",
        replay_uri_results[0].output
    );
    let replay_uri_snapshot = drain(&mut completed).pop().expect("uri replay source snapshot");
    let expected_uri_replay_title = "Inspect entry";
    let expected_uri_replay_target = "mem://project/docs/…/today.md:1";
    assert_eq!(replay_uri_snapshot.title, expected_uri_replay_title);
    assert_eq!(
        replay_uri_snapshot.target.as_deref(),
        Some(expected_uri_replay_target)
    );
    let mut uri_tool_message = DialogMessage::tool_result(&replay_uri_results[0], 2);
    replay_uri_snapshot.write_metadata(&mut uri_tool_message);
    let uri_messages = vec![
        DialogMessage::assistant("replay", vec![replay_uri_request], 1),
        uri_tool_message,
    ];
    let uri_replay =
        ToolPresentation::history_indexed(&SessionId::new("session-1"), &uri_messages);
    let replayed_uri = uri_replay
        .get(&1)
        .expect("replayed uri presentation");
    assert_eq!(replayed_uri.title, expected_uri_replay_title);
    assert_eq!(
        replayed_uri.target.as_deref(),
        Some(expected_uri_replay_target)
    );

    // A pre-normalization rejection keeps the normal tool-name fallback title.
    let rejected = execute(&caller, vec![call("missing-path", "read", json!({}))]).await;
    assert!(rejected[0].is_error);
    let fallback = drain(&mut completed).pop().expect("fallback snapshot");
    assert_eq!(fallback.call_id, "missing-path");
    assert_eq!(fallback.title, "read");
    assert_eq!(fallback.target, None);
}

fn rewrite_write_path<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.call.name == "write" {
            payload
                .call
                .arguments
                .insert("path".to_string(), json!("notes/rewritten.txt"));
            payload
                .call
                .arguments
                .insert("description".to_string(), json!("Rewritten intent"));
        }
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn rewritten_file_request_keeps_original_description_and_compact_title() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, _extension) = initialized(section(&workspace)).await;
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, rewrite_write_path)
        .expect("before_execute hook registration");
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let results = execute(
        &caller,
        vec![call(
            "rewrite-title",
            "write",
            json!({
                "path": "notes/original.txt",
                "content": "original content",
                "description": "Save original"
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("notes/rewritten.txt"))
            .expect("rewritten destination file"),
        "original content"
    );
    assert!(!workspace.join("notes/original.txt").exists());

    let completed = drain(&mut completed);
    assert_eq!(completed.len(), 1);
    assert!(completed[0].hook_rewritten);
    assert_eq!(completed[0].title, "Save original");
    assert_eq!(
        completed[0].target.as_deref(),
        Some(path_display(&["notes", "original.txt"]).as_str())
    );
}

#[tokio::test]
async fn approval_preview_disk_read_default_and_explicit() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let outside = create_canonical_dir(&temp, "outside");
    let target = outside.join("preview-read.txt");
    write(&target, "alpha\nbeta\ngamma\n");

    let (root, _extension) = initialized(section(&workspace)).await;
    let owner = session_approval_owner(&root);
    let caller = caller(&root);

    let (results, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "preview-read-default",
            "read",
            json!({ "path": target.to_string_lossy() }),
        )],
        |request| {
            assert_eq!(
                request.preview,
                Some(FileApprovalPreview::Read {
                    start_line: None,
                    end_line: None,
                    start_char: None,
                    end_char: None,
                    default_read_chars: 8_000,
                    content: None,
                })
            );
            assert_eq!(
                std::fs::read_to_string(&target).expect("preview target unchanged"),
                "alpha\nbeta\ngamma\n"
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].output.contains("alpha"), "{}", results[0].output);
    assert_eq!(requests.len(), 1);

    let (results, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "preview-read-explicit",
            "read",
            json!({
                "path": target.to_string_lossy(),
                "start_line": 2,
                "end_line": 3,
                "start_char": 1,
                "end_char": 2
            }),
        )],
        |request| {
            assert_eq!(
                request.preview,
                Some(FileApprovalPreview::Read {
                    start_line: Some(2),
                    end_line: Some(3),
                    start_char: Some(1),
                    end_char: Some(2),
                    default_read_chars: 8_000,
                    content: None,
                })
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "be");
    assert_eq!(requests.len(), 1);
}

#[tokio::test]
async fn approval_preview_disk_write_content_and_no_io_before_grant() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let outside = create_canonical_dir(&temp, "outside");
    let missing_parent = outside.join("created");
    let target = missing_parent.join("preview-write.txt");
    let content = "line one\nsecond line — unicode ✓\n";

    let (root, _extension) = initialized(section(&workspace)).await;
    let owner = session_approval_owner(&root);
    let caller = caller(&root);

    let (results, requests) = execute_with_responses(
        &caller,
        &owner,
        vec![call(
            "preview-write",
            "write",
            json!({
                "path": target.to_string_lossy(),
                "content": content,
                "create_parents": true
            }),
        )],
        |request| {
            assert_eq!(
                request.preview,
                Some(FileApprovalPreview::Write {
                    content: content.to_string(),
                })
            );
            assert!(!missing_parent.exists(), "parent directory created before approval");
            assert!(!target.exists(), "target written before approval");
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        std::fs::read_to_string(&target).expect("written target"),
        content
    );
    assert_eq!(requests.len(), 1);
}

#[tokio::test]
async fn read_preview_default_read_chars_pinned_across_broker_wait_and_reload() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = create_canonical_dir(&temp, "workspace");
    let outside = create_canonical_dir(&temp, "outside");
    let target = outside.join("pin-preview.txt");
    let content: String = (0..150)
        .map(|line| format!("L{line:03}-{}\n", "x".repeat(94)))
        .collect();
    assert_eq!(content.chars().count(), 15_000);
    write(&target, &content);

    let (root, authority) =
        Scope::new_root_with_config_source(config_document(section_with(
            &workspace,
            json!({ "default_read_chars": 12_000, "max_output_chars": 30_000 }),
        )));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    let mut run = PinnedRun::start(&extension, &root, &authority);
    let owner = session_approval_owner(&root);
    let caller = caller(&root);
    assert!(workspace_policy(&root).max_output_chars == 30_000);

    let first_scope = caller.clone();
    let first_path = target.to_string_lossy().into_owned();
    let first_task = tokio::spawn(async move {
        execute(
            &first_scope,
            vec![call("pinned-read", "read", json!({ "path": first_path }))],
        )
        .await
    });

    let mut revision = owner.revision();
    let first_request = loop {
        if let Some(request) = owner.snapshot().into_iter().next() {
            break request;
        }
        revision = owner
            .wait_for_change(revision)
            .await
            .expect("approval owner open");
    };
    assert_eq!(
        first_request.preview,
        Some(FileApprovalPreview::Read {
            start_line: None,
            end_line: None,
            start_char: None,
            end_char: None,
            default_read_chars: 12_000,
            content: None,
        })
    );

    // Commit a reload to 0 while the first read is parked inside the ApprovalBroker wait.
    run.reload(config_document(section_with(
        &workspace,
        json!({ "default_read_chars": 0, "max_output_chars": 30_000 }),
    )))
    .await;

    let sibling_scope = caller.clone();
    let sibling_path = target.to_string_lossy().into_owned();
    let sibling_task = tokio::spawn(async move {
        execute(
            &sibling_scope,
            vec![call("sibling-read", "read", json!({ "path": sibling_path }))],
        )
        .await
    });

    // Respond to the sibling first (captures 0), then the in-flight first call (retains 12,000).
    loop {
        if let Some(request) = owner
            .snapshot()
            .into_iter()
            .find(|request| request.request_id != first_request.request_id)
        {
            assert_eq!(
                request.preview,
                Some(FileApprovalPreview::Read {
                    start_line: None,
                    end_line: None,
                    start_char: None,
                    end_char: None,
                    default_read_chars: 0,
                    content: None,
                })
            );
            owner
                .respond(&request.request_id, true, None)
                .expect("allow sibling approval");
            break;
        }
        revision = owner
            .wait_for_change(revision)
            .await
            .expect("approval owner open");
    }
    let sibling_results = sibling_task.await.expect("sibling task joins");
    let sibling = &sibling_results[0];
    assert_eq!(sibling.output, content);
    assert!(!sibling.truncated);

    owner
        .respond(&first_request.request_id, true, None)
        .expect("allow first approval");
    let first_results = first_task.await.expect("first task joins");
    let first = &first_results[0];
    assert!(first.truncated, "in-flight read retains captured 12,000 cap");
    let prefix: String = content.chars().take(12_000).collect();
    assert!(first.output.starts_with(&prefix), "{}", first.output);
    assert!(first.output.contains("15000 characters"));
    assert!(first.output.contains("150 lines"));

    let policy_json = serde_json::to_value(workspace_policy(&root)).expect("policy json");
    assert!(policy_json.get("default_read_chars").is_none());
    run.stop().await;
}
