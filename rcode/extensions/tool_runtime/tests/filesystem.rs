//! `TOOL-ACC-03`: read/write containment, atomic same-directory writes, traversal rejection, and
//! strict multi-level ancestry-chain/symlink boundary checks.
//!
//! CTR-INV-07: every test owns a unique `TempDir`; symlink cases are Unix-gated.

mod common;

use common::{
    call, caller, caller_with_policy, execute, initialized, policy, register_tool, section,
    EchoTool,
};
use rcode_core::{
    BoxFuture, CoreResult, EventReceiver, HookOutcome, Scope, ScopeFilter, StateKey,
};
use rcode_protocol::{
    hooks, topics, AgentId, DialogMessage, ParamType, SessionId, ToolCallRequest,
    ToolCallResult, ToolErrorHookPayload, ToolExecuteHookPayload, ToolPresentation,
    ToolPresentationOwner, ToolPresentationStatus, ToolRegistry, ToolResultDisplay, TurnId,
};
use serde_json::json;
use std::num::NonZeroU16;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tempfile::TempDir;

const POLICY_ERRORS: StateKey<Vec<String>> = StateKey::new("test.policy.errors");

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
            "write_file",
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
        vec![call("2", "read_file", json!({ "path": "notes/a.txt" }))],
    )
    .await;
    assert!(!read[0].is_error, "{}", read[0].output);
    assert_eq!(read[0].output, "hello");

    let overwritten = execute(
        &caller,
        vec![call(
            "3",
            "write_file",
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
            "write_file",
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
async fn write_file_omitted_default_matches_explicit_create_parents() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller(&root);

    let definition = common::registry(&root)
        .get("write_file")
        .expect("write_file tool")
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
            "write_file",
            json!({ "path": "omitted/nested.txt", "content": "same" }),
        )],
    )
    .await;
    let explicit = execute(
        &caller,
        vec![call(
            "explicit-default",
            "write_file",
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
async fn read_file_output_is_capped_and_flagged() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    write(&workspace.join("big.txt"), &"a".repeat(300));

    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller_with_policy(
        &root,
        policy(Vec::new(), workspace.clone(), 5_000, 16, Vec::new()),
    );

    let results = execute(
        &caller,
        vec![call("1", "read_file", json!({ "path": "big.txt" }))],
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
        vec![call("1", "read_file", json!({ "path": "../secret.txt" }))],
    )
    .await;
    assert!(relative[0].is_error);

    let absolute = execute(
        &caller,
        vec![call(
            "2",
            "read_file",
            json!({ "path": temp.path().join("secret.txt").to_string_lossy() }),
        )],
    )
    .await;
    assert!(absolute[0].is_error);

    let write_escape = execute(
        &caller,
        vec![call(
            "3",
            "write_file",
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
        vec![call("1", "read_file", json!({ "path": "link/secret.txt" }))],
    )
    .await;
    assert!(read[0].is_error);

    let write_escape = execute(
        &caller,
        vec![call(
            "2",
            "write_file",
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
            Vec::new(),
        ),
    );
    let results = execute(&accepted, vec![call("1", "echo", json!({ "tag": "ok" }))]).await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);
    let read = execute(
        &accepted,
        vec![call(
            "2",
            "read_file",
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
            Vec::new(),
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
            Vec::new(),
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
            Vec::new(),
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
    let read_file = registry.get("read_file").expect("read_file tool");
    let direct = read_file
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
        policy(Vec::new(), linked, 5_000, 4_096, Vec::new()),
    );
    let results = execute(
        &caller,
        vec![call("1", "read_file", json!({ "path": "rooted.txt" }))],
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
        if payload.call.name == "write_file" {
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
async fn write_file_projects_original_requested_content_as_additions_only_diff() {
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
        "write_file",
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
    assert_eq!(write_completed[0].result_max_lines, NonZeroU16::new(8));
    assert_eq!(
        write_completed[0].result_markdown.as_deref(),
        Some("Requested additions\n\n````diff\n+first\n+\n+```third\n+last\n````")
    );

    let empty = execute(
        &caller,
        vec![call(
            "write-empty",
            "write_file",
            json!({ "path": "notes/empty.txt", "content": "" }),
        )],
    )
    .await;
    assert!(!empty[0].is_error, "{}", empty[0].output);
    let empty_completed = drain(&mut completed);
    assert_eq!(empty_completed.len(), 1);
    assert_eq!(empty_completed[0].status, ToolPresentationStatus::Succeeded);
    assert_eq!(empty_completed[0].result_markdown, None);
    assert_eq!(empty_completed[0].result_max_lines, None);
    assert_eq!(empty_completed[0].result_header_suffix, None);
    assert!(workspace.join("notes/empty.txt").is_file());

    // The live result replays through persisted presentation metadata and history projection.
    let registry = common::registry(&root);
    let replay = replay_result_display(&registry, &request, &results[0]);
    assert_eq!(
        replay.markdown,
        "Requested additions\n\n````diff\n+first\n+\n+```third\n+last\n````"
    );
    assert_eq!(replay.max_lines, NonZeroU16::new(8));
    assert_eq!(replay.header_suffix, None);
}

#[tokio::test]
async fn write_file_rewritten_request_is_labelled_as_original_request() {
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

    // The diff always labels the original requested content, even when a hook rewrote what was
    // actually written.
    let results = execute(
        &caller,
        vec![call(
            "write-rewritten",
            "write_file",
            json!({ "path": "notes/rewritten.txt", "content": "original-content" }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        std::fs::read_to_string(workspace.join("notes/rewritten.txt")).expect("rewritten file"),
        "rewritten-value!"
    );

    let completed = drain(&mut completed);
    assert_eq!(completed.len(), 1);
    assert!(completed[0].hook_rewritten);
    assert_eq!(completed[0].result_header_suffix, None);
    assert_eq!(completed[0].result_max_lines, NonZeroU16::new(8));
    assert_eq!(
        completed[0].result_markdown.as_deref(),
        Some("Requested additions\n\n```diff\n+original-content\n```")
    );
}

#[tokio::test]
async fn read_file_suffix_distinguishes_whole_and_partial_reads() {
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
        vec![call("whole", "read_file", json!({ "path": "info.txt" }))],
    )
    .await;
    assert!(!whole[0].is_error, "{}", whole[0].output);
    assert_eq!(whole[0].output, content);
    let completed = drain(&mut completed);
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].status, ToolPresentationStatus::Succeeded);
    assert_eq!(completed[0].result_markdown, None);
    assert_eq!(completed[0].result_max_lines, None);
    assert_eq!(completed[0].result_header_suffix.as_deref(), Some("3 lines, 17 B"));

    let partial_caller = caller_with_policy(
        &root,
        policy(Vec::new(), workspace.clone(), 5_000, 8, Vec::new()),
    );
    let mut partial_completed = partial_caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("partial presentation completed subscription");
    let partial = execute(
        &partial_caller,
        vec![call("partial", "read_file", json!({ "path": "info.txt" }))],
    )
    .await;
    assert!(!partial[0].is_error, "{}", partial[0].output);
    assert!(partial[0].truncated);
    assert_eq!(partial[0].output.len(), 8);
    let partial_completed = drain(&mut partial_completed);
    assert_eq!(partial_completed.len(), 1);
    assert_eq!(partial_completed[0].status, ToolPresentationStatus::Succeeded);
    assert_eq!(partial_completed[0].result_markdown, None);
    assert_eq!(partial_completed[0].result_max_lines, None);
    assert_eq!(
        partial_completed[0].result_header_suffix.as_deref(),
        Some("2 lines shown (partial), 17 B file")
    );

    // Without the observed file length only the verifiable returned-line count is shown.
    let registry = common::registry(&root);
    let tool = registry.get("read_file").expect("read_file tool");
    let request = call("direct", "read_file", json!({ "path": "info.txt" }));
    let result = ToolCallResult {
        call_id: "direct".to_string(),
        name: "read_file".to_string(),
        output: "one\ntwo".to_string(),
        is_error: false,
        truncated: false,
    };
    let display = tool
        .render_result(&request, &result, None)
        .expect("whole read display");
    assert_eq!(display.markdown, "");
    assert_eq!(display.max_lines, None);
    assert_eq!(display.header_suffix.as_deref(), Some("2 lines"));
    let partial_result = ToolCallResult {
        truncated: true,
        ..result
    };
    let display = tool
        .render_result(&request, &partial_result, None)
        .expect("partial read display");
    assert_eq!(display.header_suffix.as_deref(), Some("2 lines shown (partial)"));
}

#[tokio::test]
async fn read_file_suffix_replays_from_saved_observation_metadata() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    write(&workspace.join("replay.txt"), "one\ntwo\n");
    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller(&root);
    let registry = common::registry(&root);
    let tool = registry.get("read_file").expect("read_file tool");
    let request = call("read-replay", "read_file", json!({ "path": "replay.txt" }));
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
    let workspace_policy = policy(Vec::new(), workspace.clone(), 5_000, 4_096, Vec::new());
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
    };
    let snapshot = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("sealed snapshot");
    assert_eq!(snapshot.result_markdown, None);
    assert_eq!(snapshot.result_max_lines, None);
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
    assert_eq!(display.markdown, "");
    assert_eq!(display.max_lines, None);
    assert_eq!(display.header_suffix.as_deref(), Some("2 lines, 8 B"));
}
