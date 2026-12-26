//! `TOOL-ACC-04`: deny-by-default allowlists, direct argv execution, nonzero-exit error results,
//! output caps, cwd containment, and timeout/cancellation kills, including direct `Tool::execute`
//! coverage for the built-in's own timeout and cancellation paths.
//!
//! CTR-INV-07: unique temp dirs, no shell interpolation by the runtime, and bounded deadlines;
//! process/exit-status tests are Unix-gated.

mod common;

use common::{
    call, caller, caller_with_policy, execute, init, initialized, policy, section, section_with,
    workspace_policy,
};
use futures_util::FutureExt;
use rcode_core::{BoxFuture, CoreError, CoreResult, HookOutcome, Scope, ScopeFilter, StateKey};
use rcode_protocol::{
    hooks, topics, AgentId, ParamType, SessionId, Tool, ToolErrorHookPayload,
    ToolExecuteHookPayload, ToolRegistry, TurnId,
};
#[cfg(unix)]
use rcode_protocol::{
    keys, ChildDisplayEvent, ChildDisplaySink, DialogMessage, ToolFeedback, ToolPresentation,
    ToolPresentationMode, ToolPresentationStatus,
};
use serde_json::json;
#[cfg(unix)]
use std::num::NonZeroU16;
#[cfg(unix)]
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const COMMAND_ERRORS: StateKey<usize> = StateKey::new("test.command.errors");
const RENAMED_COMMAND_NAME: &str = "execute_command_renamed";


#[cfg(unix)]
#[derive(Debug, Clone, PartialEq, Eq)]
enum CapturedToolDisplayEvent {
    Started {
        call_id: String,
        name: String,
        presentation_mode: Option<ToolPresentationMode>,
    },
    Chunk {
        call_id: String,
        stream: String,
        text: String,
        presentation_mode: Option<ToolPresentationMode>,
    },
    Completed {
        call_id: String,
        output: String,
        is_error: bool,
        delegated: bool,
        presentation_mode: Option<ToolPresentationMode>,
    },
}

#[cfg(unix)]
#[derive(Default)]
struct CapturingChildDisplaySink(Mutex<Vec<CapturedToolDisplayEvent>>);

#[cfg(unix)]
impl ChildDisplaySink for CapturingChildDisplaySink {
    fn record(&self, event: ChildDisplayEvent<'_>) {
        let captured = match event {
            ChildDisplayEvent::ToolStarted { event, presentation } => {
                CapturedToolDisplayEvent::Started {
                    call_id: event.call.id.clone(),
                    name: event.call.name.clone(),
                    presentation_mode: presentation.map(|presentation| presentation.mode),
                }
            }
            ChildDisplayEvent::ToolChunk { event, presentation } => {
                CapturedToolDisplayEvent::Chunk {
                    call_id: event.call_id.clone(),
                    stream: event.stream.clone(),
                    text: event.chunk.clone(),
                    presentation_mode: presentation.map(|presentation| presentation.mode),
                }
            }
            ChildDisplayEvent::ToolCompleted { event, presentation } => {
                CapturedToolDisplayEvent::Completed {
                    call_id: event.result.call_id.clone(),
                    output: event.result.output.clone(),
                    is_error: event.result.is_error,
                    delegated: event.feedback == ToolFeedback::Delegated,
                    presentation_mode: presentation.map(|presentation| presentation.mode),
                }
            }
            _ => return,
        };
        self.0.lock().expect("display sink lock").push(captured);
    }
}
/// Test-only FIFO peer: holds the gate writer and liveness reader for one command child.
///
/// The helper exits successfully only after the command child closes its liveness writer. No
/// test-side blocking FIFO open/read task exists, so timeout/panic cleanup can always kill and
/// reap the helper.
#[cfg(unix)]
struct FifoHelper {
    child: tokio::process::Child,
}

#[cfg(unix)]
impl FifoHelper {
    fn spawn(gate: &std::path::Path, liveness: &std::path::Path) -> Self {
        let child = tokio::process::Command::new("sh")
            .arg("-c")
            .arg(FIFO_HELPER_SCRIPT)
            .arg("sh")
            .arg(gate)
            .arg(liveness)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn FIFO helper");
        Self { child }
    }

    async fn readiness(&mut self) -> std::io::Result<String> {
        use tokio::io::AsyncBufReadExt;
        let stdout = self.child.stdout.as_mut().expect("FIFO helper stdout");
        let mut reader = tokio::io::BufReader::new(stdout);
        let mut line = String::new();
        reader.read_line(&mut line).await?;
        Ok(line)
    }

    async fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.child.wait().await
    }

    async fn shutdown(&mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

#[cfg(unix)]
impl Drop for FifoHelper {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

#[cfg(unix)]
struct CancelOnDrop(Scope);

#[cfg(unix)]
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

#[cfg(unix)]
const FIFO_HELPER_SCRIPT: &str = concat!(
    "exec 3>\"$1\"\n",
    "exec 4<\"$2\"\n",
    "printf 'helper-ready\\n'\n",
    "if IFS= read -r line <&4; then exit 2; fi\n",
    "exit 0\n"
);

#[cfg(unix)]
const FIFO_COMMAND_SCRIPT: &str = concat!(
    "exec 3<\"$1\"\n",
    "exec 4>\"$2\"\n",
    "printf 'ready %s\\n' \"$$\"\n",
    "IFS= read -r line <&3\n"
);

fn count_command_error<'a>(
    scope: &'a Scope,
    _payload: &'a mut ToolErrorHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let _ = scope.update_local(&COMMAND_ERRORS, |count| *count += 1);
        Ok(HookOutcome::Continue)
    })
}

/// Compliant before hook that renames the resolved bound command without changing state.
fn rename_bound_command<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.call.name = RENAMED_COMMAND_NAME.to_string();
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn deny_by_default_rejects_every_command() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let (root, _extension) = initialized(section(&workspace)).await;
    let caller = caller(&root);
    let results = execute(
        &caller,
        vec![call(
            "1",
            "execute_command",
            json!({ "program": "definitely-not-a-real-program" }),
        )],
    )
    .await;

    assert!(results[0].is_error);
    assert!(results[0].output.contains("not allowed"));
}

#[cfg(unix)]
#[tokio::test]
async fn argv_arguments_are_not_shell_interpreted() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({ "allowed_commands": ["printf"] }),
    )));
    let _extension = init(&root).await;
    let caller = caller(&root);

    let results = execute(
        &caller,
        vec![call(
            "1",
            "execute_command",
            json!({
                "program": "printf",
                "args": ["%s", "hello; rm -rf /"]
            }),
        )],
    )
    .await;

    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "hello; rm -rf /");
}

#[cfg(unix)]
#[tokio::test]
async fn combined_output_is_capped_and_flagged() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({
            "allowed_commands": ["printf"],
            "max_output_bytes": 256
        }),
    )));
    let _extension = init(&root).await;
    let caller = caller(&root);

    let results = execute(
        &caller,
        vec![call(
            "1",
            "execute_command",
            json!({
                "program": "printf",
                "args": ["%s", "x".repeat(1_000)]
            }),
        )],
    )
    .await;

    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].truncated);
    assert_eq!(results[0].output.len(), 256);
}

#[cfg(unix)]
#[tokio::test]
async fn nonzero_exit_is_an_error_with_status_and_combined_output() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({
            "allowed_commands": ["sh"],
            "max_output_bytes": 4_096
        }),
    )));
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, count_command_error)
        .expect("on_error hook registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    caller.set_local(&COMMAND_ERRORS, 0usize);

    let results = execute(
        &caller,
        vec![call(
            "1",
            "execute_command",
            json!({
                "program": "sh",
                "args": [
                    "-c",
                    "printf 'stdout-payload'; printf 'stderr-payload' >&2; exit 7"
                ]
            }),
        )],
    )
    .await;

    let result = &results[0];
    assert!(result.is_error, "{}", result.output);
    assert!(!result.truncated, "{}", result.output);
    assert!(result.output.contains("exit status: 7"), "{}", result.output);
    assert!(result.output.contains("stdout-payload"), "{}", result.output);
    assert!(result.output.contains("stderr-payload"), "{}", result.output);
    assert_eq!(
        caller
            .get_local(&COMMAND_ERRORS)
            .expect("error state type")
            .expect("error state recorded"),
        1
    );
}

#[cfg(unix)]
#[tokio::test]
async fn oversized_nonzero_exit_is_truncated_but_keeps_the_status() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({
            "allowed_commands": ["sh"],
            // 256 is the minimum permitted cap; the mandatory exit status must still survive.
            "max_output_bytes": 256
        }),
    )));
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, count_command_error)
        .expect("on_error hook registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    caller.set_local(&COMMAND_ERRORS, 0usize);

    let script = format!("printf '%s' '{}'; exit 9", "x".repeat(1_000));
    let results = execute(
        &caller,
        vec![call(
            "1",
            "execute_command",
            json!({ "program": "sh", "args": ["-c", script] }),
        )],
    )
    .await;

    let result = &results[0];
    assert!(result.is_error, "{}", result.output);
    assert!(result.truncated, "{}", result.output);
    assert_eq!(result.output.len(), 256);
    assert!(result.output.contains("exit status: 9"), "{}", result.output);
    assert!(result.output.contains('x'), "{}", result.output);
    assert_eq!(
        caller
            .get_local(&COMMAND_ERRORS)
            .expect("error state type")
            .expect("error state recorded"),
        1
    );
}

#[cfg(unix)]
#[tokio::test]
async fn working_directory_outside_workspace_is_rejected() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({ "allowed_commands": ["printf"] }),
    )));
    let _extension = init(&root).await;
    let caller = caller(&root);

    let results = execute(
        &caller,
        vec![call(
            "1",
            "execute_command",
            json!({
                "program": "printf",
                "args": ["%s", "no"],
                "cwd": temp.path().to_string_lossy().into_owned()
            }),
        )],
    )
    .await;

    assert!(results[0].is_error);
    assert!(results[0].output.contains("workspace policy violation"));
}

#[cfg(unix)]
#[tokio::test]
async fn timeout_kills_a_long_running_command() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let gate_fifo = temp.path().join("gate.fifo");
    let liveness_fifo = temp.path().join("liveness.fifo");
    for fifo in [&gate_fifo, &liveness_fifo] {
        let status = std::process::Command::new("mkfifo")
            .arg(fifo)
            .status()
            .expect("run mkfifo");
        assert!(status.success(), "mkfifo failed");
    }

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({ "allowed_commands": ["sh"] }),
    )));
    let _extension = init(&root).await;
    let caller = caller_with_policy(
        &root,
        policy(
            Vec::new(),
            workspace,
            2_000,
            4_096,
            vec!["sh".to_string()],
        ),
    );
    let _cancel = CancelOnDrop(caller.clone());
    let mut chunks = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("chunk subscription");

    let gate_argument = gate_fifo.to_string_lossy().into_owned();
    let liveness_argument = liveness_fifo.to_string_lossy().into_owned();
    let mut helper = FifoHelper::spawn(&gate_fifo, &liveness_fifo);

    let (results_tx, results_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn({
        let caller = caller.clone();
        let gate_argument = gate_argument.clone();
        let liveness_argument = liveness_argument.clone();
        async move {
            let results = execute(
                &caller,
                vec![call(
                    "1",
                    "execute_command",
                    json!({
                        "program": "sh",
                        "args": [
                            "-c",
                            FIFO_COMMAND_SCRIPT,
                            "sh",
                            gate_argument,
                            liveness_argument
                        ]
                    }),
                )],
            )
            .await;
            let _ = results_tx.send(results);
        }
    });

    let outcome = std::panic::AssertUnwindSafe(async {
        let mut stdout = String::new();
        while !stdout.contains('\n') {
            let event = tokio::time::timeout(Duration::from_secs(5), chunks.recv())
                .await
                .expect("ready chunk event")
                .expect("ready chunk envelope");
            assert_eq!(event.topic, "tool.call.output_chunk");
            assert_eq!(event.payload.call_id, "1");
            assert_eq!(event.payload.stream, "stdout");
            stdout.push_str(&event.payload.chunk);
        }
        assert!(
            stdout.starts_with("ready "),
            "unexpected readiness output '{stdout}'"
        );
        assert!(!handle.is_finished(), "command exited before timeout");

        let results = tokio::time::timeout(Duration::from_secs(5), results_rx)
            .await
            .expect("timed out command task")
            .expect("command result channel");
        assert!(results[0].is_error);
        assert!(results[0].output.contains("timed out"));

        let status = tokio::time::timeout(Duration::from_secs(5), helper.wait())
            .await
            .expect("child termination signal")
            .expect("wait FIFO helper");
        assert!(
            status.success(),
            "FIFO helper did not observe timeout termination: {status}"
        );
    })
    .catch_unwind()
    .await;

    caller.cancel();
    handle.abort();
    let _ = handle.await;
    helper.shutdown().await;

    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn caller_cancellation_kills_a_running_command() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let gate_fifo = temp.path().join("gate.fifo");
    let liveness_fifo = temp.path().join("liveness.fifo");
    for fifo in [&gate_fifo, &liveness_fifo] {
        let status = std::process::Command::new("mkfifo")
            .arg(fifo)
            .status()
            .expect("run mkfifo");
        assert!(status.success(), "mkfifo failed");
    }

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({ "allowed_commands": ["sh"] }),
    )));
    let _extension = init(&root).await;
    let caller = caller_with_policy(
        &root,
        policy(
            Vec::new(),
            workspace,
            10_000,
            4_096,
            vec!["sh".to_string()],
        ),
    );
    let _cancel = CancelOnDrop(caller.clone());
    let mut chunks = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("chunk subscription");

    let gate_argument = gate_fifo.to_string_lossy().into_owned();
    let liveness_argument = liveness_fifo.to_string_lossy().into_owned();
    let mut helper = FifoHelper::spawn(&gate_fifo, &liveness_fifo);

    let (results_tx, results_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn({
        let caller = caller.clone();
        let gate_argument = gate_argument.clone();
        let liveness_argument = liveness_argument.clone();
        async move {
            let results = execute(
                &caller,
                vec![call(
                    "1",
                    "execute_command",
                    json!({
                        "program": "sh",
                        "args": [
                            "-c",
                            FIFO_COMMAND_SCRIPT,
                            "sh",
                            gate_argument,
                            liveness_argument
                        ]
                    }),
                )],
            )
            .await;
            let _ = results_tx.send(results);
        }
    });

    let outcome = std::panic::AssertUnwindSafe(async {
        let mut stdout = String::new();
        while !stdout.contains('\n') {
            let event = tokio::time::timeout(Duration::from_secs(5), chunks.recv())
                .await
                .expect("ready chunk event")
                .expect("ready chunk envelope");
            assert_eq!(event.topic, "tool.call.output_chunk");
            assert_eq!(event.payload.call_id, "1");
            assert_eq!(event.payload.stream, "stdout");
            stdout.push_str(&event.payload.chunk);
        }
        assert!(
            stdout.starts_with("ready "),
            "unexpected readiness output '{stdout}'"
        );
        assert!(!handle.is_finished(), "command exited before cancellation");

        caller.cancel();
        let results = tokio::time::timeout(Duration::from_secs(5), results_rx)
            .await
            .expect("cancelled command task")
            .expect("command result channel");
        assert!(results[0].is_error);
        assert!(results[0].output.contains("cancelled"));

        let status = tokio::time::timeout(Duration::from_secs(5), helper.wait())
            .await
            .expect("child termination signal")
            .expect("wait FIFO helper");
        assert!(
            status.success(),
            "FIFO helper did not observe child termination: {status}"
        );
    })
    .catch_unwind()
    .await;

    caller.cancel();
    handle.abort();
    let _ = handle.await;
    helper.shutdown().await;

    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn output_chunks_stream_incrementally_before_command_exit() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let first = workspace.join("first.txt");
    let second = workspace.join("second.txt");
    let fifo = temp.path().join("gate.fifo");
    std::fs::write(&first, "first").expect("first fixture");
    std::fs::write(&second, "second").expect("second fixture");
    let status = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .expect("run mkfifo");
    assert!(status.success(), "mkfifo failed");

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({
            "allowed_commands": ["sh"],
            "max_output_bytes": 4_096,
            "default_timeout_ms": 30_000
        }),
    )));
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mut chunks = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("chunk subscription");

    let script = "cat \"$1\"; IFS= read -r line < \"$2\"; cat \"$3\"";
    let handle = tokio::spawn({
        let caller = caller.clone();
        let first = first.to_string_lossy().into_owned();
        let fifo_arg = fifo.to_string_lossy().into_owned();
        let second = second.to_string_lossy().into_owned();
        async move {
            execute(
                &caller,
                vec![call(
                    "stream-call",
                    "execute_command",
                    json!({
                        "program": "sh",
                        "args": ["-c", script, "sh", first, fifo_arg, second],
                    }),
                )],
            )
            .await
        }
    });

    let mut stdout_text = String::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while stdout_text.len() < "first".len() {
        assert!(Instant::now() < deadline, "first chunk never arrived");
        let event = tokio::time::timeout(Duration::from_secs(5), chunks.recv())
            .await
            .expect("first chunk event")
            .expect("chunk event");
        assert_eq!(event.topic, "tool.call.output_chunk");
        assert_eq!(event.source, "rcode-tool-runtime");
        assert_eq!(event.payload.call_id, "stream-call");
        assert_eq!(event.payload.stream, "stdout");
        assert_eq!(event.payload.session_id, SessionId::new("session-1"));
        assert_eq!(event.payload.agent_id, AgentId::new("agent-1"));
        assert_eq!(event.payload.turn_id, TurnId::new("turn-1"));
        assert!(!event.payload.chunk.contains('\u{FFFD}'));
        stdout_text.push_str(&event.payload.chunk);
        assert!(
            "first".starts_with(stdout_text.as_str()),
            "unexpected chunk prefix '{stdout_text}'"
        );
    }
    assert_eq!(stdout_text, "first");
    assert!(
        !handle.is_finished(),
        "command exited before the gate was released"
    );

    let fifo_writer = fifo.clone();
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        let mut gate = std::fs::OpenOptions::new().write(true).open(&fifo_writer)?;
        std::io::Write::write_all(&mut gate, b"go\n")
    })
    .await
    .expect("gate task")
    .expect("open and write fifo");

    let results = handle.await.expect("execution task");
    assert_eq!(results.len(), 1);
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(!results[0].truncated);
    assert_eq!(results[0].call_id, "stream-call");
    assert_eq!(results[0].output, "firstsecond");

    let deadline = Instant::now() + Duration::from_secs(5);
    while stdout_text.len() < "firstsecond".len() {
        assert!(Instant::now() < deadline, "second chunk never arrived");
        let event = tokio::time::timeout(Duration::from_secs(5), chunks.recv())
            .await
            .expect("second chunk event")
            .expect("chunk event");
        assert_eq!(event.payload.call_id, "stream-call");
        assert_eq!(event.payload.stream, "stdout");
        assert!(!event.payload.chunk.contains('\u{FFFD}'));
        stdout_text.push_str(&event.payload.chunk);
        assert!(
            "firstsecond".starts_with(stdout_text.as_str()),
            "unexpected chunk prefix '{stdout_text}'"
        );
    }
    assert_eq!(stdout_text, results[0].output);
}

#[cfg(unix)]
#[tokio::test]
async fn child_display_sink_captures_command_start_chunks_and_success_and_error_completion() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, _) = common::initialized(section_with(
        &workspace,
        json!({
            "allowed_commands": ["sh"],
            "max_output_bytes": 4_096,
            "default_timeout_ms": 30_000
        }),
    ))
    .await;
    let caller = caller(&root);
    let sink = Arc::new(CapturingChildDisplaySink::default());
    caller.set_local(
        &keys::CHILD_DISPLAY_SINK,
        sink.clone() as Arc<dyn ChildDisplaySink>,
    );

    let assert_capture =
        |events: Vec<CapturedToolDisplayEvent>,
         call_id: &str,
         chunk_text: &str,
         result_output: &str,
         is_error: bool| {
            assert!(events.len() >= 3, "expected start, chunk, and completion");
            assert_eq!(
                events.first(),
                Some(&CapturedToolDisplayEvent::Started {
                    call_id: call_id.to_string(),
                    name: "execute_command".to_string(),
                    presentation_mode: Some(ToolPresentationMode::Stream),
                })
            );
            assert_eq!(
                events.last(),
                Some(&CapturedToolDisplayEvent::Completed {
                    call_id: call_id.to_string(),
                    output: result_output.to_string(),
                    is_error,
                    delegated: false,
                    presentation_mode: Some(ToolPresentationMode::Stream),
                })
            );
            let chunks = events[1..events.len() - 1]
                .iter()
                .map(|event| match event {
                    CapturedToolDisplayEvent::Chunk {
                        call_id: chunk_call_id,
                        stream,
                        text,
                        presentation_mode,
                    } => {
                        assert_eq!(chunk_call_id, call_id);
                        assert_eq!(stream, "stdout");
                        assert_eq!(*presentation_mode, Some(ToolPresentationMode::Stream));
                        text.as_str()
                    }
                    event => panic!("unexpected event between start and completion: {event:?}"),
                })
                .collect::<String>();
            assert_eq!(chunks, chunk_text);
        };

    let success = execute(
        &caller,
        vec![call(
            "capture-success",
            "execute_command",
            json!({"program": "sh", "args": ["-c", "printf success"]}),
        )],
    )
    .await;
    assert_eq!(success[0].output, "success");
    assert!(!success[0].is_error);
    let events = std::mem::take(&mut *sink.0.lock().expect("display sink lock"));
    assert_capture(
        events,
        "capture-success",
        "success",
        &success[0].output,
        false,
    );

    let failure = execute(
        &caller,
        vec![call(
            "capture-failure",
            "execute_command",
            json!({"program": "sh", "args": ["-c", "printf failure; exit 7"]}),
        )],
    )
    .await;
    assert!(failure[0].is_error);
    assert!(failure[0].output.contains("failure"));
    let events = std::mem::take(&mut *sink.0.lock().expect("display sink lock"));
    assert_capture(
        events,
        "capture-failure",
        "failure",
        &failure[0].output,
        true,
    );
}

#[cfg(unix)]
#[tokio::test]
async fn direct_command_chunk_capture_without_handle_has_no_presentation() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, _) = common::initialized(section_with(
        &workspace,
        json!({
            "allowed_commands": ["sh"],
            "max_output_bytes": 4_096,
            "default_timeout_ms": 30_000
        }),
    ))
    .await;
    let caller = caller(&root);
    let sink = Arc::new(CapturingChildDisplaySink::default());
    caller.set_local(
        &keys::CHILD_DISPLAY_SINK,
        sink.clone() as Arc<dyn ChildDisplaySink>,
    );
    let tool = common::registry(&root)
        .get("execute_command")
        .expect("execute_command tool");
    let mut arguments = call(
        "direct-capture",
        "execute_command",
        json!({"program": "sh", "args": ["-c", "printf direct"]}),
    )
    .arguments;
    arguments.insert("__rcode_call_id".to_string(), json!("direct-capture"));
    let policy = workspace_policy(&caller);
    let output = tool
        .execute(&caller, &policy, arguments)
        .await
        .expect("direct command");
    assert_eq!(output, "direct");

    let events = std::mem::take(&mut *sink.0.lock().expect("display sink lock"));
    assert!(!events.is_empty(), "expected direct command chunks");
    let mut text = String::new();
    for event in &events {
        match event {
            CapturedToolDisplayEvent::Chunk {
                call_id,
                stream,
                text: chunk,
                presentation_mode,
            } => {
                assert_eq!(call_id, "direct-capture");
                assert_eq!(stream, "stdout");
                assert_eq!(*presentation_mode, None);
                text.push_str(chunk);
            }
            other => panic!("unexpected direct capture event: {other:?}"),
        }
    }
    assert_eq!(text, "direct");
}

#[cfg(unix)]
#[tokio::test]
async fn renamed_bound_command_keeps_chunk_identity_and_post_hook_names() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({
            "allowed_commands": ["sh"],
            "max_output_bytes": 4_096,
            "default_timeout_ms": 30_000
        }),
    )));
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, rename_bound_command)
        .expect("before hook registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)
        .expect("call started subscription");
    let mut chunks = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("chunk subscription");
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call completed subscription");
    let mut batch_completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_COMPLETED, ScopeFilter::All)
        .expect("batch completed subscription");

    let results = execute(
        &caller,
        vec![call(
            "rename-call",
            "execute_command",
            json!({
                "program": "sh",
                "args": ["-c", "printf out; printf err >&2"],
            }),
        )],
    )
    .await;
    assert_eq!(results.len(), 1);
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].call_id, "rename-call");
    assert_eq!(results[0].name, RENAMED_COMMAND_NAME);

    let started = started
        .recv()
        .now_or_never()
        .expect("call started event")
        .expect("call started envelope");
    assert_eq!(started.payload.call.id, "rename-call");
    assert_eq!(started.payload.call.name, RENAMED_COMMAND_NAME);
    let session_id = started.payload.session_id.clone();
    let agent_id = started.payload.agent_id.clone();
    let turn_id = started.payload.turn_id.clone();

    let completed = completed
        .recv()
        .now_or_never()
        .expect("call completed event")
        .expect("call completed envelope");
    assert_eq!(completed.payload.result.call_id, "rename-call");
    assert_eq!(completed.payload.result.name, RENAMED_COMMAND_NAME);
    assert_eq!(completed.payload.session_id, session_id);
    assert_eq!(completed.payload.agent_id, agent_id);
    assert_eq!(completed.payload.turn_id, turn_id);

    let batch_done = batch_completed
        .recv()
        .now_or_never()
        .expect("batch completed event")
        .expect("batch completed envelope");
    assert_eq!(batch_done.payload.results.len(), 1);
    assert_eq!(batch_done.payload.results[0].call_id, "rename-call");
    assert_eq!(batch_done.payload.results[0].name, RENAMED_COMMAND_NAME);
    assert_eq!(batch_done.payload.session_id, session_id);
    assert_eq!(batch_done.payload.agent_id, agent_id);
    assert_eq!(batch_done.payload.turn_id, turn_id);

    let mut chunk_events = Vec::new();
    while let Some(envelope) = chunks.recv().now_or_never().flatten() {
        chunk_events.push(envelope);
    }
    assert!(!chunk_events.is_empty(), "expected real output chunks");

    let mut stdout_text = String::new();
    let mut stderr_text = String::new();
    for event in &chunk_events {
        assert_eq!(event.payload.call_id, "rename-call");
        assert_eq!(event.payload.session_id, session_id);
        assert_eq!(event.payload.agent_id, agent_id);
        assert_eq!(event.payload.turn_id, turn_id);
        match event.payload.stream.as_str() {
            "stdout" => stdout_text.push_str(&event.payload.chunk),
            "stderr" => stderr_text.push_str(&event.payload.chunk),
            other => panic!("unexpected stream label '{other}'"),
        }
    }
    assert_eq!(stdout_text, "out");
    assert_eq!(stderr_text, "err");
}

#[cfg(unix)]
#[tokio::test]
async fn output_chunks_label_stdout_and_stderr() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({ "allowed_commands": ["sh"], "max_output_bytes": 4_096 }),
    )));
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mut chunks = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("chunk subscription");

    let results = execute(
        &caller,
        vec![call(
            "both-call",
            "execute_command",
            json!({
                "program": "sh",
                "args": ["-c", "printf out; printf err >&2"],
            }),
        )],
    )
    .await;

    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].output.contains("out"), "{}", results[0].output);
    assert!(results[0].output.contains("err"), "{}", results[0].output);

    let mut stdout_text = String::new();
    let mut stderr_text = String::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while stdout_text.len() < "out".len() || stderr_text.len() < "err".len() {
        assert!(
            Instant::now() < deadline,
            "stdout/stderr chunks never arrived"
        );
        let event = tokio::time::timeout(Duration::from_secs(5), chunks.recv())
            .await
            .expect("chunk event")
            .expect("chunk event");
        assert_eq!(event.payload.call_id, "both-call");
        match event.payload.stream.as_str() {
            "stdout" => stdout_text.push_str(&event.payload.chunk),
            "stderr" => stderr_text.push_str(&event.payload.chunk),
            other => panic!("unexpected stream label '{other}'"),
        }
    }
    assert_eq!(stdout_text, "out");
    assert_eq!(stderr_text, "err");
}

#[cfg(unix)]
#[tokio::test]
async fn output_chunks_replace_invalid_utf8() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({ "allowed_commands": ["sh"], "max_output_bytes": 4_096 }),
    )));
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mut chunks = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("chunk subscription");

    let results = execute(
        &caller,
        vec![call(
            "invalid-call",
            "execute_command",
            json!({
                "program": "sh",
                "args": ["-c", "printf 'A\\377B'"],
            }),
        )],
    )
    .await;

    let expected = "A\u{FFFD}B";
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(!results[0].truncated);
    assert_eq!(results[0].output, expected);

    let mut text = String::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while text.len() < expected.len() {
        assert!(Instant::now() < deadline, "replacement chunk never arrived");
        let event = tokio::time::timeout(Duration::from_secs(5), chunks.recv())
            .await
            .expect("chunk event")
            .expect("chunk event");
        assert_eq!(event.payload.call_id, "invalid-call");
        assert_eq!(event.payload.stream, "stdout");
        text.push_str(&event.payload.chunk);
    }
    assert_eq!(text, expected);
}

#[cfg(unix)]
#[tokio::test]
async fn output_chunks_share_the_utf8_budget() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({ "allowed_commands": ["sh"], "max_output_bytes": 256 }),
    )));
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mut chunks = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("chunk subscription");

    let script = format!("printf '{}'", "\\377".repeat(100));
    let results = execute(
        &caller,
        vec![call(
            "capped-call",
            "execute_command",
            json!({ "program": "sh", "args": ["-c", script] }),
        )],
    )
    .await;

    // 100 invalid bytes expand to 300 UTF-8 bytes; the 256-byte cap cuts at a character
    // boundary, so the final result and the event stream both stop after 85 replacements.
    let expected = "\u{FFFD}".repeat(85);
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].truncated);
    assert_eq!(results[0].output, expected);

    let mut text = String::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while text.len() < expected.len() {
        assert!(Instant::now() < deadline, "chunk budget never filled");
        let event = tokio::time::timeout(Duration::from_secs(5), chunks.recv())
            .await
            .expect("chunk event")
            .expect("chunk event");
        assert_eq!(event.payload.call_id, "capped-call");
        assert_eq!(event.payload.stream, "stdout");
        text.push_str(&event.payload.chunk);
    }
    assert_eq!(text, expected);
    assert!(text.len() <= 256);
    assert!(text.chars().all(|character| character == '\u{FFFD}'));
}

#[cfg(unix)]
fn direct_command_arguments(
    gate: &std::path::Path,
    liveness: &std::path::Path,
) -> serde_json::Map<String, serde_json::Value> {
    json!({
        "program": "sh",
        "args": [
            "-c",
            FIFO_COMMAND_SCRIPT,
            "sh",
            gate.to_string_lossy().into_owned(),
            liveness.to_string_lossy().into_owned()
        ]
    })
    .as_object()
    .cloned()
    .unwrap_or_default()
}

/// Unix-only workspace/FIFO plumbing shared by the direct `Tool::execute` tests.
#[cfg(unix)]
#[allow(dead_code)]
struct DirectCommandFixture {
    _temp: TempDir,
    _root: Scope,
    _extension: Arc<dyn rcode_core::Extension>,
    caller: Scope,
    tool: Arc<dyn Tool>,
    gate_fifo: std::path::PathBuf,
    liveness_fifo: std::path::PathBuf,
}

#[cfg(unix)]
async fn direct_command_fixture(timeout_ms: u64) -> DirectCommandFixture {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let gate_fifo = temp.path().join("gate.fifo");
    let liveness_fifo = temp.path().join("liveness.fifo");
    for fifo in [&gate_fifo, &liveness_fifo] {
        let status = std::process::Command::new("mkfifo")
            .arg(fifo)
            .status()
            .expect("run mkfifo");
        assert!(status.success(), "mkfifo failed");
    }

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({ "allowed_commands": ["sh"] }),
    )));
    let extension = init(&root).await;
    let caller = caller_with_policy(
        &root,
        policy(
            Vec::new(),
            workspace,
            timeout_ms,
            4_096,
            vec!["sh".to_string()],
        ),
    );
    let tool = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service")
        .get("execute_command")
        .expect("execute_command tool");

    DirectCommandFixture {
        _temp: temp,
        _root: root,
        _extension: extension,
        caller,
        tool,
        gate_fifo,
        liveness_fifo,
    }
}

/// Direct `Tool::execute` timeout: the built-in kills the child on its own internal timeout.
///
/// This bypasses the executor, so the policy snapshot is passed explicitly and only the tool's
/// own `default_timeout_ms` deadline applies.
#[cfg(unix)]
#[tokio::test]
async fn direct_execute_times_out_and_kills_the_child() {
    let fixture = direct_command_fixture(2_000).await;
    let _cancel = CancelOnDrop(fixture.caller.clone());
    let arguments = direct_command_arguments(&fixture.gate_fifo, &fixture.liveness_fifo);
    let mut helper = FifoHelper::spawn(&fixture.gate_fifo, &fixture.liveness_fifo);
    let policy = workspace_policy(&fixture.caller);

    // The command spawns inside `execute`, so it must run concurrently with the FIFO
    // choreography: the helper only reports readiness after the child opens the gate writer and
    // liveness reader that `execute` creates.
    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn({
        let caller = fixture.caller.clone();
        let tool = Arc::clone(&fixture.tool);
        let policy = policy.clone();
        async move {
            let result = tool.execute(&caller, &policy, arguments).await;
            let _ = result_tx.send(result);
        }
    });

    let outcome = std::panic::AssertUnwindSafe(async {
        let readiness = tokio::time::timeout(Duration::from_secs(5), helper.readiness())
            .await
            .expect("FIFO helper readiness")
            .expect("FIFO helper readiness line");
        assert_eq!(readiness, "helper-ready\n", "unexpected readiness '{readiness}'");
        assert!(!handle.is_finished(), "command exited before the internal timeout");

        let result = tokio::time::timeout(Duration::from_secs(5), result_rx)
            .await
            .expect("timed out direct execution")
            .expect("direct execution channel");
        match result {
            Err(CoreError::Timeout { timeout_ms, .. }) => assert_eq!(timeout_ms, 2_000),
            other => panic!("expected a timeout error, got {other:?}"),
        }

        let status = tokio::time::timeout(Duration::from_secs(5), helper.wait())
            .await
            .expect("child termination signal")
            .expect("wait FIFO helper");
        assert!(
            status.success(),
            "FIFO helper did not observe timeout termination: {status}"
        );
    })
    .catch_unwind()
    .await;

    fixture.caller.cancel();
    handle.abort();
    let _ = handle.await;
    helper.shutdown().await;

    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// Direct `Tool::execute` cancellation: caller cancellation interrupts capture and kills the
/// child, surfacing `CoreError::Cancelled`.
#[cfg(unix)]
#[tokio::test]
async fn direct_execute_observes_caller_cancellation() {
    let fixture = direct_command_fixture(30_000).await;
    let _cancel = CancelOnDrop(fixture.caller.clone());
    let arguments = direct_command_arguments(&fixture.gate_fifo, &fixture.liveness_fifo);
    let mut helper = FifoHelper::spawn(&fixture.gate_fifo, &fixture.liveness_fifo);
    let policy = workspace_policy(&fixture.caller);

    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn({
        let caller = fixture.caller.clone();
        let tool = Arc::clone(&fixture.tool);
        let policy = policy.clone();
        async move {
            let result = tool.execute(&caller, &policy, arguments).await;
            let _ = result_tx.send(result);
        }
    });

    let outcome = std::panic::AssertUnwindSafe(async {
        let readiness = tokio::time::timeout(Duration::from_secs(5), helper.readiness())
            .await
            .expect("FIFO helper readiness")
            .expect("FIFO helper readiness line");
        assert_eq!(readiness, "helper-ready\n", "unexpected readiness '{readiness}'");
        assert!(!handle.is_finished(), "command exited before cancellation");

        fixture.caller.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), result_rx)
            .await
            .expect("cancelled direct execution")
            .expect("direct execution channel");
        assert!(
            matches!(result, Err(CoreError::Cancelled)),
            "expected a cancellation error, got {result:?}"
        );

        let status = tokio::time::timeout(Duration::from_secs(5), helper.wait())
            .await
            .expect("child termination signal")
            .expect("wait FIFO helper");
        assert!(
            status.success(),
            "FIFO helper did not observe cancellation termination: {status}"
        );
    })
    .catch_unwind()
    .await;

    fixture.caller.cancel();
    handle.abort();
    let _ = handle.await;
    helper.shutdown().await;

    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn execute_command_omitted_args_preserve_workspace_cwd_default() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "allowed_commands": ["/bin/pwd"] }),
    ))
    .await;

    let definition = common::registry(&root)
        .get("execute_command")
        .expect("execute_command tool")
        .definition();
    let schema = definition
        .raw_json_schema
        .as_ref()
        .expect("command JSON Schema");
    assert_eq!(schema["properties"]["args"]["items"]["type"], "string");
    assert_eq!(schema["properties"]["args"]["default"], json!([]));
    let args = definition
        .parameters
        .iter()
        .find(|parameter| parameter.name == "args")
        .expect("args parameter");
    assert!(!args.required);
    assert_eq!(args.param_type, ParamType::Array);
    assert_eq!(args.default, Some(json!([])));
    let cwd = definition
        .parameters
        .iter()
        .find(|parameter| parameter.name == "cwd")
        .expect("cwd parameter");
    assert!(!cwd.required);
    assert!(cwd.default.is_none());

    let caller = caller(&root);
    let omitted = execute(
        &caller,
        vec![call(
            "omitted-default",
            "execute_command",
            json!({ "program": "/bin/pwd" }),
        )],
    )
    .await;
    let explicit = execute(
        &caller,
        vec![call(
            "explicit-default",
            "execute_command",
            json!({
                "program": "/bin/pwd",
                "args": [],
                "cwd": workspace.to_string_lossy().into_owned()
            }),
        )],
    )
    .await;

    assert!(!omitted[0].is_error, "{}", omitted[0].output);
    assert!(!explicit[0].is_error, "{}", explicit[0].output);
    assert_eq!(omitted[0].output, explicit[0].output);
    assert_eq!(
        omitted[0].output.trim_end(),
        workspace
            .canonicalize()
            .expect("canonical workspace")
            .to_string_lossy()
            .into_owned()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn command_result_markdown_escapes_fences_and_preserves_blank_lines() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "allowed_commands": ["sh"], "max_output_bytes": 4_096 }),
    ))
    .await;
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let request = call(
        "fence-blank",
        "execute_command",
        json!({
            "program": "sh",
            "args": ["-c", "printf 'first\\n\\n```\\nlast'"]
        }),
    );
    let results = execute(&caller, vec![request.clone()]).await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "first\n\n```\nlast");

    let completed: Vec<_> = completed
        .drain_observer_snapshot()
        .expect("observer subscription")
        .into_iter()
        .map(|envelope| (*envelope.payload).clone())
        .collect();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].status, ToolPresentationStatus::Succeeded);
    assert_eq!(completed[0].result_header_suffix, None);
    assert_eq!(completed[0].result_max_lines, NonZeroU16::new(8));
    let markdown = completed[0]
        .result_markdown
        .as_deref()
        .expect("command result markdown");
    assert_eq!(markdown, "````\nfirst\n\n```\nlast\n````");

    let messages = vec![
        DialogMessage::assistant("running", vec![request], 1),
        DialogMessage::tool_result(&results[0], 2),
    ];
    let registry = common::registry(&root);
    let replay = ToolPresentation::history_results(
        &completed[0].session_id,
        &messages,
        registry.as_ref(),
    );
    let display = replay.get(&1).expect("replayed command display");
    assert_eq!(display.markdown, markdown);
    assert_eq!(display.max_lines, NonZeroU16::new(8));
    assert_eq!(display.header_suffix, None);
}
