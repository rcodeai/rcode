//! `execute_command`: deny-by-default allowlist, direct argv execution, timeout/cancellation
//! kill, a bounded combined stdout/stderr capture, and error results for nonzero exits.
//!
//! Spec: TOOL-API-04, TOOL-ACC-04, TOOL-EXC-03

use crate::events::{self, Identity};
use crate::policy;
use crate::tools::{
    optional_string_argument, parameter, raw_schema_from_parameters, string_argument,
    string_array_argument,
};
use async_trait::async_trait;
use futures_util::future::{self, Either};
use futures_util::pin_mut;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    ParamType, Tool, ToolCallRequest, ToolCallResult, ToolDefinition, ToolPresentationHandle,
    ToolPresentationHints, ToolPresentationMode, ToolPreview, ToolPreviewKind, WorkspacePolicy,
    TOOL_PRESENTATION_LIVE_PREVIEW_MAX_BYTES,
};
use serde_json::{Map, Value};
use std::io::ErrorKind;
use std::path::Path;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::{Child, Command};

/// Reserved built-in name shared by registration, execution dispatch, and detection.
pub(crate) const EXECUTE_COMMAND_TOOL_NAME: &str = "execute_command";
const COMMAND_PREVIEW_TITLE: &str = "Execute command";
const COMMAND_DISPLAY_ID: &str = "rcode.execute_command";
const COMMAND_PREVIEW_MAX_LINES: u16 = 8;
const PROGRAM_ARGUMENT: &str = "program";
const ARGS_ARGUMENT: &str = "args";
const CWD_ARGUMENT: &str = "cwd";

/// Internal out-of-band key carrying the request id into the streaming capture loop; inserted
/// after argument validation and never exposed to the model or hooks.
pub(crate) const CALL_ID_ARGUMENT: &str = "__rcode_call_id";

/// Executes one allowlisted binary directly via argv, never through a shell.
///
/// Spec: TOOL-API-04, TOOL-ACC-04, TOOL-EXC-03
pub(crate) struct ExecuteCommandTool;

#[async_trait]
impl Tool for ExecuteCommandTool {
    fn definition(&self) -> ToolDefinition {
        let parameters = vec![
            parameter(
                PROGRAM_ARGUMENT,
                "Executable name or path; must appear verbatim in allowed_commands",
                ParamType::String,
                true,
                None,
            ),
            parameter(
                ARGS_ARGUMENT,
                "Arguments passed directly as argv, without shell interpretation",
                ParamType::Array,
                false,
                Some(Value::Array(Vec::new())),
            ),
            parameter(
                CWD_ARGUMENT,
                "Working directory inside the workspace (defaults to the root)",
                ParamType::String,
                false,
                None,
            ),
        ];
        ToolDefinition {
            name: EXECUTE_COMMAND_TOOL_NAME.to_string(),
            description: "Run one allowlisted executable with an argv array inside the workspace"
                .to_string(),
            raw_json_schema: Some(raw_schema_from_parameters(&parameters)),
            parameters,
        }
    }

    fn presentation(&self, _call: &ToolCallRequest) -> ToolPresentationHints {
        ToolPresentationHints {
            mode: ToolPresentationMode::Stream,
            title: Some(COMMAND_PREVIEW_TITLE.to_string()),
            summary: Some("Command output stream".to_string()),
        }
    }

    fn display_id(&self) -> Option<&str> {
        Some(COMMAND_DISPLAY_ID)
    }

    /// Presents canonical command output as literal Markdown code using a fence longer than any
    /// backtick run in the output, so command output cannot inject or close the fence.
    ///
    /// Spec: TOOL-API-03, TOOL-API-04, PROTO-API-13
    fn render_result(
        &self,
        _call: &ToolCallRequest,
        result: &ToolCallResult,
        _extra: Option<&Map<String, Value>>,
    ) -> Option<String> {
        fenced_markdown(&result.output)
    }

    async fn execute(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.execute_with_presentation(scope, workspace_policy, arguments, None)
            .await
    }

    async fn execute_presented(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<String> {
        self.execute_with_presentation(
            scope,
            workspace_policy,
            arguments,
            Some(presentation),
        )
        .await
    }
}

impl ExecuteCommandTool {
    async fn execute_with_presentation(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        mut arguments: Map<String, Value>,
        presentation: Option<ToolPresentationHandle>,
    ) -> CoreResult<String> {
        let call_id = arguments
            .remove(CALL_ID_ARGUMENT)
            .and_then(|value| value.as_str().map(str::to_owned));
        let program = string_argument(&arguments, PROGRAM_ARGUMENT)?;
        let argv = string_array_argument(&arguments, ARGS_ARGUMENT)?;
        let requested_cwd = optional_string_argument(&arguments, CWD_ARGUMENT)?;
        let boundaries = policy::resolve_boundaries(workspace_policy).await?;

        if !workspace_policy
            .allowed_commands
            .iter()
            .any(|allowed| allowed == program)
        {
            return Err(policy::tool_error(format!(
                "command '{program}' is not allowed by the workspace policy"
            )));
        }

        let working_directory = match requested_cwd {
            Some(path) => {
                let target = policy::resolve_target(&boundaries, Path::new(path));
                let canonical = tokio::fs::canonicalize(&target)
                    .await
                    .map_err(|error| {
                        policy::io_error("resolve command working directory", &target, error)
                    })?;
                policy::ensure_within(&boundaries, &canonical, "execute command")?;
                let metadata = tokio::fs::metadata(&canonical).await.map_err(|error| {
                    policy::io_error("inspect command working directory", &canonical, error)
                })?;
                if !metadata.is_dir() {
                    return Err(policy::tool_error(format!(
                        "command working directory '{}' is not a directory",
                        canonical.display()
                    )));
                }
                canonical
            }
            None => boundaries.workspace_root.clone(),
        };

        // Direct argv execution: no `sh -c` / `cmd /C` interpolation (TOOL-EXC-03).
        let mut command = Command::new(program);
        command
            .args(&argv)
            .current_dir(&working_directory)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command
            .spawn()
            .map_err(|error| policy::io_error("spawn command", Path::new(program), error))?;

        let cap = workspace_policy.max_output_bytes;
        let timeout_ms = workspace_policy.default_timeout_ms;
        // Chunk events are observational; the batch executor guarantees both inherited identity
        // states. If this tool is invoked directly without them, only chunk publication is
        // suppressed.
        let identity = Identity::from_scope(scope).ok();
        let outcome = {
            let capture = capture_output(
                &mut child,
                cap,
                scope,
                identity.as_ref(),
                call_id.as_deref(),
                presentation.as_ref(),
            );
            let timed = tokio::time::timeout(Duration::from_millis(timeout_ms), capture);
            pin_mut!(timed);
            let cancelled = scope.cancellation().cancelled();
            pin_mut!(cancelled);
            match future::select(cancelled, timed).await {
                Either::Left(_) => Err(CoreError::Cancelled),
                Either::Right((Ok(Ok((text, status))), _)) => Ok((text, status)),
                Either::Right((Ok(Err(error)), _)) => Err(policy::io_error(
                    "capture command output",
                    Path::new(program),
                    error,
                )),
                Either::Right((Err(_elapsed), _)) => Err(CoreError::Timeout {
                    operation: format!("command '{program}'"),
                    timeout_ms,
                }),
            }
        };

        if outcome.is_err() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        let (text, status) = outcome?;
        if status.success() {
            Ok(text)
        } else {
            // TOOL-API-04 / TOOL-ACC-04: nonzero exits are tool errors whose output keeps both
            // the exit status and the captured stdout/stderr for the executor's bounded error
            // result.
            Err(policy::tool_error(format!("{status}\n{text}")))
        }
    }
}

async fn capture_output<'a>(
    child: &mut Child,
    cap: usize,
    scope: &'a Scope,
    identity: Option<&'a Identity>,
    call_id: Option<&'a str>,
    presentation: Option<&'a ToolPresentationHandle>,
) -> std::io::Result<(String, ExitStatus)> {
    let mut stdout = child.stdout.take().ok_or_else(|| {
        std::io::Error::new(ErrorKind::Other, "command stdout pipe is unavailable")
    })?;
    let mut stderr = child.stderr.take().ok_or_else(|| {
        std::io::Error::new(ErrorKind::Other, "command stderr pipe is unavailable")
    })?;

    let mut collected = Vec::with_capacity(cap.saturating_add(1));
    let mut stdout_buffer = [0_u8; 8192];
    let mut stderr_buffer = [0_u8; 8192];
    let mut stdout_open = true;
    let mut stderr_open = true;
    let mut emitter = if (identity.is_some() && call_id.is_some()) || presentation.is_some() {
        Some(ChunkEmitter::new(
            scope,
            identity,
            call_id,
            presentation,
            cap,
        ))
    } else {
        None
    };

    while stdout_open || stderr_open {
        if stdout_open && stderr_open {
            let (read, from_stdout) = {
                let stdout_read = stdout.read(&mut stdout_buffer);
                pin_mut!(stdout_read);
                let stderr_read = stderr.read(&mut stderr_buffer);
                pin_mut!(stderr_read);
                match future::select(stdout_read, stderr_read).await {
                    Either::Left((read, _)) => (read, true),
                    Either::Right((read, _)) => (read, false),
                }
            };
            if from_stdout {
                stdout_open = absorb(
                    read,
                    &stdout_buffer,
                    &mut collected,
                    cap,
                    &mut emitter,
                    Stream::Stdout,
                )
                .await?;
            } else {
                stderr_open = absorb(
                    read,
                    &stderr_buffer,
                    &mut collected,
                    cap,
                    &mut emitter,
                    Stream::Stderr,
                )
                .await?;
            }
        } else if stdout_open {
            stdout_open = absorb(
                stdout.read(&mut stdout_buffer).await,
                &stdout_buffer,
                &mut collected,
                cap,
                &mut emitter,
                Stream::Stdout,
            )
            .await?;
        } else {
            stderr_open = absorb(
                stderr.read(&mut stderr_buffer).await,
                &stderr_buffer,
                &mut collected,
                cap,
                &mut emitter,
                Stream::Stderr,
            )
            .await?;
        }
    }

    if let Some(emitter) = emitter.as_mut() {
        emitter
            .finish(collected.len() >= cap.saturating_add(1))
            .await;
    }

    // Reap the child and retain the status so the caller can classify nonzero exits.
    let status = child.wait().await?;
    Ok((decode_output(collected), status))
}

/// Appends up to the capture budget while still draining the pipe, feeding newly captured bytes
/// to the chunk emitter; returns whether the stream is still open.
async fn absorb<'a>(
    read: std::io::Result<usize>,
    buffer: &[u8],
    collected: &mut Vec<u8>,
    cap: usize,
    emitter: &mut Option<ChunkEmitter<'a>>,
    stream: Stream,
) -> std::io::Result<bool> {
    let read = read?;
    if read == 0 {
        return Ok(false);
    }
    let room = cap.saturating_add(1).saturating_sub(collected.len());
    let taken = read.min(room);
    collected.extend_from_slice(&buffer[..taken]);
    if let Some(emitter) = emitter.as_mut() {
        emitter.push(stream, &buffer[..taken]).await;
    }
    Ok(true)
}

/// Stream label and decoder selection for one captured pipe.
#[derive(Clone, Copy)]
enum Stream {
    Stdout,
    Stderr,
}

impl Stream {
    fn label(self) -> &'static str {
        match self {
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
        }
    }
}

/// Publishes captured reads while enforcing the call-wide UTF-8 chunk budget.
///
/// Spec: TOOL-API-04, TOOL-ACC-04, CTR-EVT-01
struct ChunkEmitter<'a> {
    scope: &'a Scope,
    identity: Option<&'a Identity>,
    call_id: Option<&'a str>,
    presentation: Option<&'a ToolPresentationHandle>,
    budget: usize,
    emitted: usize,
    exhausted: bool,
    preview_message: String,
    stdout: Utf8Stream,
    stderr: Utf8Stream,
}

impl<'a> ChunkEmitter<'a> {
    fn new(
        scope: &'a Scope,
        identity: Option<&'a Identity>,
        call_id: Option<&'a str>,
        presentation: Option<&'a ToolPresentationHandle>,
        budget: usize,
    ) -> Self {
        Self {
            scope,
            identity,
            call_id,
            presentation,
            budget,
            emitted: 0,
            exhausted: false,
            preview_message: String::new(),
            stdout: Utf8Stream::new(),
            stderr: Utf8Stream::new(),
        }
    }

    async fn push(&mut self, stream: Stream, bytes: &[u8]) {
        if self.exhausted || bytes.is_empty() {
            return;
        }
        let text = match stream {
            Stream::Stdout => self.stdout.push(bytes),
            Stream::Stderr => self.stderr.push(bytes),
        };
        if !text.is_empty() {
            self.emit(stream.label(), text).await;
        }
    }

    async fn emit(&mut self, stream: &'static str, text: String) {
        if self.exhausted || text.is_empty() {
            return;
        }
        let remaining = self.budget.saturating_sub(self.emitted);
        let mut fit = remaining.min(text.len());
        while fit > 0 && !text.is_char_boundary(fit) {
            fit -= 1;
        }
        if fit == 0 {
            self.exhaust();
            return;
        }
        let truncated = fit < text.len();
        let chunk = if truncated {
            text[..fit].to_string()
        } else {
            text
        };
        self.emitted = self.emitted.saturating_add(chunk.len());
        if let Some(presentation) = self.presentation {
            append_preview_tail(&mut self.preview_message, &chunk);
            presentation.set_preview(Some(ToolPreview {
                title: COMMAND_PREVIEW_TITLE.to_string(),
                message: self.preview_message.clone(),
                max_lines: COMMAND_PREVIEW_MAX_LINES,
                kind: ToolPreviewKind::Tool,
            }));
        }
        if let (Some(identity), Some(call_id)) = (self.identity, self.call_id) {
            events::publish_output_chunk(
                self.scope,
                identity,
                call_id,
                stream,
                chunk,
                self.presentation,
            )
            .await;
        }
        if truncated || self.emitted >= self.budget {
            self.exhaust();
        }
    }

    async fn finish(&mut self, capture_budget_cut: bool) {
        if self.exhausted {
            return;
        }
        if capture_budget_cut {
            self.exhaust();
            return;
        }
        if let Some(text) = self.stdout.finish() {
            self.emit(Stream::Stdout.label(), text).await;
        }
        if !self.exhausted {
            if let Some(text) = self.stderr.finish() {
                self.emit(Stream::Stderr.label(), text).await;
            }
        }
    }

    fn exhaust(&mut self) {
        self.exhausted = true;
        self.stdout.discard();
        self.stderr.discard();
    }
}

/// Incremental UTF-8 decoder for one pipe.
///
/// Invalid byte sequences become U+FFFD; an incomplete sequence is held until the next read, and
/// a tail still incomplete at normal end-of-stream is replaced once by `finish`.
///
/// Spec: TOOL-API-04, TOOL-ACC-04, CTR-EVT-01
struct Utf8Stream {
    pending: Vec<u8>,
}

impl Utf8Stream {
    fn new() -> Self {
        Self { pending: Vec::with_capacity(4) }
    }

    fn push(&mut self, bytes: &[u8]) -> String {
        if bytes.is_empty() {
            return String::new();
        }
        self.pending.extend_from_slice(bytes);
        let mut output = String::with_capacity(self.pending.len());
        let mut consumed = 0;
        loop {
            match std::str::from_utf8(&self.pending[consumed..]) {
                Ok(text) => {
                    output.push_str(text);
                    consumed = self.pending.len();
                    break;
                }
                Err(error) => {
                    let valid_up_to = error.valid_up_to();
                    let valid_end = consumed + valid_up_to;
                    if valid_up_to > 0 {
                        output.push_str(
                            std::str::from_utf8(&self.pending[consumed..valid_end])
                                .expect("validated UTF-8 prefix"),
                        );
                    }
                    match error.error_len() {
                        Some(invalid_len) => {
                            output.push('\u{FFFD}');
                            consumed = valid_end + invalid_len;
                        }
                        None => {
                            consumed = valid_end;
                            break;
                        }
                    }
                }
            }
        }
        if consumed == self.pending.len() {
            self.pending.clear();
        } else {
            self.pending.drain(..consumed);
        }
        output
    }

    fn finish(&mut self) -> Option<String> {
        if self.pending.is_empty() {
            None
        } else {
            self.pending.clear();
            Some('\u{FFFD}'.to_string())
        }
    }

    fn discard(&mut self) {
        self.pending.clear();
    }
}

fn decode_output(collected: Vec<u8>) -> String {
    match String::from_utf8(collected) {
        Ok(text) => text,
        Err(error) => String::from_utf8_lossy(&error.into_bytes()).into_owned(),
    }
}

/// Keeps the command preview message as a UTF-8-bounded tail within the live preview budget.
fn append_preview_tail(tail: &mut String, text: &str) {
    tail.push_str(text);
    if tail.len() > TOOL_PRESENTATION_LIVE_PREVIEW_MAX_BYTES {
        let mut cut = tail.len() - TOOL_PRESENTATION_LIVE_PREVIEW_MAX_BYTES;
        while cut < tail.len() && !tail.is_char_boundary(cut) {
            cut += 1;
        }
        tail.drain(..cut);
    }
}

fn longest_backtick_run(text: &str) -> usize {
    let mut longest = 0;
    let mut run = 0;
    for character in text.chars() {
        if character == '`' {
            run += 1;
            longest = longest.max(run);
        } else {
            run = 0;
        }
    }
    longest
}

/// Wraps canonical command output in a Markdown code fence that command output cannot close.
fn fenced_markdown(output: &str) -> Option<String> {
    if output.is_empty() {
        return None;
    }
    let fence_length = longest_backtick_run(output).saturating_add(1).max(3);
    let fence = "`".repeat(fence_length);
    let mut markdown = String::with_capacity(output.len() + fence_length * 2 + 2);
    markdown.push_str(&fence);
    markdown.push('\n');
    markdown.push_str(output);
    if !output.ends_with('\n') {
        markdown.push('\n');
    }
    markdown.push_str(&fence);
    Some(markdown)
}

#[cfg(test)]
mod tests {
    use super::Utf8Stream;

    fn lossy(bytes: &[u8]) -> String {
        String::from_utf8_lossy(bytes).into_owned()
    }

    fn decode_with_splits(bytes: &[u8], splits: &[usize]) -> String {
        let mut stream = Utf8Stream::new();
        let mut output = String::new();
        let mut start = 0;
        for &split in splits {
            output.push_str(&stream.push(&bytes[start..split]));
            start = split;
        }
        output.push_str(&stream.push(&bytes[start..]));
        if let Some(tail) = stream.finish() {
            output.push_str(&tail);
        }
        output
    }

    #[test]
    fn decoder_matches_lossy_for_every_single_split() {
        let cases: &[&[u8]] = &[
            b"",
            b"plain ascii",
            "a\u{20AC}\u{1F980}z".as_bytes(),
            &[0xFF],
            &[0x80, 0x80],
            &[0xC0, 0x80],
            &[0xE2],
            &[0xE2, 0x82],
            &[0xE2, 0x28, 0xA1],
            &[0xF0, 0x9F, 0xA6, 0x80],
            &[0x41, 0xF0, 0x9F, 0xA6, 0x80, 0x42],
            &[0xE2, 0x82, 0xAC, 0xFF, 0xE2],
        ];
        for bytes in cases {
            let expected = lossy(bytes);
            for split in 0..=bytes.len() {
                assert_eq!(
                    decode_with_splits(bytes, &[split]),
                    expected,
                    "bytes {bytes:?} split at {split}"
                );
            }
        }
    }

    #[test]
    fn decoder_matches_lossy_when_fed_byte_by_byte() {
        let cases: &[&[u8]] = &[
            "a\u{20AC}\u{1F980}z".as_bytes(),
            &[0xFF, 0x41, 0xE2, 0x82, 0xAC],
            &[0xE2, 0x28, 0xA1, 0xF0, 0x9F],
        ];
        for bytes in cases {
            let splits: Vec<usize> = (1..bytes.len()).collect();
            assert_eq!(
                decode_with_splits(bytes, &splits),
                lossy(bytes),
                "bytes {bytes:?}"
            );
        }
    }

    #[test]
    fn incomplete_sequence_is_held_until_completed() {
        let mut stream = Utf8Stream::new();
        assert_eq!(stream.push(&[0xE2]), "");
        assert_eq!(stream.push(&[0x82]), "");
        assert_eq!(stream.push(&[0xAC]), "\u{20AC}");
        assert_eq!(stream.finish(), None);
    }

    #[test]
    fn incomplete_tail_is_replaced_at_eof_and_discarded_at_cutoff() {
        let mut flushed = Utf8Stream::new();
        assert_eq!(flushed.push(&[0xE2, 0x82]), "");
        assert_eq!(flushed.finish().as_deref(), Some("\u{FFFD}"));

        let mut cut = Utf8Stream::new();
        assert_eq!(cut.push(&[0xE2, 0x82]), "");
        cut.discard();
        assert_eq!(cut.finish(), None);
    }
}
