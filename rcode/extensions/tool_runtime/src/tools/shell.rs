//! Managed shell execution with bounded incremental output and cancellation.
//!
//! Spec: TOOL-API-04, TOOL-ACC-04, TOOL-EXC-03

use crate::events::{self, Identity};
use crate::policy;
use crate::shell_worker::{self, ManagedChild};
use crate::tools::{
    fenced_literal_markdown, optional_string_argument, parameter, raw_schema_from_parameters,
    string_argument,
};
use async_trait::async_trait;
use futures_util::future::{self, Either};
use futures_util::pin_mut;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    validate_tool_description, ParamType, Tool, ToolCallRequest, ToolCallResult, ToolDefinition,
    ToolPresentationHandle, ToolPresentationHints, ToolPresentationMode, ToolPreview,
    ToolPreviewKind, ToolResultDisplay, WorkspacePolicy, PRIVATE_RESULT_MAX_BYTES,
    TOOL_DESCRIPTION_ARGUMENT, TOOL_PRESENTATION_LIVE_PREVIEW_MAX_BYTES,
};
use serde_json::{Map, Value};
use std::io::ErrorKind;
use std::num::NonZeroU16;
use std::path::Path;
use std::process::ExitStatus;
use std::time::Duration;
use tokio::io::AsyncReadExt;

const SHELL_TOOL_NAME: &str = "shell";
const COMMAND_DISPLAY_ID: &str = "rcode.shell";
const COMMAND_PREVIEW_MAX_LINES: u16 = 8;
const COMMAND_ARGUMENT: &str = "command";
const CWD_ARGUMENT: &str = "cwd";

/// Internal out-of-band key carrying the request id into the streaming capture loop; inserted
/// after argument validation and never exposed to the model or hooks.
pub(crate) const CALL_ID_ARGUMENT: &str = "__rcode_call_id";

/// Executes Bash-compatible input in an isolated managed shell worker.
///
/// Spec: TOOL-API-04, TOOL-ACC-04, TOOL-EXC-03
pub(crate) struct ShellTool;

#[async_trait]
impl Tool for ShellTool {
    fn definition(&self) -> ToolDefinition {
        let parameters = vec![
            parameter(
                COMMAND_ARGUMENT,
                "Bash-compatible shell commands to execute",
                ParamType::String,
                true,
                None,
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
            name: SHELL_TOOL_NAME.to_string(),
            description: "Run Bash-compatible commands in a managed shell; operations may require approval".to_string(),
            raw_json_schema: Some(raw_schema_from_parameters(&parameters)),
            parameters,
        }
    }

    fn requires_description(&self) -> bool {
        true
    }

    fn presentation(&self, _call: &ToolCallRequest) -> ToolPresentationHints {
        ToolPresentationHints {
            mode: ToolPresentationMode::Stream,
            title: None,
            target: None,
            summary: None,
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
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        fenced_literal_markdown(&result.output).map(|markdown| ToolResultDisplay {
            markdown,
            max_lines: NonZeroU16::new(8),
            header_suffix: None,
            failure_reason: None,
        })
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

impl ShellTool {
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
        let command = string_argument(&arguments, COMMAND_ARGUMENT)?;
        let description =
            validate_tool_description(arguments.get(TOOL_DESCRIPTION_ARGUMENT), true)?
                .expect("required shell description validated");
        let requested_cwd = optional_string_argument(&arguments, CWD_ARGUMENT)?;
        let boundaries = policy::resolve_boundaries(workspace_policy).await?;

        let working_directory = match requested_cwd {
            Some(path) => {
                let target = policy::resolve_target(&boundaries, Path::new(path));
                let canonical = tokio::fs::canonicalize(&target)
                    .await
                    .map_err(|error| {
                        policy::io_error("resolve shell working directory", &target, error)
                    })?;
                policy::ensure_within(&boundaries, &canonical, "execute shell")?;
                let metadata = tokio::fs::metadata(&canonical).await.map_err(|error| {
                    policy::io_error("inspect shell working directory", &canonical, error)
                })?;
                if !metadata.is_dir() {
                    return Err(policy::tool_error(format!(
                        "shell working directory '{}' is not a directory",
                        canonical.display()
                    )));
                }
                canonical
            }
            None => boundaries.workspace_root.clone(),
        };

        // Chunk publication requires the executor's inherited identity; direct calls may omit it.
        let identity = Identity::from_scope(scope).ok();
        let execution = async {
            let mut child = shell_worker::spawn(
                scope,
                workspace_policy,
                call_id.as_deref().unwrap_or(""),
                command,
                &working_directory,
                description,
            )
            .await?;
            let captured = capture_output(
                &mut child,
                workspace_policy.max_output_bytes,
                scope,
                identity.as_ref(),
                call_id.as_deref(),
                presentation.as_ref(),
            )
            .await;
            if let Some(denial) = child.denial() {
                return Err(policy::tool_error(denial));
            }
            let (text, status) = captured
                .map_err(|error| policy::tool_error(format!("capture shell output: {error}")))?;
            if status.success() {
                Ok(text)
            } else {
                Err(policy::tool_error(format!("{status}\n{text}")))
            }
        };

        let timeout_ms = workspace_policy.default_timeout_ms;
        let timed = tokio::time::timeout(Duration::from_millis(timeout_ms), execution);
        pin_mut!(timed);
        let cancelled = scope.cancellation().cancelled();
        pin_mut!(cancelled);
        match future::select(cancelled, timed).await {
            Either::Left(_) => Err(CoreError::Cancelled),
            Either::Right((Ok(result), _)) => result,
            Either::Right((Err(_), _)) => Err(CoreError::Timeout {
                operation: "shell".to_string(),
                timeout_ms,
            }),
        }
    }
}

async fn capture_output<'a>(
    child: &mut ManagedChild,
    cap: usize,
    scope: &'a Scope,
    identity: Option<&'a Identity>,
    call_id: Option<&'a str>,
    presentation: Option<&'a ToolPresentationHandle>,
) -> std::io::Result<(String, ExitStatus)> {
    let mut stdout = child.stdout.take().ok_or_else(|| {
        std::io::Error::new(ErrorKind::Other, "shell stdout pipe is unavailable")
    })?;
    let mut stderr = child.stderr.take().ok_or_else(|| {
        std::io::Error::new(ErrorKind::Other, "shell stderr pipe is unavailable")
    })?;

    // Private result capture retains the full visible text before the output budget cut loses
    // bytes; otherwise capture keeps the historical budget plus one truncation-detection byte.
    let private_capture = crate::private_capture::enabled();
    let retain_limit = if private_capture {
        PRIVATE_RESULT_MAX_BYTES.max(cap.saturating_add(1))
    } else {
        cap.saturating_add(1)
    };
    let visible_limit = cap.saturating_add(1);
    let mut captured = CaptureBuffer::new(
        retain_limit,
        visible_limit,
        cap.saturating_add(1),
    );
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

    let mut status = None;
    let mut drain_deadline = tokio::time::Instant::now();
    loop {
        let capped = captured.collected.len() >= cap.saturating_add(1);
        if status.is_some()
            && ((!stdout_open && !stderr_open) || (!private_capture && capped))
        {
            break;
        }
        tokio::select! {
            result = child.wait(), if status.is_none() => {
                status = Some(result?);
                // The worker supervisor has already terminated its process tree. A process
                // outside that tree may still hold a pipe, so post-exit draining is bounded.
                if child.denial().is_some() {
                    let text = if private_capture {
                        let bounded = captured.collected.len().min(cap.saturating_add(1));
                        decode_output(captured.collected[..bounded].to_vec())
                    } else {
                        decode_output(captured.collected)
                    };
                    return Ok((text, status.expect("status recorded")));
                }
                drain_deadline = tokio::time::Instant::now() + Duration::from_millis(250);
            }
            read = stdout.read(&mut stdout_buffer), if stdout_open => {
                stdout_open = absorb(
                    read, &stdout_buffer, &mut captured, &mut emitter, Stream::Stdout,
                ).await?;
            }
            read = stderr.read(&mut stderr_buffer), if stderr_open => {
                stderr_open = absorb(
                    read, &stderr_buffer, &mut captured, &mut emitter, Stream::Stderr,
                ).await?;
            }
            _ = tokio::time::sleep_until(drain_deadline), if status.is_some() => break,
        }
    }

    let drained = !stdout_open && !stderr_open;
    if let Some(emitter) = emitter.as_mut() {
        emitter
            .finish(
                stdout_open
                    || stderr_open
                    || captured.collected.len() >= cap.saturating_add(1),
            )
            .await;
    }

    let status = status.expect("worker wait completed");
    if !private_capture {
        return Ok((decode_output(captured.collected), status));
    }

    if !status.success() {
        let bounded = captured.collected.len().min(cap.saturating_add(1));
        return Ok((
            decode_output(captured.collected[..bounded].to_vec()),
            status,
        ));
    }
    let raw_over_budget = captured.collected.len() > cap;
    let bounded = raw_over_budget.then(|| {
        decode_output(captured.collected[..cap.saturating_add(1)].to_vec())
    });
    let complete = !captured.overflowed && drained;
    let full = decode_output(captured.collected);
    let over_budget = full.len() > cap;
    let text = if over_budget {
        let returned = match bounded {
            Some(text) => text,
            None => full.clone(),
        };
        crate::private_capture::stage_shell(full, complete);
        returned
    } else {
        full
    };
    Ok((text, status))
}

/// Bounded byte accumulator for one shell call's merged stdout/stderr stream.
///
/// Spec: TOOL-API-04, TOOL-ACC-04, PROTO-API-16
struct CaptureBuffer {
    collected: Vec<u8>,
    retain_limit: usize,
    visible_limit: usize,
    overflowed: bool,
}

impl CaptureBuffer {
    fn new(retain_limit: usize, visible_limit: usize, initial_capacity: usize) -> Self {
        Self {
            collected: Vec::with_capacity(initial_capacity),
            retain_limit,
            visible_limit,
            overflowed: false,
        }
    }

    /// Retains bytes within the capture limit, marks any lost bytes, and feeds only the visible
    /// prefix to the chunk emitter. Later bytes are drained without being stored.
    async fn push<'a>(
        &mut self,
        bytes: &[u8],
        emitter: &mut Option<ChunkEmitter<'a>>,
        stream: Stream,
    ) {
        let room = self.retain_limit.saturating_sub(self.collected.len());
        let taken = bytes.len().min(room);
        if taken < bytes.len() {
            self.overflowed = true;
        }
        let visible_before = self.collected.len().min(self.visible_limit);
        self.collected.extend_from_slice(&bytes[..taken]);
        let visible_after = self.collected.len().min(self.visible_limit);
        if visible_after > visible_before {
            if let Some(emitter) = emitter.as_mut() {
                emitter
                    .push(stream, &self.collected[visible_before..visible_after])
                    .await;
            }
        }
    }
}

/// Appends up to the capture limit while still draining the pipe, feeding newly captured bytes
/// to the chunk emitter; returns whether the stream is still open.
async fn absorb<'a>(
    read: std::io::Result<usize>,
    buffer: &[u8],
    captured: &mut CaptureBuffer,
    emitter: &mut Option<ChunkEmitter<'a>>,
    stream: Stream,
) -> std::io::Result<bool> {
    let read = read?;
    if read == 0 {
        return Ok(false);
    }
    captured.push(&buffer[..read], emitter, stream).await;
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
                title: String::new(),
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

    #[tokio::test]
    async fn capture_buffer_bounds_retention_and_marks_overflow() {
        use super::{CaptureBuffer, Stream};
        let mut buffer = CaptureBuffer::new(4, 2, 2);
        let mut emitter = None;
        buffer.push(b"abc", &mut emitter, Stream::Stdout).await;
        assert_eq!(buffer.collected, b"abc");
        assert!(!buffer.overflowed);
        buffer.push(b"def", &mut emitter, Stream::Stdout).await;
        assert_eq!(buffer.collected, b"abcd");
        assert!(buffer.overflowed);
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
