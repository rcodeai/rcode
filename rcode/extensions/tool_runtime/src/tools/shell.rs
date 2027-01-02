//! Managed shell execution with bounded incremental output and cancellation.
//!
//! Spec: TOOL-API-04, TOOL-ACC-04, TOOL-EXC-03

use crate::events::{self, Identity};
use crate::policy;
use crate::shell_worker::{self, ManagedChild, SHELL_TYPE};
use crate::tools::{
    optional_string_argument, parameter, raw_schema_from_parameters, string_argument,
};
use async_trait::async_trait;
use futures_util::future::{self, Either};
use futures_util::pin_mut;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    validate_tool_description, ApprovalWaitTracker, ParamType, Tool, ToolCallRequest,
    ToolCallResult, ToolDefinition, ToolPresentationHandle, ToolPresentationHints,
    ToolPresentationMode, ToolPreview, ToolPreviewKind, ToolResultDisplay, ToolResultSegment,
    WorkspacePolicy, PRIVATE_RESULT_MAX_BYTES, TOOL_DESCRIPTION_ARGUMENT,
    TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS, TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES,
    TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS,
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
const ENV_ARGUMENT: &str = "env";
const SHELL_TYPE_EXTRA_KEY: &str = "shell_type";
const COMMAND_SEGMENT_MAX_LINES: u16 = 4;
const OUTPUT_SEGMENT_MAX_LINES: u16 = 8;
const EXTRA_OMISSION_MARKER: &str = "[truncated]";
const SEGMENT_OMISSION_MARKER: &str = "[truncated]";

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
            parameter(
                ENV_ARGUMENT,
                "Environment variables exported only for this shell invocation",
                ParamType::Object,
                false,
                None,
            ),
        ];
        let mut raw_json_schema = raw_schema_from_parameters(&parameters);
        raw_json_schema["properties"][ENV_ARGUMENT]["additionalProperties"] =
            serde_json::json!({ "type": "string" });
        ToolDefinition {
            name: SHELL_TOOL_NAME.to_string(),
            description: "Run Bash-compatible commands in a managed shell; operations may require approval".to_string(),
            raw_json_schema: Some(raw_json_schema),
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

    /// Presents the recorded execution-time command and dialect plus canonical command output
    /// as literal Markdown code segments that cannot inject or close their fences. Without valid
    /// recorded provenance, only the output segment is returned.
    ///
    /// Spec: TOOL-API-03, TOOL-API-04, PROTO-API-13
    fn render_result(
        &self,
        _call: &ToolCallRequest,
        result: &ToolCallResult,
        extra: Option<&Map<String, Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        let output = bounded_fenced_segment(
            "",
            &result.output,
            NonZeroU16::new(OUTPUT_SEGMENT_MAX_LINES),
        );
        let segments = shell_provenance(extra)
            .map(|(command, shell_type)| {
                vec![
                    bounded_fenced_segment(
                        shell_language_tag(shell_type),
                        command,
                        NonZeroU16::new(COMMAND_SEGMENT_MAX_LINES),
                    ),
                    output.clone(),
                ]
            })
            .unwrap_or_else(|| vec![output]);
        Some(ToolResultDisplay {
            segments,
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
        let env = shell_env_arguments(&arguments)?;
        let description =
            validate_tool_description(arguments.get(TOOL_DESCRIPTION_ARGUMENT), true)?
                .expect("required shell description validated");
        let requested_cwd = optional_string_argument(&arguments, CWD_ARGUMENT)?;
        let boundaries = policy::resolve_boundaries(workspace_policy).await?;

        let working_directory = match requested_cwd {
            Some(path) => {
                let target = policy::resolve_target(&boundaries, Path::new(path))?;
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
                env,
            )
            .await?;
            child
                .wait_for_handoff()
                .await
                .map_err(|error| policy::tool_error(format!("shell command handoff: {error}")))?;
            if let Some(presentation) = presentation.as_ref() {
                let _ = presentation.submit_extra(shell_display_extra(command));
            }
            let captured = capture_output(
                &mut child,
                workspace_policy.max_output_chars,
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
        let budget = Duration::from_millis(timeout_ms);
        let tracker = ApprovalWaitTracker::from_scope(scope);
        let timed = crate::executor_bgtask::with_approval_paused_timeout(
            tracker.as_ref(),
            budget,
            execution,
        );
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

fn shell_env_arguments(arguments: &Map<String, Value>) -> CoreResult<Vec<(String, String)>> {
    let Some(value) = arguments.get(ENV_ARGUMENT) else {
        return Ok(Vec::new());
    };
    let object = value.as_object().ok_or_else(|| {
        policy::tool_error("parameter 'env' must be an object of string values")
    })?;
    let mut entries = Vec::with_capacity(object.len());
    for (key, value) in object {
        let text = value.as_str().ok_or_else(|| {
            policy::tool_error("parameter 'env' values must be strings")
        })?;
        if !valid_env_name(key) || text.contains('\0') {
            return Err(policy::tool_error(
                "parameter 'env' requires valid shell identifier keys and values without NUL",
            ));
        }
        entries.push((key.clone(), text.to_owned()));
    }
    Ok(entries)
}

fn valid_env_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    match bytes.next() {
        Some(b'A'..=b'Z') | Some(b'a'..=b'z') | Some(b'_') => {}
        _ => return false,
    }
    bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

/// Builds the semantic display-only provenance object, truncating only the stored command on a
/// character boundary (including its explicit marker and JSON escaping overhead) to fit the
/// provider-extra compact JSON byte budget.
fn shell_display_extra(command: &str) -> Map<String, Value> {
    let mut extra = Map::with_capacity(2);
    extra.insert(
        SHELL_TYPE_EXTRA_KEY.to_string(),
        Value::String(SHELL_TYPE.to_string()),
    );
    extra.insert(COMMAND_ARGUMENT.to_string(), Value::String(command.to_owned()));
    if extra_fits(&extra) {
        return extra;
    }
    let mut boundaries: Vec<usize> = command.char_indices().map(|(index, _)| index).collect();
    boundaries.push(command.len());
    let mut low = 0;
    let mut high = boundaries.len() - 1;
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        extra.insert(
            COMMAND_ARGUMENT.to_string(),
            Value::String(format!(
                "{}{EXTRA_OMISSION_MARKER}",
                &command[..boundaries[mid]]
            )),
        );
        if extra_fits(&extra) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    extra.insert(
        COMMAND_ARGUMENT.to_string(),
        Value::String(format!(
            "{}{EXTRA_OMISSION_MARKER}",
            &command[..boundaries[low]]
        )),
    );
    extra
}

fn extra_fits(extra: &Map<String, Value>) -> bool {
    serde_json::to_vec(extra)
        .map(|bytes| bytes.len() <= TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES)
        .unwrap_or(false)
}

fn shell_provenance(extra: Option<&Map<String, Value>>) -> Option<(&str, &str)> {
    let extra = extra?;
    let command = extra.get(COMMAND_ARGUMENT)?.as_str()?;
    let shell_type = extra.get(SHELL_TYPE_EXTRA_KEY)?.as_str()?;
    let fence_safe = !shell_type.is_empty()
        && !shell_type
            .chars()
            .any(|character| character.is_whitespace() || character.is_control() || character == '`');
    fence_safe.then_some((command, shell_type))
}

/// Maps a shell dialect to the fence language tag of the grammar selected by approval shell
/// highlighting (which recognizes shell aliases case-insensitively and falls back to Bash).
fn shell_language_tag(shell_type: &str) -> &'static str {
    let dialect = shell_type.trim().to_ascii_lowercase();
    match dialect.as_str() {
        "sh" | "bash" | "shell" | "shellscript" => "bash",
        "zsh" => "zsh",
        "fish" => "fish",
        "bat" | "batch" | "cmd" | "dosbatch" => "bat",
        "powershell" | "pwsh" | "ps1" => "powershell",
        _ => "bash",
    }
}

/// Builds a literal fence segment bounded to `TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS`
/// Unicode scalars on the complete segment. Clipping is chosen by binary search over character
/// boundaries with the fence re-measured on each retained prefix (non-decreasing cost), so even
/// an oversized backtick run cannot produce an unclosed fence or an over-cap segment.
fn bounded_fenced_segment(
    language: &str,
    text: &str,
    max_lines: Option<NonZeroU16>,
) -> ToolResultSegment {
    let full_fence = "`".repeat(longest_backtick_run(text).saturating_add(1).max(3));
    let mut full = String::new();
    full.push_str(&full_fence);
    full.push_str(language);
    full.push('\n');
    full.push_str(text);
    if !text.ends_with('\n') {
        full.push('\n');
    }
    full.push_str(&full_fence);
    if full.chars().count() <= TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS {
        return ToolResultSegment {
            text: full,
            format: rcode_protocol::TextFormat::Markdown,
            max_lines,
        };
    }

    let mut offsets: Vec<usize> = text.char_indices().map(|(index, _)| index).collect();
    offsets.push(text.len());
    let assemble = |count: usize| -> String {
        let body = &text[..offsets[count]];
        let fence = "`".repeat(longest_backtick_run(body).saturating_add(1).max(3));
        format!("{fence}{language}\n{body}\n{SEGMENT_OMISSION_MARKER}\n{fence}")
    };
    let fits = |count: usize| -> bool {
        assemble(count).chars().count() <= TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS
    };
    debug_assert!(fits(0));
    let mut low = 0;
    let mut high = offsets.len() - 1;
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if fits(mid) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    ToolResultSegment {
        text: assemble(low),
        format: rcode_protocol::TextFormat::Markdown,
        max_lines,
    }
}

fn longest_backtick_run(text: &str) -> usize {
    let mut longest = 0;
    let mut run = 0;
    for byte in text.bytes() {
        if byte == b'`' {
            run += 1;
            longest = longest.max(run);
        } else {
            run = 0;
        }
    }
    longest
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

    // Private result storage remains byte bounded; visible output is bounded in scalars.
    let private_capture = crate::private_capture::enabled();
    let visible_limit = cap.saturating_add(1);
    let retain_limit = if private_capture { PRIVATE_RESULT_MAX_BYTES } else { 0 };
    let mut captured = CaptureBuffer::new(retain_limit, visible_limit);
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
        let capped = captured.chars >= visible_limit;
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
                    let text = crate::char_prefix(&captured.collected, visible_limit).to_owned();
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
        emitter.finish(!drained || captured.chars >= visible_limit).await;
    }

    let status = status.expect("worker wait completed");
    if private_capture && status.success() && captured.chars > cap {
        let returned = crate::char_prefix(&captured.collected, visible_limit).to_owned();
        let complete = !captured.overflowed && drained;
        crate::private_capture::stage_shell(captured.collected, complete);
        return Ok((returned, status));
    }
    let text = crate::char_prefix(&captured.collected, visible_limit).to_owned();
    Ok((text, status))
}
 
/// Bounded decoded accumulator for one shell call's merged stdout/stderr stream.
///
/// Spec: TOOL-API-04, TOOL-ACC-04, PROTO-API-16
struct CaptureBuffer {
    collected: String,
    retain_limit: usize,
    visible_limit: usize,
    chars: usize,
    overflowed: bool,
    stdout: Utf8Stream,
    stderr: Utf8Stream,
}

impl CaptureBuffer {
    fn new(retain_limit: usize, visible_limit: usize) -> Self {
        Self {
            collected: String::new(),
            retain_limit,
            visible_limit,
            chars: 0,
            overflowed: false,
            stdout: Utf8Stream::new(),
            stderr: Utf8Stream::new(),
        }
    }

    async fn push<'a>(
        &mut self,
        bytes: &[u8],
        emitter: &mut Option<ChunkEmitter<'a>>,
        stream: Stream,
    ) {
        let text = match stream {
            Stream::Stdout => self.stdout.push(bytes),
            Stream::Stderr => self.stderr.push(bytes),
        };
        self.push_text(&text, emitter, stream).await;
    }

    async fn push_text<'a>(&mut self, text: &str, emitter: &mut Option<ChunkEmitter<'a>>, stream: Stream) {
        if let Some(emitter) = emitter.as_mut() {
            emitter.emit(stream.label(), text).await;
        }
        // Once a scalar is omitted, retain no later text: private capture must be a prefix.
        if self.overflowed {
            return;
        }
        let visible = crate::char_prefix(text, self.visible_limit.saturating_sub(self.chars));
        let mut end = visible.len();
        let room = self.retain_limit.saturating_sub(self.collected.len());
        if room > end {
            end = room.min(text.len());
            while !text.is_char_boundary(end) {
                end -= 1;
            }
        }
        self.chars = self.chars.saturating_add(text[..end].chars().count());
        self.collected.push_str(&text[..end]);
        self.overflowed |= end < text.len();
    }

    async fn finish_stream<'a>(&mut self, emitter: &mut Option<ChunkEmitter<'a>>, stream: Stream) {
        let tail = match stream {
            Stream::Stdout => self.stdout.finish(),
            Stream::Stderr => self.stderr.finish(),
        };
        if let Some(text) = tail {
            self.push_text(&text, emitter, stream).await;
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
        captured.finish_stream(emitter, stream).await;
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

/// Publishes decoded captured reads while enforcing the call-wide scalar chunk budget.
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
    preview_chars: usize,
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
            preview_chars: 0,
        }
    }



    async fn emit(&mut self, stream: &'static str, text: &str) {
        if self.exhausted || text.is_empty() {
            return;
        }
        let remaining = self.budget.saturating_sub(self.emitted);
        let chunk = crate::char_prefix(text, remaining);
        let truncated = chunk.len() < text.len();
        self.emitted = self.emitted.saturating_add(chunk.chars().count());
        if chunk.is_empty() {
            self.exhaust();
            return;
        }
        if let Some(presentation) = self.presentation {
            append_preview_tail(&mut self.preview_message, &mut self.preview_chars, chunk);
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
                chunk.to_owned(),
                self.presentation,
            )
            .await;
        }
        if truncated || self.emitted >= self.budget {
            self.exhaust();
        }
    }

    async fn finish(&mut self, capture_budget_cut: bool) {
        if capture_budget_cut {
            self.exhaust();
        }
    }

    fn exhaust(&mut self) {
        self.exhausted = true;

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

    #[cfg(test)]
    fn discard(&mut self) {
        self.pending.clear();
    }
}



/// Keeps the command preview message as a scalar-bounded tail.
fn append_preview_tail(tail: &mut String, count: &mut usize, text: &str) {
    tail.push_str(text);
    *count = count.saturating_add(text.chars().count());
    let excess = count.saturating_sub(TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS);
    if excess > 0 {
        let cut = crate::char_prefix(tail, excess).len();
        tail.drain(..cut);
        *count -= excess;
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
        let mut buffer = CaptureBuffer::new(4, 2);
        let mut emitter = None;
        buffer.push(b"abc", &mut emitter, Stream::Stdout).await;
        assert_eq!(buffer.collected, "abc");
        assert!(!buffer.overflowed);
        buffer.push(b"def", &mut emitter, Stream::Stdout).await;
        assert_eq!(buffer.collected, "abcd");
        assert!(buffer.overflowed);
    }

    #[tokio::test]
    async fn private_capture_stays_a_prefix_after_multibyte_overflow() {
        use super::{CaptureBuffer, Stream};
        let mut buffer = CaptureBuffer::new(4, 1);
        let mut emitter = None;
        buffer.push(b"ab", &mut emitter, Stream::Stdout).await;
        buffer.push("🦀".as_bytes(), &mut emitter, Stream::Stdout).await;
        buffer.push(b"cd", &mut emitter, Stream::Stderr).await;
        assert_eq!(buffer.collected, "ab");
        assert!(buffer.overflowed);
    }

    #[tokio::test]
    async fn capture_counts_scalars_and_decodes_streams_independently() {
        use super::{CaptureBuffer, Stream};
        let mut buffer = CaptureBuffer::new(0, 4);
        let mut emitter = None;
        buffer.push(&[0xe2, 0x82], &mut emitter, Stream::Stdout).await;
        buffer.push("🦀".as_bytes(), &mut emitter, Stream::Stderr).await;
        buffer.push(&[0xac, 0xff], &mut emitter, Stream::Stdout).await;
        buffer.push("界x".as_bytes(), &mut emitter, Stream::Stderr).await;
        assert_eq!(buffer.collected, "🦀€�界");
        assert_eq!(buffer.chars, 4);
        assert!(buffer.overflowed);
    }

    #[tokio::test]
    async fn capture_flushes_incomplete_utf8_at_stream_end() {
        use super::{CaptureBuffer, Stream};
        let mut buffer = CaptureBuffer::new(0, 3);
        let mut emitter = None;
        buffer.push(&[0xf0, 0x9f], &mut emitter, Stream::Stdout).await;
        buffer.finish_stream(&mut emitter, Stream::Stdout).await;
        buffer.push("é🦀z".as_bytes(), &mut emitter, Stream::Stderr).await;
        assert_eq!(buffer.collected, "�é🦀");
        assert!(buffer.overflowed);
    }

    #[test]
    fn preview_tail_counts_unicode_scalars() {
        use super::{append_preview_tail, TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS};
        let mut tail = String::new();
        let mut count = 0;
        append_preview_tail(&mut tail, &mut count, &"é".repeat(TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS));
        append_preview_tail(&mut tail, &mut count, "🦀");
        assert_eq!(count, TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS);
        assert_eq!(tail.chars().count(), count);
        assert!(tail.ends_with('🦀'));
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

    mod display {
        use crate::tools::ShellTool;
        use rcode_protocol::{
            Tool, ToolCallRequest, ToolCallResult, TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES,
            TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS,
        };
        use serde_json::{json, Map, Value};
        use std::num::NonZeroU16;

        fn call() -> ToolCallRequest {
            ToolCallRequest {
                id: "shell-1".to_string(),
                name: "shell".to_string(),
                arguments: json!({"command": "from-call", "description": "test"})
                    .as_object()
                    .expect("arguments object")
                    .clone(),
            }
        }

        fn result(output: &str) -> ToolCallResult {
            ToolCallResult {
                call_id: "shell-1".to_string(),
                name: "shell".to_string(),
                output: output.to_string(),
                is_error: false,
                truncated: false,
                images: Vec::new(),
            }
        }

        fn extra(command: &str, shell_type: &str) -> Map<String, Value> {
            json!({"command": command, "shell_type": shell_type})
                .as_object()
                .expect("object")
                .clone()
        }

        fn longest_run(text: &str) -> usize {
            text.split(|c| c != '`').map(str::len).max().unwrap_or(0)
        }

        fn assert_valid_bounded_fence(markdown: &str, tag: &str, hint: NonZeroU16, max_lines: u16) {
            assert!(markdown.chars().count() <= TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS);
            assert_eq!(hint, NonZeroU16::new(max_lines).unwrap());
            let first = markdown.lines().next().expect("opening fence");
            let fence_len = first.bytes().take_while(|b| *b == b'`').count();
            assert!(fence_len >= 3, "{first:?}");
            assert_eq!(&first[fence_len..], tag, "fence info tag");
            let last = markdown.lines().last().expect("closing fence");
            assert_eq!(last, "`".repeat(fence_len), "closing fence must be intact");
            let body_start = first.len() + 1;
            let body_end = markdown.len() - last.len() - 1;
            assert!(body_end >= body_start);
            let body = &markdown[body_start..body_end];
            assert!(longest_run(body) < fence_len, "fence must exceed body backtick runs");
        }

        #[test]
        fn shell_segments_carry_recorded_command_and_bare_output() {
            let tool = ShellTool;
            let display = tool
                .render_result(
                    &call(),
                    &result("before\n```\nafter"),
                    Some(&extra("printf 'before\\n```\\nafter'", "bash")),
                    true,
                )
                .expect("display");
            assert!(display.header_suffix.is_none() && display.failure_reason.is_none());
            assert_eq!(display.segments.len(), 2);
            let command_md = &display.segments[0].text;
            assert!(command_md.starts_with("````bash\n"), "{command_md}");
            assert!(command_md.contains("printf 'before\\n```\\nafter'"));
            assert_eq!(display.segments[0].max_lines, NonZeroU16::new(4));
            assert!(command_md.chars().count() <= TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS);
            let output_md = &display.segments[1].text;
            assert!(output_md.starts_with("````\n"), "{output_md}");
            assert!(output_md.contains("before\n```\nafter"));
            assert_eq!(display.segments[1].max_lines, NonZeroU16::new(8));
        }

        #[test]
        fn shell_segments_dialect_tags_and_fallback() {
            let tool = ShellTool;
            for (dialect, tag) in [("BASH", "bash"), ("zsh", "zsh"), ("ksh", "bash")] {
                let display = tool
                    .render_result(&call(), &result("ok"), Some(&extra("echo ok", dialect)), false)
                    .expect("display");
                assert_eq!(display.segments.len(), 2);
                assert!(display.segments[0].text.lines().next().unwrap().ends_with(tag));
            }
            let invalid = [
                None,
                Some(json!({}).as_object().unwrap().clone()),
                Some(json!({"command": "echo secret", "shell_type": ""}).as_object().unwrap().clone()),
                Some(json!({"command": "echo secret", "shell_type": "bash x"}).as_object().unwrap().clone()),
                Some(json!({"command": "echo secret", "shell_type": "ba`ck"}).as_object().unwrap().clone()),
                Some(json!({"command": 7, "shell_type": "bash"}).as_object().unwrap().clone()),
            ];
            for item in &invalid {
                let display = tool
                    .render_result(&call(), &result("plain"), item.as_ref(), false)
                    .expect("fallback display");
                assert_eq!(display.segments.len(), 1);
                let md = &display.segments[0].text;
                assert!(md.starts_with("```\n") && md.ends_with("\n```"), "{md}");
                assert!(md.contains("plain") && !md.contains("echo secret"));
                assert_eq!(display.segments[0].max_lines, NonZeroU16::new(8));
            }
        }

        #[test]
        fn shell_segments_stay_bounded_and_valid_with_huge_backticks() {
            let tool = ShellTool;
            for command in [
                format!("echo {} done", "`".repeat(90_000)),
                "`".repeat(70_000),
                "é`".repeat(40_000),
            ] {
                let display = tool
                    .render_result(&call(), &result(&"`".repeat(80_000)), Some(&extra(&command, "bash")), false)
                    .expect("display");
                assert_eq!(display.segments.len(), 2);
                assert_valid_bounded_fence(&display.segments[0].text, "bash", NonZeroU16::new(4).unwrap(), 4);
                assert_valid_bounded_fence(&display.segments[1].text, "", NonZeroU16::new(8).unwrap(), 8);
                assert!(display.segments[0].text.contains("[truncated]"));
            }
        }

        #[test]
        fn shell_extra_budget_accounts_for_json_escaping_and_env_is_absent() {
            use super::super::shell_display_extra;
            let short = shell_display_extra("printf hi");
            assert_eq!(short.len(), 2);
            assert_eq!(short.get("command").and_then(Value::as_str), Some("printf hi"));
            assert_eq!(short.get("shell_type").and_then(Value::as_str), Some("bash"));

            let command = "🦀\"\\\n\u{0001}`".repeat(90_000);
            let extra = shell_display_extra(&command);
            let compact = serde_json::to_vec(&extra).expect("compact json");
            assert!(compact.len() <= TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES);
            let stored = extra.get("command").and_then(Value::as_str).expect("command");
            assert!(stored.ends_with("[truncated]"));
            assert!(command.starts_with(stored.trim_end_matches("[truncated]")));
            assert!(!extra.contains_key("env"));

            let display = ShellTool
                .render_result(&call(), &result("ok"), Some(&extra), false)
                .expect("display");
            assert_eq!(display.segments.len(), 2);
            assert!(display.segments[0].text.chars().count() <= TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS);
        }

        #[test]
        fn shell_env_validation_rejects_atomically() {
            use super::super::shell_env_arguments;
            let mut big = Map::new();
            for index in 0..128 {
                big.insert(format!("VAR_{index}"), Value::String(format!("v{index}")));
            }
            assert_eq!(shell_env_arguments(&json!({"env": big}).as_object().unwrap().to_owned()).unwrap().len(), 128);
            assert!(shell_env_arguments(&Map::new()).unwrap().is_empty());
            for invalid in [
                json!({"env": {"OK_KEY": "yes", "1BAD": "no"}}),
                json!({"env": {"BAD-KEY": "no"}}),
                json!({"env": {"": "no"}}),
                json!({"env": {"BAD\0KEY": "no"}}),
                json!({"env": {"OK_KEY": "has\0nul"}}),
                json!({"env": {"OK_KEY": 42}}),
                json!({"env": "not-an-object"}),
            ] {
                assert!(shell_env_arguments(invalid.as_object().unwrap()).is_err(), "{invalid}");
            }
        }
    }
}
