//! `read_file` and `write_file` with canonical target containment and same-directory atomic
//! replace writes.
//!
//! Spec: TOOL-API-04, TOOL-ACC-03

use crate::policy;
use crate::tools::{additions_only_diff_markdown, bool_argument, parameter, string_argument};
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    ParamType, Tool, ToolCallRequest, ToolCallResult, ToolDefinition, ToolPresentationHandle,
    ToolResultDisplay, WorkspacePolicy,
};
use serde_json::{Map, Value};
use std::io::ErrorKind;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PATH_ARGUMENT: &str = "path";
const CONTENT_ARGUMENT: &str = "content";
const CREATE_PARENTS_ARGUMENT: &str = "create_parents";
const READ_FILE_DISPLAY_ID: &str = "rcode.read_file";
const WRITE_FILE_DISPLAY_ID: &str = "rcode.write_file";
const READ_FILE_LEN_EXTRA: &str = "file_len";
const REQUESTED_ADDITIONS_LABEL: &str = "Requested additions";

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Reads a UTF-8 text file contained by the effective workspace root.
///
/// Spec: TOOL-API-04, TOOL-ACC-03
pub(crate) struct ReadFileTool;

#[async_trait]
impl Tool for ReadFileTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "read_file".to_string(),
            description: "Read a UTF-8 text file inside the workspace".to_string(),
            parameters: vec![parameter(
                PATH_ARGUMENT,
                "Path relative to the workspace root, or an absolute path inside it",
                ParamType::String,
                true,
                None,
            )],
            raw_json_schema: None,
        }
    }

    fn display_id(&self) -> Option<&str> {
        Some(READ_FILE_DISPLAY_ID)
    }

    /// Supplies only a file information header suffix; the read body itself is never framed.
    ///
    /// Spec: TOOL-API-04, PROTO-API-13
    fn render_result(
        &self,
        _call: &ToolCallRequest,
        result: &ToolCallResult,
        extra: Option<&Map<String, Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        if result.is_error {
            return None;
        }
        let suffix = read_file_header_suffix(result, extra);
        Some(ToolResultDisplay {
            markdown: String::new(),
            max_lines: None,
            header_suffix: Some(suffix),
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

impl ReadFileTool {
    async fn execute_with_presentation(
        &self,
        _scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: Option<ToolPresentationHandle>,
    ) -> CoreResult<String> {
        let path = string_argument(&arguments, PATH_ARGUMENT)?;
        let boundaries = policy::resolve_boundaries(workspace_policy).await?;
        let target = policy::resolve_target(&boundaries, Path::new(path));

        let canonical = tokio::fs::canonicalize(&target)
            .await
            .map_err(|error| policy::io_error("read file", &target, error))?;
        policy::ensure_within(&boundaries, &canonical, "read file")?;

        let file = tokio::fs::File::open(&canonical)
            .await
            .map_err(|error| policy::io_error("read file", &canonical, error))?;
        let cap = workspace_policy.max_output_bytes;
        let read_limit = cap.saturating_add(4);
        let observed_len = file.metadata().await.ok().map(|metadata| metadata.len());
        let capacity = observed_len
            .map(|len| {
                usize::try_from(len)
                    .unwrap_or(usize::MAX)
                    .min(read_limit)
            })
            .unwrap_or(0);
        let mut bytes = Vec::with_capacity(capacity);
        let mut limited = file.take(u64::try_from(read_limit).unwrap_or(u64::MAX));
        limited
            .read_to_end(&mut bytes)
            .await
            .map_err(|error| policy::io_error("read file", &canonical, error))?;

        let output = decode_text(bytes, cap)?;
        if let (Some(len), Some(presentation)) = (observed_len, presentation) {
            let mut extra = Map::new();
            extra.insert(READ_FILE_LEN_EXTRA.to_string(), Value::from(len));
            // Display metadata is best-effort and never changes a successful read.
            let _ = presentation.submit_extra(extra);
        }
        Ok(output)
    }
}

fn read_file_header_suffix(
    result: &ToolCallResult,
    extra: Option<&Map<String, Value>>,
) -> String {
    let lines = result.output.lines().count();
    let line_label = if lines == 1 {
        "1 line".to_string()
    } else {
        format!("{lines} lines")
    };
    let observed_len = extra
        .and_then(|extra| extra.get(READ_FILE_LEN_EXTRA))
        .and_then(Value::as_u64);
    let returned_len = u64::try_from(result.output.len()).unwrap_or(u64::MAX);
    let mut suffix = if result.truncated {
        format!("{line_label} shown (partial)")
    } else {
        line_label
    };
    if let Some(len) = observed_len {
        if result.truncated {
            suffix.push_str(&format!(", {len} B file"));
        } else if len == returned_len {
            suffix.push_str(&format!(", {len} B"));
        }
        // A non-truncated output whose byte length differs from the observed file length cannot
        // be proven whole-file content (for example after a hook rewrite); omit the byte total.
    }
    suffix
}

/// Writes a UTF-8 text file atomically inside the effective workspace root.
///
/// Spec: TOOL-API-04, TOOL-ACC-03
pub(crate) struct WriteFileTool;

#[async_trait]
impl Tool for WriteFileTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "write_file".to_string(),
            description: "Atomically write a UTF-8 text file inside the workspace".to_string(),
            parameters: vec![
                parameter(
                    PATH_ARGUMENT,
                    "Path relative to the workspace root, or an absolute path inside it",
                    ParamType::String,
                    true,
                    None,
                ),
                parameter(
                    CONTENT_ARGUMENT,
                    "Complete UTF-8 file content",
                    ParamType::String,
                    true,
                    None,
                ),
                parameter(
                    CREATE_PARENTS_ARGUMENT,
                    "Create missing parent directories inside the workspace",
                    ParamType::Boolean,
                    false,
                    Some(Value::Bool(true)),
                ),
            ],
            raw_json_schema: None,
        }
    }

    fn display_id(&self) -> Option<&str> {
        Some(WRITE_FILE_DISPLAY_ID)
    }

    /// Projects the original requested content as an additions-only fenced diff on confirmed
    /// success without reading the old file. The unconditional label keeps the diff clearly the
    /// requested content even when a hook rewrites the invocation or its outcome.
    ///
    /// Spec: TOOL-API-04, PROTO-API-13
    fn render_result(
        &self,
        call: &ToolCallRequest,
        result: &ToolCallResult,
        _extra: Option<&Map<String, Value>>,
        hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        if result.is_error {
            return None;
        }
        let requested = call
            .arguments
            .get(CONTENT_ARGUMENT)
            .and_then(Value::as_str)?;
        let diff = additions_only_diff_markdown(requested)?;
        let markdown = if hook_rewritten {
            format!("{REQUESTED_ADDITIONS_LABEL}\n\n{diff}")
        } else {
            diff
        };
        Some(ToolResultDisplay {
            markdown,
            max_lines: NonZeroU16::new(8),
            header_suffix: None,
        })
    }

    async fn execute(
        &self,
        _scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        let path = string_argument(&arguments, PATH_ARGUMENT)?;
        let content = string_argument(&arguments, CONTENT_ARGUMENT)?;
        let create_parents = bool_argument(&arguments, CREATE_PARENTS_ARGUMENT)?;
        let boundaries = policy::resolve_boundaries(workspace_policy).await?;
        let target = policy::resolve_target(&boundaries, Path::new(path));

        let parent = target.parent().ok_or_else(|| {
            policy::tool_error("write_file path must include a file name")
        })?;
        if target.file_name().is_none() {
            return Err(policy::tool_error(
                "write_file path must include a file name",
            ));
        }

        // Reject a target that already resolves outside the root (including symlink targets),
        // otherwise require the nearest existing ancestor directory to be contained.
        let existing = canonicalize_existing_or_ancestor(&target).await?;
        policy::ensure_within(&boundaries, &existing, "write file")?;

        if create_parents {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|error| policy::io_error("create parent directories", parent, error))?;
        } else {
            let metadata = tokio::fs::metadata(parent)
                .await
                .map_err(|error| policy::io_error("inspect parent directory", parent, error))?;
            if !metadata.is_dir() {
                return Err(policy::tool_error(format!(
                    "write_file parent '{}' is not a directory",
                    parent.display()
                )));
            }
        }

        // Re-resolve the parent after any directory creation and verify containment again.
        let canonical_parent = tokio::fs::canonicalize(parent)
            .await
            .map_err(|error| policy::io_error("resolve write parent", parent, error))?;
        policy::ensure_within(&boundaries, &canonical_parent, "write file")?;
        if let Ok(canonical_target) = tokio::fs::canonicalize(&target).await {
            policy::ensure_within(&boundaries, &canonical_target, "write file")?;
        }

        atomic_write(&target, content.as_bytes()).await?;
        Ok(format!(
            "wrote {} bytes to {}",
            content.len(),
            target.display()
        ))
    }
}

async fn canonicalize_existing_or_ancestor(target: &Path) -> CoreResult<PathBuf> {
    let mut current = target;
    loop {
        match tokio::fs::canonicalize(current).await {
            Ok(canonical) => return Ok(canonical),
            Err(error) if error.kind() == ErrorKind::NotFound => {
                current = current.parent().ok_or_else(|| {
                    policy::tool_error(format!(
                        "cannot resolve the nearest existing ancestor of '{}'",
                        target.display()
                    ))
                })?;
            }
            Err(error) => {
                return Err(policy::io_error("resolve write path", current, error));
            }
        }
    }
}

async fn atomic_write(target: &Path, contents: &[u8]) -> CoreResult<()> {
    let parent = target
        .parent()
        .ok_or_else(|| policy::tool_error("write_file path must include a parent directory"))?;

    let mut attempt = 0_u32;
    loop {
        let sequence = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let temporary_name =
            format!(".rcode-{}-{sequence}.tmp", std::process::id());
        let temporary = parent.join(temporary_name);

        match tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .await
        {
            Ok(mut file) => {
                let written = async {
                    file.write_all(contents).await?;
                    file.flush().await
                }
                .await;
                drop(file);
                if let Err(error) = written {
                    let _ = tokio::fs::remove_file(&temporary).await;
                    return Err(policy::io_error("write temporary file", &temporary, error));
                }
                return match replace_file(&temporary, target).await {
                    Ok(()) => Ok(()),
                    Err(error) => {
                        let _ = tokio::fs::remove_file(&temporary).await;
                        Err(policy::io_error("replace target file", target, error))
                    }
                };
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists && attempt < 16 => {
                attempt += 1;
            }
            Err(error) => {
                return Err(policy::io_error("create temporary file", &temporary, error));
            }
        }
    }
}

async fn replace_file(from: &Path, to: &Path) -> std::io::Result<()> {
    match tokio::fs::rename(from, to).await {
        Ok(()) => Ok(()),
        // `std::fs::rename` cannot replace an existing destination on Windows.
        #[cfg(windows)]
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::AlreadyExists | ErrorKind::PermissionDenied
            ) =>
        {
            tokio::fs::remove_file(to).await?;
            tokio::fs::rename(from, to).await
        }
        Err(error) => Err(error),
    }
}

fn decode_text(bytes: Vec<u8>, cap: usize) -> CoreResult<String> {
    let exceeded_read_limit = bytes.len() > cap;
    match String::from_utf8(bytes) {
        Ok(text) => Ok(text),
        Err(error) => {
            // A large valid file can end mid-code-point at the read limit; keep the valid prefix,
            // which necessarily extends past the cap, so the executor reports truncation.
            let valid = error.utf8_error().valid_up_to();
            if exceeded_read_limit && valid > cap {
                let mut bytes = error.into_bytes();
                bytes.truncate(valid);
                String::from_utf8(bytes).map_err(|_| invalid_utf8())
            } else {
                Err(invalid_utf8())
            }
        }
    }
}

fn invalid_utf8() -> CoreError {
    CoreError::Io(std::io::Error::new(
        ErrorKind::InvalidData,
        "file content is not valid UTF-8",
    ))
}
