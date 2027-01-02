//! `read` and `write` with reusable file authorization, symlink-aware path identity,
//! captured file policy, approval routing, and same-directory atomic replace writes.
//!
//! Spec: TOOL-API-02, TOOL-API-04, TOOL-ACC-03

pub(crate) mod artifact;
pub(crate) mod selection;

use self::selection::{ReadSelection, SelectedText};
use super::checked_io;
use super::render::{compact_path, read_target, READ_FILE_CLIPPED_EXTRA};
use crate::config::EditMode as ConfigEditMode;
use crate::events::Identity;
use crate::executor::DESCRIPTION_ARGUMENT;
use crate::policy::{self, Boundaries, FilePolicyDecision};
use crate::virtual_output::{self, TargetResult};
use crate::tools::{
    additions_only_diff_markdown, bool_argument, parameter, string_argument,
    take_edit_mode_argument, EditState, CALL_ID_ARGUMENT,
};
use async_trait::async_trait;
use futures_util::future::BoxFuture;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    ApprovalBroker, ApprovalDecision, ApprovalOperation, ApprovalUnavailable,
    FileApprovalPreview, FileOperation,
    ImageInput, ParamType, Tool, ToolCallRequest, ToolCallResult, ToolDefinition, ToolPresentationHandle,
    ToolPresentationHints, ToolResultDisplay, ToolResultSegment, VirtualFileChange, VirtualFileCommit,
    VirtualFileExpected, VirtualFileFeedback, WorkspacePolicy, TOOL_DESCRIPTION_ARGUMENT,
    parse_virtual_target, validate_tool_description,
};
use serde_json::{Map, Value};
use std::ffi::OsString;
use std::io::ErrorKind;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PATH_ARGUMENT: &str = "path";
const CONTENT_ARGUMENT: &str = "content";
const CREATE_PARENTS_ARGUMENT: &str = "create_parents";
const START_LINE_ARGUMENT: &str = "start_line";
const END_LINE_ARGUMENT: &str = "end_line";
const START_CHAR_ARGUMENT: &str = "start_char";
const END_CHAR_ARGUMENT: &str = "end_char";
const READ_FILE_DISPLAY_ID: &str = "rcode.read";
const WRITE_FILE_DISPLAY_ID: &str = "rcode.write";
const READ_FILE_LEN_EXTRA: &str = "file_len";
const READ_FILE_FORMAT_EXTRA: &str = "format";
const READ_FILE_FORMAT_HASHLINE: &str = "hashline";
const READ_FILE_FORMAT_TEXT: &str = "text";
const READ_FILE_TOTAL_LINES_EXTRA: &str = "total_lines";
const READ_FILE_TOTAL_CHARS_EXTRA: &str = "total_chars";
const READ_FILE_RETURNED_LINES_EXTRA: &str = "returned_lines";
const READ_FILE_SELECTED_EXTRA: &str = "selected";
const READ_FILE_DEFAULT_READ_CHARS_EXTRA: &str = "default_read_chars";
const READ_IMAGE_MAX_BYTES: usize = 32 * 1024 * 1024 + 13;
const READ_IMAGE_TOO_LARGE: &str = "image exceeds the maximum supported size";
const READ_RANGE_IMAGE_ERROR: &str = "read line or character bounds are not supported for images";
const REQUESTED_ADDITIONS_LABEL: &str = "Requested additions";
const MAX_SYMLINK_DEPTH: usize = 40;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);
static COMMIT_MUTEX: LazyLock<Arc<tokio::sync::Mutex<()>>> =
    LazyLock::new(|| Arc::new(tokio::sync::Mutex::new(())));

/// Serializes commit phases (revalidation, pre-image recheck, atomic replacement, move/delete)
/// across `write` and `edit`. It is never held across authorization or approval waits.
///
/// Spec: TOOL-API-04, TOOL-ACC-03
pub(crate) async fn commit_guard() -> tokio::sync::OwnedMutexGuard<()> {
    Arc::clone(&*COMMIT_MUTEX).lock_owned().await
}

/// Canonical locations authorized for one file operation.
///
/// `resolved_path` and `resolved_destination` are the canonical actual targets produced by
/// symlink-aware resolution; callers perform effects on these exact paths after revalidation.
///
/// Spec: TOOL-API-04, TOOL-ACC-03
pub(crate) struct AuthorizedFile {
    /// Authorized canonical actual source/target path.
    pub(crate) resolved_path: PathBuf,
    /// Authorized canonical actual move destination, when one was requested.
    pub(crate) resolved_destination: Option<PathBuf>,
    action: FileOperation,
    requested_path: PathBuf,
    requested_destination: Option<PathBuf>,
    policy: WorkspacePolicy,
    boundaries: Boundaries,
    /// Additional containment roots supplied by a forwarded disk route target.
    within: Option<Vec<PathBuf>>,
    /// Strong checked opened-handle identity captured during authorization for forwarded disk
    /// read/edit hops; `None` for writes, direct disk paths, or an authorized missing target.
    checked_identity: Option<checked_io::FileIdentity>,
    identity: Option<FileIdentity>,
    destination_identity: Option<FileIdentity>,
    scope: Scope,
    caller: Option<Identity>,
}

impl AuthorizedFile {
    /// Whether `other` authorizes the same actual target as this authorization.
    ///
    /// Matches either this authorization's source target or its authorized move destination,
    /// requiring both the resolved path and the captured filesystem identity to agree. This
    /// binds an independent read authorization to the file an edit authorization observed.
    ///
    /// Spec: TOOL-API-04, TOOL-ACC-03
    pub(crate) fn same_target(&self, other: &Self) -> bool {
        if self.resolved_path == other.resolved_path
            && self.identity.as_ref() == other.identity.as_ref()
        {
            return true;
        }
        self.resolved_destination.as_deref() == Some(other.resolved_path.as_path())
            && self.destination_identity.as_ref() == other.identity.as_ref()
    }

    /// Revalidates this authorization, opens the authorized target, verifies the opened handle's
    /// filesystem identity still matches the authorized identity, and returns the open handle.
    ///
    /// Spec: TOOL-API-04, TOOL-ACC-03
    async fn open_checked(&self) -> CoreResult<tokio::fs::File> {
        self.revalidate().await?;
        let file = tokio::fs::File::open(&self.resolved_path)
            .await
            .map_err(|error| policy::io_error("read file", &self.resolved_path, error))?;
        let metadata = file
            .metadata()
            .await
            .map_err(|error| policy::io_error("inspect file identity", &self.resolved_path, error))?;
        if Some(&identity_from_metadata(&metadata)) != self.identity.as_ref() {
            return Err(unstable_identity_error(&self.resolved_path));
        }
        Ok(file)
    }

    /// Revalidates this authorization, opens the target, verifies the opened handle matches the
    /// authorized identity, and reads the complete file contents.
    ///
    /// Spec: TOOL-API-04, TOOL-ACC-03
    pub(crate) async fn read_validated(&self) -> CoreResult<Vec<u8>> {
        let mut file = self.open_checked().await?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .await
            .map_err(|error| policy::io_error("read file", &self.resolved_path, error))?;
        Ok(bytes)
    }

    /// Additional containment roots supplied by a forwarded disk route target.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04
    pub(crate) fn within(&self) -> Option<&[PathBuf]> {
        self.within.as_deref()
    }

    /// Normalized requested path captured for this authorization.
    ///
    /// Used to bind an independently authorized preimage read to this edit target's authored
    /// path without leaking a resolved alias.
    ///
    /// Spec: TOOL-API-04, TOOL-ACC-03
    pub(crate) fn requested_path(&self) -> &Path {
        &self.requested_path
    }

    /// Builds pinned containment roots for a forwarded disk terminal operation.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, PROTO-ACC-25
    fn checked_roots(&self) -> CoreResult<checked_io::CheckedRoots> {
        build_checked_roots(&self.boundaries, self.within())
    }

    /// Redacts internals from a checked terminal operation error so callers can map it to the
    /// original requested target display path without leaking forwarded disk destinations.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05
    fn sanitize_checked_error(&self, error: CoreError) -> CoreError {
        if matches!(error, CoreError::Cancelled) {
            return error;
        }
        let mut redactions: Vec<String> = vec![
            self.requested_path.to_string_lossy().into_owned(),
            self.resolved_path.to_string_lossy().into_owned(),
            self.boundaries.workspace_root.to_string_lossy().into_owned(),
            self.boundaries.lexical_workspace_root.to_string_lossy().into_owned(),
            self.boundaries.base_directory.to_string_lossy().into_owned(),
        ];
        redactions.extend(
            self.boundaries
                .ancestor_roots
                .iter()
                .map(|path| path.to_string_lossy().into_owned()),
        );
        if let Some(roots) = &self.within {
            redactions.extend(roots.iter().map(|path| path.to_string_lossy().into_owned()));
        }
        if let Some(path) = &self.requested_destination {
            redactions.push(path.to_string_lossy().into_owned());
        }
        if let Some(path) = &self.resolved_destination {
            redactions.push(path.to_string_lossy().into_owned());
        }
        redactions.retain(|path| {
            !path.is_empty()
                && path != "/"
                && path != "\\"
                && Path::new(path.as_str()).is_absolute()
        });
        redactions.sort_by(|left, right| right.len().cmp(&left.len()));
        redactions.dedup();
        let redact = |message: String| {
            let mut message = message;
            for path in &redactions {
                if message.contains(path.as_str()) {
                    message = message.replace(path.as_str(), "<file>");
                }
            }
            message
        };
        match error {
            CoreError::Io(error) => {
                let kind = error.kind();
                let message = redact(error.to_string());
                CoreError::Io(std::io::Error::new(kind, message))
            }
            CoreError::External { extension, message } => CoreError::External {
                extension,
                message: redact(message),
            },
            other => policy::tool_error(redact(other.to_string())),
        }
    }

    /// Opens, contains and reads the complete authorized regular file through race-safe pinned
    /// handles off the async poll in finite cancellable chunks, comparing opened identity to the
    /// identity captured during authorization and rejecting presence changes.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, TOOL-ACC-17
    pub(crate) async fn read_checked(&self) -> CoreResult<checked_io::CheckedRead> {
        self.read_full_cancellable_checked().await
    }

    /// Reads a bounded portion of the authorized regular file off the async poll, comparing the
    /// actually opened handle identity to the authorized identity and rejecting presence changes.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, TOOL-ACC-17
    pub(crate) async fn read_bounded_checked(
        &self,
        max_bytes: usize,
    ) -> CoreResult<checked_io::BoundedRead> {
        self.revalidate()
            .await
            .map_err(|error| self.checked_setup_error(error))?;
        if self.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let roots = self
            .checked_roots()
            .map_err(|error| self.checked_setup_error(error))?;
        let expected = self.checked_identity.as_ref();
        let result = tokio::select! {
            result = roots.read_bounded(&self.resolved_path, max_bytes, expected) => result,
            _ = self.scope.cancellation().cancelled() => Err(CoreError::Cancelled),
        };
        self.checked_read_result(expected, result)
    }

    /// Reads the complete authorized regular file off the async poll in finite chunks with
    /// cancellation and opened-identity enforcement.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, TOOL-ACC-17
    pub(crate) async fn read_full_cancellable_checked(
        &self,
    ) -> CoreResult<checked_io::CheckedRead> {
        self.revalidate()
            .await
            .map_err(|error| self.checked_setup_error(error))?;
        if self.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let roots = self
            .checked_roots()
            .map_err(|error| self.checked_setup_error(error))?;
        let expected = self.checked_identity.as_ref();
        let token = self.scope.cancellation().clone();
        let result = tokio::select! {
            result = roots.read_full_cancellable(
                &self.resolved_path,
                expected,
                move || token.is_cancelled(),
            ) => result,
            _ = self.scope.cancellation().cancelled() => Err(CoreError::Cancelled),
        };
        self.checked_read_result(expected, result)
    }

    fn checked_read_result<T>(
        &self,
        expected: Option<&checked_io::FileIdentity>,
        result: CoreResult<T>,
    ) -> CoreResult<T> {
        match result {
            Ok(_) if expected.is_none() => Err(self.checked_presence_conflict()),
            Ok(value) => Ok(value),
            Err(CoreError::Cancelled) => Err(CoreError::Cancelled),
            Err(error) if expected.is_some() && is_not_found_error(&error) => {
                Err(self.checked_presence_conflict())
            }
            Err(error) => Err(self.sanitize_checked_error(error)),
        }
    }

    fn checked_presence_conflict(&self) -> CoreError {
        self.sanitize_checked_error(policy::tool_error(
            "file path identity is unstable: file presence changed during the operation",
        ))
    }

    fn checked_setup_error(&self, error: CoreError) -> CoreError {
        if matches!(error, CoreError::Cancelled) {
            return CoreError::Cancelled;
        }
        match self.sanitize_checked_error(error) {
            CoreError::Io(error) => {
                policy::tool_error(format!("checked disk setup failed: {error}"))
            }
            other => other,
        }
    }

    /// Writes the authorized regular file through a verified parent handle.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04
    pub(crate) async fn write_checked(
        &self,
        contents: &[u8],
        create_parents: bool,
        expectation: checked_io::PreimageExpectation,
    ) -> CoreResult<checked_io::CheckedTarget> {
        self.revalidate()
            .await
            .map_err(|error| self.checked_setup_error(error))?;
        if self.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let roots = self
            .checked_roots()
            .map_err(|error| self.checked_setup_error(error))?;
        roots
            .write(&self.resolved_path, contents, create_parents, expectation)
            .map_err(|error| self.sanitize_checked_error(error))
    }

    /// Deletes the authorized regular file through a verified parent handle.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04
    pub(crate) async fn delete_checked(
        &self,
        expectation: checked_io::PreimageExpectation,
    ) -> CoreResult<()> {
        self.revalidate()
            .await
            .map_err(|error| self.checked_setup_error(error))?;
        if self.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let roots = self
            .checked_roots()
            .map_err(|error| self.checked_setup_error(error))?;
        roots
            .delete(&self.resolved_path, expectation)
            .map_err(|error| self.sanitize_checked_error(error))
    }

    /// Revalidates the captured caller identity, policy boundaries, symlink-resolved path
    /// identity, and (for read/edit operations) the filesystem identity of existing targets.
    ///
    /// Spec: TOOL-API-04, TOOL-ACC-03
    pub(crate) async fn revalidate(&self) -> CoreResult<()> {
        if let Some(expected) = &self.caller {
            let caller = Identity::from_scope(&self.scope).map_err(|_| {
                policy::tool_error("file operation caller identity is no longer available")
            })?;
            if caller.session_id != expected.session_id
                || caller.agent_id != expected.agent_id
                || caller.turn_id != expected.turn_id
            {
                return Err(policy::tool_error(
                    "file operation caller identity changed during the operation",
                ));
            }
        }

        let boundaries =
            policy::resolve_boundaries_from(&self.policy, &self.boundaries.base_directory)
                .await?;
        if boundaries.workspace_root != self.boundaries.workspace_root
            || boundaries.ancestor_roots != self.boundaries.ancestor_roots
            || boundaries.lexical_workspace_root != self.boundaries.lexical_workspace_root
        {
            return Err(policy::tool_error(
                "workspace policy boundaries changed during the file operation",
            ));
        }

        let resolved = resolve_actual_path(&self.requested_path).await?;
        if resolved != self.resolved_path {
            return Err(unstable_path_error(
                &self.requested_path,
                &self.resolved_path,
                &resolved,
            ));
        }
        if let (Some(requested), Some(expected)) =
            (&self.requested_destination, &self.resolved_destination)
        {
            let resolved = resolve_actual_path(requested).await?;
            if resolved != *expected {
                return Err(unstable_path_error(requested, expected, &resolved));
            }
        }

        // Overwrite operations are authorized for the path, not for one prior file incarnation:
        // serialized write commits may legitimately replace the inode while another writer
        // waits. Read/edit operations bind to the observed file identity so a swapped target is
        // rejected instead of silently reading or editing a different file.
        if self.action != FileOperation::Write {
            let current = capture_identity(&self.resolved_path).await?;
            if current != self.identity {
                return Err(unstable_identity_error(&self.resolved_path));
            }
            if let Some(destination) = &self.resolved_destination {
                let current = capture_identity(destination).await?;
                if current != self.destination_identity {
                    return Err(unstable_identity_error(destination));
                }
            }
        }
        Ok(())
    }
}

/// Builds pinned checked containment roots from canonical policy boundaries and route roots.
///
/// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, PROTO-ACC-25
fn build_checked_roots(
    boundaries: &Boundaries,
    within: Option<&[PathBuf]>,
) -> CoreResult<checked_io::CheckedRoots> {
    let mut ceilings = boundaries.ancestor_roots.clone();
    if !ceilings.contains(&boundaries.workspace_root) {
        ceilings.push(boundaries.workspace_root.clone());
    }
    checked_io::CheckedRoots::new(within, &ceilings)
}

fn is_not_found_error(error: &CoreError) -> bool {
    matches!(error, CoreError::Io(error) if error.kind() == std::io::ErrorKind::NotFound)
}

fn unstable_path_error(requested: &Path, expected: &Path, actual: &Path) -> CoreError {
    policy::tool_error(format!(
        "file path identity is unstable: '{}' now resolves to '{}' instead of '{}'",
        requested.display(),
        actual.display(),
        expected.display()
    ))
}

fn unstable_identity_error(path: &Path) -> CoreError {
    policy::tool_error(format!(
        "file path identity is unstable: '{}' changed during the operation",
        path.display()
    ))
}

/// Effective edit instructions carried by reference until an approval request is built.
///
/// Spec: PROTO-API-04, TOOL-API-04
#[derive(Clone, Copy)]
pub(crate) enum EditInstructionSource<'a> {
    Structured(&'a Map<String, Value>),
    Text(&'a str),
}

/// Invocation preview data carried cheaply by reference until a file approval is requested.
///
/// Spec: PROTO-API-04, TOOL-API-04, TOOL-API-06
#[derive(Clone, Copy)]
pub(crate) enum FileApprovalPreviewSource<'a> {
    Read(ReadSelection, usize),
    EditPreimage,
    Write(&'a str),
    Edit {
        mode: &'a str,
        changes: EditInstructionSource<'a>,
    },
}

impl FileApprovalPreviewSource<'_> {
    /// Materializes the owned wire preview only when an approval request is actually built.
    pub(crate) fn materialize(self) -> CoreResult<FileApprovalPreview> {
        match self {
            Self::Read(selection, default_read_chars) => {
                Ok(selection.approval_preview(default_read_chars))
            }
            Self::EditPreimage => Ok(FileApprovalPreview::EditPreimage),
            Self::Write(content) => Ok(FileApprovalPreview::Write {
                content: content.to_owned(),
            }),
            Self::Edit { mode, changes } => Ok(FileApprovalPreview::Edit {
                mode: mode.to_owned(),
                changes: match changes {
                    EditInstructionSource::Structured(arguments) => {
                        serde_json::to_string(arguments).map_err(|error| {
                            policy::tool_error(format!("invalid edit preview: {error}"))
                        })?
                    }
                    EditInstructionSource::Text(text) => text.to_owned(),
                },
            }),
        }
    }
}

/// Authorizes one read/write/edit operation and its optional move destination.
///
/// Resolves the captured policy boundaries, normalizes the requested paths, resolves symlinks to
/// canonical actual paths, evaluates ordered file rules over both requested and resolved paths,
/// enforces the narrowed-child hard ceiling, routes `ask` decisions through the approval broker,
/// and revalidates the result before returning. No file contents are read and no directories are
/// created before this returns `Ok`.
///
/// Spec: TOOL-API-02, TOOL-API-04, TOOL-ACC-03, PROTO-API-04
#[allow(clippy::too_many_arguments)]
pub(crate) async fn authorize(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    path: &Path,
    destination: Option<&Path>,
    call_id: &str,
    description: Option<&str>,
    preview: FileApprovalPreviewSource<'_>,
) -> CoreResult<AuthorizedFile> {
    authorize_inner(scope, policy, action, path, destination, None, false, call_id, description, preview, None).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn authorize_with_resolved(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    path: &Path,
    destination: Option<&Path>,
    call_id: &str,
    description: Option<&str>,
    preview: FileApprovalPreviewSource<'_>,
    resolved: Option<&mut Vec<(PathBuf, PathBuf)>>,
) -> CoreResult<AuthorizedFile> {
    authorize_inner(scope, policy, action, path, destination, None, false, call_id, description, preview, resolved).await
}

/// Authorizes one forwarded disk route hop with additional required containment roots.
///
/// Ordinary file authorization (rules, narrowed ceiling, approvals over the actual absolute and
/// resolved paths) runs unchanged; `within` roots are additionally enforced against the opened
/// regular-file and verification parent handles by [`checked_io`].
///
/// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, PROTO-ACC-25
#[allow(clippy::too_many_arguments)]
pub(crate) async fn authorize_disk_hop(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    path: &Path,
    within: Option<&[PathBuf]>,
    call_id: &str,
    description: Option<&str>,
    preview: FileApprovalPreviewSource<'_>,
) -> CoreResult<AuthorizedFile> {
    authorize_inner(scope, policy, action, path, None, within, true, call_id, description, preview, None).await
}

#[allow(clippy::too_many_arguments)]
async fn authorize_inner(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    path: &Path,
    destination: Option<&Path>,
    within: Option<&[PathBuf]>,
    checked: bool,
    call_id: &str,
    description: Option<&str>,
    preview: FileApprovalPreviewSource<'_>,
    mut resolved: Option<&mut Vec<(PathBuf, PathBuf)>>,
) -> CoreResult<AuthorizedFile> {
    if let Some(roots) = within {
        if roots.is_empty() || roots.iter().any(|root| !root.is_absolute()) {
            return Err(policy::tool_error("invalid disk route containment roots"));
        }
    }
    let boundaries = policy::resolve_boundaries(policy).await?;
    let requested_path = normalize_requested_path(&boundaries, path)?;
    let requested_destination = destination
        .map(|path| normalize_requested_path(&boundaries, path))
        .transpose()?;

    let resolved_path = resolve_actual_path(&requested_path).await?;
    let resolved_destination = match &requested_destination {
        Some(path) => Some(resolve_actual_path(path).await?),
        None => None,
    };

    let mut decision = policy::evaluate_file_path(
        &boundaries,
        policy,
        action,
        &requested_path,
        &resolved_path,
    );
    if let (Some(requested), Some(resolved)) = (&requested_destination, &resolved_destination) {
        decision = decision.combine(policy::evaluate_file_path(
            &boundaries,
            policy,
            action,
            requested,
            resolved,
        ));
    }
    match decision {
        FilePolicyDecision::DenyCeiling => {
            let offending = first_outside_ceiling(
                &boundaries,
                &requested_path,
                &resolved_path,
                requested_destination.as_deref(),
                resolved_destination.as_deref(),
            );
            return Err(policy::tool_error(format!(
                "workspace policy violation: file {} target '{}' is outside the narrowed workspace root '{}'",
                action_label(action),
                offending.display(),
                boundaries.workspace_root.display()
            )));
        }
        FilePolicyDecision::DenyRule => {
            if let Some(resolved) = resolved.as_deref_mut() {
                resolved.push((requested_path.clone(), resolved_path.clone()));
                if let (Some(requested), Some(actual)) = (&requested_destination, &resolved_destination) {
                    resolved.push((requested.clone(), actual.clone()));
                }
            }
            return Err(policy::tool_error(format!(
                "file operation denied by file policy: {}",
                action_label(action)
            )));
        }
        FilePolicyDecision::Allow | FilePolicyDecision::Ask => {}
    }

    // Capture identity before any approval wait so a target or symlink replaced while the
    // request is pending fails revalidation instead of authorizing the replacement.
    let identity = if action == FileOperation::Write {
        None
    } else {
        capture_identity(&resolved_path).await?
    };
    let checked_identity = if checked && action != FileOperation::Write {
        let roots = build_checked_roots(&boundaries, within)?;
        roots.identity(&resolved_path)?
    } else {
        None
    };
    let destination_identity = match (&resolved_destination, action) {
        (Some(destination), action) if action != FileOperation::Write => {
            capture_identity(destination).await?
        }
        _ => None,
    };
    let caller_before = Identity::from_scope(scope).ok();

    if decision == FilePolicyDecision::Ask {
        if let Err(error) = request_file_approval(
            scope,
            policy,
            action,
            call_id,
            description,
            preview,
            &requested_path,
            &resolved_path,
            &requested_destination,
            &resolved_destination,
        ).await {
            if let Some(resolved) = resolved.as_deref_mut() {
                resolved.push((requested_path.clone(), resolved_path.clone()));
                if let (Some(requested), Some(actual)) = (&requested_destination, &resolved_destination) {
                    resolved.push((requested.clone(), actual.clone()));
                }
            }
            return Err(error);
        }
    }

    let authorized = AuthorizedFile {
        resolved_path,
        resolved_destination,
        action,
        requested_path,
        requested_destination,
        policy: policy.clone(),
        boundaries,
        within: within.map(|roots| roots.to_vec()),
        checked_identity,
        identity,
        destination_identity,
        scope: scope.clone(),
        caller: caller_before,
    };
    authorized.revalidate().await?;
    if let Some(resolved) = resolved {
        resolved.push((authorized.requested_path.clone(), authorized.resolved_path.clone()));
        if let (Some(requested), Some(actual)) = (&authorized.requested_destination, &authorized.resolved_destination) {
            resolved.push((requested.clone(), actual.clone()));
        }
    }
    Ok(authorized)
}

fn first_outside_ceiling(
    boundaries: &Boundaries,
    requested: &Path,
    resolved: &Path,
    requested_destination: Option<&Path>,
    resolved_destination: Option<&Path>,
) -> PathBuf {
    for candidate in [Some(requested), Some(resolved), requested_destination, resolved_destination] {
        if let Some(candidate) = candidate {
            if !boundaries.contains_effective(candidate) {
                return candidate.to_path_buf();
            }
        }
    }
    resolved.to_path_buf()
}

#[allow(clippy::too_many_arguments)]
async fn request_file_approval(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    call_id: &str,
    description: Option<&str>,
    preview: FileApprovalPreviewSource<'_>,
    requested_path: &Path,
    resolved_path: &Path,
    requested_destination: &Option<PathBuf>,
    resolved_destination: &Option<PathBuf>,
) -> CoreResult<()> {
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let caller = Identity::from_scope(scope).map_err(|_| {
        policy::tool_error("file operation approval unavailable: caller identity is unavailable")
    })?;
    let Some(broker) = scope.service::<ApprovalBroker>() else {
        return Err(policy::tool_error(
            "file operation approval unavailable: no approval broker is available",
        ));
    };
    let operation = ApprovalOperation::File {
        action,
        workspace_root: policy.workspace_root.clone(),
        path: requested_path.to_path_buf(),
        resolved_path: resolved_path.to_path_buf(),
        destination: requested_destination.clone(),
        resolved_destination: resolved_destination.clone(),
    };
    let description = description
        .filter(|description| !description.trim().is_empty())
        .unwrap_or_else(|| action_description(action));
    let preview = preview.materialize()?;
    let request = broker.request_with_preview_scoped(
        scope,
        caller.session_id.clone(),
        caller.agent_id.clone(),
        caller.turn_id.clone(),
        call_id.to_string(),
        description,
        operation,
        preview,
    );
    let decision = tokio::select! {
        decision = request => decision,
        _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
    };
    match decision {
        ApprovalDecision::Allow => Ok(()),
        ApprovalDecision::Deny(advice) => Err(policy::tool_error(match advice {
            Some(advice) => format!("User denied. What to do instead:\n{advice}"),
            None => "User explicitly denied this file operation.".to_string(),
        })),
        ApprovalDecision::Unavailable(cause) => Err(policy::tool_error(format!(
            "file operation approval unavailable: {}",
            unavailable_reason(cause)
        ))),
    }
}

fn unavailable_reason(cause: ApprovalUnavailable) -> &'static str {
    match cause {
        ApprovalUnavailable::NoResponder => "no approval responder is subscribed",
        ApprovalUnavailable::Disconnected => "the approval responder disconnected",
        ApprovalUnavailable::Unsubscribed => "the approval responder unsubscribed",
        ApprovalUnavailable::SessionClosed => "the approval session was closed",
        ApprovalUnavailable::Shutdown => "the approval broker shut down",
        ApprovalUnavailable::DeliveryFailed => "approval delivery failed",
    }
}

fn action_label(action: FileOperation) -> &'static str {
    match action {
        FileOperation::Read => "read",
        FileOperation::Write => "write",
        FileOperation::Edit => "edit",
    }
}

fn action_description(action: FileOperation) -> &'static str {
    match action {
        FileOperation::Read => "Read file",
        FileOperation::Write => "Write file",
        FileOperation::Edit => "Edit file",
    }
}

/// Extracts an optional validated framework description passed as internal invocation context.
fn take_file_description(arguments: &mut Map<String, Value>) -> CoreResult<Option<String>> {
    let value = match arguments.remove(DESCRIPTION_ARGUMENT) {
        Some(value) => Some(value),
        None => arguments.remove(TOOL_DESCRIPTION_ARGUMENT),
    };
    validate_tool_description(value.as_ref(), false)
        .map(|description| description.map(str::to_owned))
}

/// Projects the parsed `path` and requested read bounds into the separate compact target field.
/// Missing, non-string, or empty targets leave the target unset for the normal fallback.
///
/// Spec: TOOL-API-04, PROTO-API-13
fn read_path_presentation(call: &ToolCallRequest) -> ToolPresentationHints {
    let target = call
        .arguments
        .get(PATH_ARGUMENT)
        .and_then(Value::as_str)
        .filter(|path| !path.trim().is_empty())
        .map(|path| {
            read_target(
                path,
                &Value::Object(call.arguments.clone()),
            )
        });
    ToolPresentationHints {
        target,
        ..ToolPresentationHints::default()
    }
}

/// Projects only the parsed `path` field into the separate compact target field for `write`.
/// Missing, non-string, or empty targets leave the target unset for the normal fallback.
///
/// Spec: TOOL-API-04, PROTO-API-13
fn write_path_presentation(call: &ToolCallRequest) -> ToolPresentationHints {
    let target = call
        .arguments
        .get(PATH_ARGUMENT)
        .and_then(Value::as_str)
        .filter(|path| !path.trim().is_empty())
        .map(compact_path);
    ToolPresentationHints {
        target,
        ..ToolPresentationHints::default()
    }
}

fn normalize_requested_path(boundaries: &Boundaries, path: &Path) -> CoreResult<PathBuf> {
    let home = policy::process_home_dir();
    let expanded = rcode_protocol::expand_tilde(path, home.as_deref())
        .map_err(|error| policy::tool_error(error.to_string()))?;
    let joined = if expanded.is_absolute() {
        expanded
    } else {
        boundaries.workspace_root.join(expanded)
    };
    Ok(policy::normalize_lexical(&joined))
}

/// Resolves a normalized absolute path to its canonical actual location, following symlinks even
/// when the final target does not exist yet (nearest existing ancestor canonicalization).
///
/// Spec: TOOL-API-04, TOOL-ACC-03
async fn resolve_actual_path(path: &Path) -> CoreResult<PathBuf> {
    resolve_actual_inner(policy::normalize_lexical(path), 0).await
}

fn resolve_actual_inner(
    path: PathBuf,
    depth: usize,
) -> BoxFuture<'static, CoreResult<PathBuf>> {
    Box::pin(async move {
        if depth > MAX_SYMLINK_DEPTH {
            return Err(policy::tool_error(format!(
                "file path identity is unstable: '{}' has too many levels of symbolic links",
                path.display()
            )));
        }
        match tokio::fs::canonicalize(&path).await {
            Ok(canonical) => return Ok(canonical),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(policy::io_error("resolve file path", &path, error)),
        }

        let mut existing = path.clone();
        let mut tail: Vec<OsString> = Vec::new();
        loop {
            match tokio::fs::symlink_metadata(&existing).await {
                Ok(metadata) => {
                    if metadata.file_type().is_symlink() {
                        let target = tokio::fs::read_link(&existing).await.map_err(|error| {
                            policy::io_error("read symbolic link", &existing, error)
                        })?;
                        let parent = existing.parent().unwrap_or_else(|| Path::new(""));
                        let joined = if target.is_absolute() {
                            target
                        } else {
                            parent.join(target)
                        };
                        let normalized_target = policy::normalize_lexical(&joined);
                        let mut rebuilt =
                            resolve_actual_inner(normalized_target, depth + 1).await?;
                        for name in tail.iter().rev() {
                            rebuilt.push(name);
                        }
                        return Ok(policy::normalize_lexical(&rebuilt));
                    }
                    let canonical = tokio::fs::canonicalize(&existing)
                        .await
                        .map_err(|error| policy::io_error("resolve file path", &existing, error))?;
                    let mut full = canonical;
                    for name in tail.iter().rev() {
                        full.push(name);
                    }
                    return Ok(policy::normalize_lexical(&full));
                }
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    let Some(name) = existing.file_name() else {
                        return Err(policy::tool_error(format!(
                            "cannot resolve the nearest existing ancestor of '{}'",
                            path.display()
                        )));
                    };
                    tail.push(name.to_os_string());
                    match existing.parent() {
                        Some(parent) if !parent.as_os_str().is_empty() => {
                            existing = parent.to_path_buf();
                        }
                        _ => return Err(policy::io_error("resolve file path", &path, error)),
                    }
                }
                Err(error) => {
                    return Err(policy::io_error("resolve file path", &existing, error));
                }
            }
        }
    })
}

/// Filesystem identity captured for read/edit authorization stability checks.
///
/// Spec: TOOL-API-04, TOOL-ACC-03
#[derive(Debug, Clone, PartialEq, Eq)]
struct FileIdentity {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(not(unix))]
    len: u64,
    #[cfg(not(unix))]
    modified_nanos: Option<u128>,
}

fn identity_from_metadata(metadata: &std::fs::Metadata) -> FileIdentity {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        FileIdentity {
            dev: metadata.dev(),
            ino: metadata.ino(),
        }
    }
    #[cfg(not(unix))]
    {
        let modified_nanos = metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|duration| duration.as_nanos());
        FileIdentity {
            len: metadata.len(),
            modified_nanos,
        }
    }
}

async fn capture_identity(path: &Path) -> CoreResult<Option<FileIdentity>> {
    match tokio::fs::metadata(path).await {
        Ok(metadata) => Ok(Some(identity_from_metadata(&metadata))),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(policy::io_error("inspect file identity", path, error)),
    }
}

/// Immutable precomputed definitions shared by scoped discovery and mode derivation.
struct ReadDefinitionCache {
    plain: ToolDefinition,
    hashline: ToolDefinition,
}

impl ReadDefinitionCache {
    fn new() -> Self {
        let parameters = || {
            vec![
                parameter(
                    PATH_ARGUMENT,
                    "Path relative to the workspace root, or an absolute path inside it",
                    ParamType::String,
                    true,
                    None,
                ),
                parameter(
                    START_LINE_ARGUMENT,
                    "Optional 1-based inclusive first source line to read",
                    ParamType::Integer,
                    false,
                    None,
                ),
                parameter(
                    END_LINE_ARGUMENT,
                    "Optional 1-based inclusive last source line to read",
                    ParamType::Integer,
                    false,
                    None,
                ),
                parameter(
                    START_CHAR_ARGUMENT,
                    "Optional 1-based inclusive first Unicode scalar position relative to the selected lines",
                    ParamType::Integer,
                    false,
                    None,
                ),
                parameter(
                    END_CHAR_ARGUMENT,
                    "Optional 1-based inclusive last Unicode scalar position relative to the selected lines",
                    ParamType::Integer,
                    false,
                    None,
                ),
            ]
        };
        Self {
            plain: ToolDefinition {
                name: "read".to_string(),
                description: "Read a UTF-8 text file or PNG, JPEG, or WebP image inside the workspace".to_string(),
                parameters: parameters(),
                raw_json_schema: None,
            },
            hashline: ToolDefinition {
                name: "read".to_string(),
                description: "Read a UTF-8 text file or PNG, JPEG, or WebP image inside the workspace; hashline mode returns snapshot tags and numbered lines for text".to_string(),
                parameters: parameters(),
                raw_json_schema: None,
            },
        }
    }

    fn for_mode(&self, mode: ConfigEditMode) -> &ToolDefinition {
        if matches!(mode, ConfigEditMode::Hashline) {
            &self.hashline
        } else {
            &self.plain
        }
    }
}

static READ_DEFINITIONS: LazyLock<ReadDefinitionCache> =
    LazyLock::new(ReadDefinitionCache::new);

/// Reads a UTF-8 text file contained by the effective workspace root.
///
/// Spec: TOOL-API-04, TOOL-ACC-03
pub(crate) struct ReadFileTool {
    state: Arc<EditState>,
}

impl ReadFileTool {
    pub(crate) fn new(state: Arc<EditState>) -> Self {
        Self { state }
    }

    fn definition_for(mode: ConfigEditMode) -> ToolDefinition {
        READ_DEFINITIONS.for_mode(mode).clone()
    }

    /// Derives the read mode admitted by a precomputed definition sampled from this tool.
    ///
    /// All non-hashline read modes share one exact definition and one rendering behavior;
    /// hashline is the only distinct definition. The executor pins the sampled definition class
    /// without reconstructing schemas, matching descriptions heuristically, doing a second
    /// registry lookup, or forking the caller scope.
    pub(crate) fn mode_for_definition(definition: &ToolDefinition) -> Option<ConfigEditMode> {
        if definition == READ_DEFINITIONS.for_mode(ConfigEditMode::Hashline) {
            Some(ConfigEditMode::Hashline)
        } else if definition == READ_DEFINITIONS.for_mode(ConfigEditMode::Sloppy) {
            Some(ConfigEditMode::Sloppy)
        } else {
            None
        }
    }

    /// Supplies the compact requested path title; the executor composes any distinct invocation
    /// description before it.
    ///
    /// Spec: TOOL-API-04, PROTO-API-13
    pub(crate) fn presentation_with_mode(
        &self,
        _mode: ConfigEditMode,
        call: &ToolCallRequest,
    ) -> ToolPresentationHints {
        read_path_presentation(call)
    }
}

#[async_trait]
impl Tool for ReadFileTool {
    fn definition(&self) -> ToolDefinition {
        Self::definition_for(self.state.default_edit_mode())
    }

    fn definition_scoped(&self, scope: &Scope) -> ToolDefinition {
        Self::definition_for(self.state.resolve_mode(scope, None))
    }

    fn display_id(&self) -> Option<&str> {
        Some(READ_FILE_DISPLAY_ID)
    }

    /// Supplies only the compact requested path title; the executor composes any distinct
    /// invocation description before it.
    ///
    /// Spec: TOOL-API-04, PROTO-API-13
    fn presentation(&self, call: &ToolCallRequest) -> ToolPresentationHints {
        read_path_presentation(call)
    }

    fn output_is_error(&self, output: &str) -> bool {
        virtual_output::is_error(output)
    }

    fn output_truncated(&self, output: &str) -> bool {
        virtual_output::is_truncated(output)
    }

    fn preserve_output(&self, output: &str) -> bool {
        virtual_output::is_envelope(output)
    }

    /// Supplies only a file information header suffix; the read body itself is never framed.
    ///
    /// Spec: TOOL-API-04, PROTO-API-13
    fn render_result(
        &self,
        _call: &ToolCallRequest,
        result: &ToolCallResult,
        extra: Option<&Map<String, Value>>,
        hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        if result.is_error {
            return virtual_output::virtual_failure_reason(&result.output, extra).map(
                |failure_reason| ToolResultDisplay {
                    segments: Vec::new(),
                    header_suffix: None,
                    failure_reason: Some(failure_reason),
                },
            );
        }
        // Replay uses the persisted original rendering format; absent/legacy extra is treated
        // conservatively as plain text rather than consulting the live tool mode.
        let hashline = extra
            .and_then(|extra| extra.get(READ_FILE_FORMAT_EXTRA))
            .and_then(Value::as_str)
            == Some(READ_FILE_FORMAT_HASHLINE);
        let suffix = if virtual_output::trusted_virtual_extra(extra) {
            let (output, truncated) = virtual_output::read_output(&result.output)?;
            if read_stats(extra).is_some() {
                read_information_suffix(
                    &output,
                    hashline,
                    truncated,
                    extra,
                    hook_rewritten,
                )
            } else {
                let count = output
                    .lines()
                    .count()
                    .saturating_sub(usize::from(hashline && !output.is_empty()));
                let label = if count == 1 { "line" } else { "lines" };
                if truncated {
                    format!("{count} {label} shown (partial)")
                } else {
                    format!("{count} {label}")
                }
            }
        } else if read_stats(extra).is_some() {
            read_information_suffix(
                &result.output,
                hashline,
                result.truncated,
                extra,
                hook_rewritten,
            )
        } else {
            read_file_header_suffix(result, extra, hashline)
        };
        Some(ToolResultDisplay {
            segments: Vec::new(),
            header_suffix: Some(suffix),
            failure_reason: None,
        })
    }

    async fn execute(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        // Public direct Tool::execute always samples live independently of any enclosing
        // executor task-local pin (for example when invoked inside a nested VFS provider).
        let default_read_chars = self.state.default_read_chars(scope);
        self.execute_with_presentation(scope, workspace_policy, arguments, None, default_read_chars)
            .await
    }

    async fn execute_presented(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<String> {
        let default_read_chars = crate::captured_read_chars()
            .unwrap_or_else(|| self.state.default_read_chars(scope));
        self.execute_with_presentation(
            scope,
            workspace_policy,
            arguments,
            Some(presentation),
            default_read_chars,
        )
        .await
    }
}

impl ReadFileTool {
    async fn execute_with_presentation(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        mut arguments: Map<String, Value>,
        presentation: Option<ToolPresentationHandle>,
        default_read_chars: usize,
    ) -> CoreResult<String> {
        let pinned_mode = take_edit_mode_argument(&mut arguments)?;
        let mode = self.state.resolve_mode(scope, pinned_mode);
        let call_id = arguments
            .remove(CALL_ID_ARGUMENT)
            .and_then(|value| value.as_str().map(str::to_owned))
            .unwrap_or_default();
        let description = take_file_description(&mut arguments)?;
        let selection = ReadSelection::parse_object(&arguments)?;
        let execution_id = presentation
            .as_ref()
            .map(|presentation| presentation.snapshot().execution_id)
            .unwrap_or_default();
        let path = string_argument(&arguments, PATH_ARGUMENT)?;
        let cap = workspace_policy.max_output_chars;
        let hashline_mode = matches!(mode, ConfigEditMode::Hashline);
        let format = if hashline_mode {
            READ_FILE_FORMAT_HASHLINE
        } else {
            READ_FILE_FORMAT_TEXT
        };
        match parse_virtual_target(path) {
            Ok(None) => {}
            target => {
                virtual_output::mark_virtual_dispatch();
                let direct_credit_id = if execution_id.is_empty() {
                    Some(format!(
                        "virtual-direct-{}",
                        TEMP_COUNTER.fetch_add(1, Ordering::Relaxed)
                    ))
                } else {
                    None
                };
                let credit_id = direct_credit_id.as_deref().unwrap_or(&execution_id);
                let route = match target {
                    Err(_) => Err(crate::virtual_access::malformed_target_error(scope, path)),
                    Ok(Some(_)) => {
                        read_virtual_route(
                            scope,
                            workspace_policy,
                            path,
                            &call_id,
                            description.as_deref(),
                            &self.state,
                            mode,
                            credit_id,
                            &selection,
                            default_read_chars,
                        )
                        .await
                    }
                    Ok(None) => unreachable!(),
                };
                let finalized = match route {
                    Err(CoreError::Cancelled) => return Err(CoreError::Cancelled),
                    Err(error @ CoreError::ServiceMissing(_)) => return Err(error),
                    other => other,
                };
                let output = match finalized {
                    Ok(success) => {
                        submit_read_extra(
                            presentation.as_ref(),
                            format,
                            success.file_len,
                            success.stats.as_ref(),
                            success.truncated,
                            true,
                        );
                        virtual_output::read_envelope(
                            path,
                            success.output.as_deref(),
                            success.omission_hint.as_deref(),
                            success.truncated,
                            success.feedback,
                            cap,
                        )
                    }
                    Err(error) => {
                        submit_read_extra(
                            presentation.as_ref(),
                            format,
                            None,
                            None,
                            false,
                            true,
                        );
                        virtual_output::envelope(
                            vec![TargetResult {
                                path: path.to_string(),
                                status: "failure".to_string(),
                                output: None,
                                error: Some(error.to_string()),
                                truncated: false,
                                feedback: None,
                            }],
                            cap,
                        )
                    }
                };
                if let Some(credit_id) = direct_credit_id {
                    if let Some((body, truncated)) = virtual_output::read_output(&output) {
                        self.state
                            .settle_virtual_read_call(scope, &credit_id, &body, truncated, mode);
                    } else {
                        self.state.discard_read_call(scope, &credit_id);
                    }
                }
                return Ok(output);
            }
        }
        let authorized = authorize(
            scope,
            workspace_policy,
            FileOperation::Read,
            Path::new(path),
            None,
            &call_id,
            description.as_deref(),
            FileApprovalPreviewSource::Read(selection, default_read_chars),
        )
        .await?;
        let target = authorized.resolved_path.clone();

        let mut file = authorized.open_checked().await?;
        let observed_len = file.metadata().await.ok().map(|metadata| metadata.len());
        let mut prefix = [0u8; 16];
        let mut prefix_len = 0;
        while prefix_len < prefix.len() {
            let count = file
                .read(&mut prefix[prefix_len..])
                .await
                .map_err(|error| policy::io_error("read file", &target, error))?;
            if count == 0 {
                break;
            }
            prefix_len += count;
        }
        let head = &prefix[..prefix_len];
        if is_routed_image(head) {
            if selection.is_explicit() {
                return Err(policy::tool_error(READ_RANGE_IMAGE_ERROR));
            }
            let limit = READ_IMAGE_MAX_BYTES.saturating_add(1);
            let mut bytes = head.to_vec();
            if bytes.len() < limit {
                let remaining = u64::try_from(limit - bytes.len()).unwrap_or(u64::MAX);
                file.take(remaining)
                    .read_to_end(&mut bytes)
                    .await
                    .map_err(|error| policy::io_error("read file", &target, error))?;
            }
            if bytes.len() > READ_IMAGE_MAX_BYTES {
                return Err(policy::tool_error(format!(
                    "image '{}' {READ_IMAGE_TOO_LARGE}",
                    target.display()
                )));
            }
            rcode_protocol::attach_tool_images(
                scope,
                &[ImageInput::Bytes {
                    mime_type: None,
                    bytes: bytes.into(),
                }],
            )?;
            super::record_visited_path(target.clone());
            return Ok(format!("Image: {}", target.display()));
        }
        if hashline_mode {
            let mut bytes = head.to_vec();
            file.read_to_end(&mut bytes)
                .await
                .map_err(|error| policy::io_error("read file", &target, error))?;
            let text = decode_text(bytes, usize::MAX)?;
            let selected = hashline_selected(&selection, &text, default_read_chars);
            let stats = hashline_stats(&selection, &selected, default_read_chars);
            let (rendered, clipped) = if execution_id.is_empty() {
                self.state
                    .render_read(scope, workspace_policy, &target, text, &selection, mode, default_read_chars)
            } else {
                self.state.render_read_call(
                    scope,
                    workspace_policy,
                    &target,
                    text,
                    &execution_id,
                    &selection,
                    mode,
                    default_read_chars,
                )
            };
            submit_read_extra(
                presentation.as_ref(),
                format,
                observed_len,
                Some(&stats),
                clipped,
                false,
            );
            super::record_visited_path(target.clone());
            return Ok(rendered);
        }
        let mut scanner = selection.scanner(Some(cap), default_read_chars);
        scanner.push_bytes(head)?;
        let mut buffer = [0u8; 64 * 1024];
        loop {
            if scope.cancellation().is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            let count = file
                .read(&mut buffer)
                .await
                .map_err(|error| policy::io_error("read file", &target, error))?;
            if count == 0 {
                break;
            }
            scanner.push_bytes(&buffer[..count])?;
        }
        let selected = scanner.finish()?;
        let PlainRead {
            body,
            hint,
            stats,
            clipped,
        } = finish_plain_read(&selection, selected, cap, default_read_chars);
        let mut text = body;
        if let Some(hint) = hint {
            text.push_str(&hint);
        }
        let (rendered, _) = if execution_id.is_empty() {
            self.state
                .render_read(scope, workspace_policy, &target, text, &selection, mode, default_read_chars)
        } else {
            self.state.render_read_call(
                scope,
                workspace_policy,
                &target,
                text,
                &execution_id,
                &selection,
                mode,
                default_read_chars,
            )
        };
        submit_read_extra(
            presentation.as_ref(),
            format,
            observed_len,
            Some(&stats),
            clipped,
            false,
        );
        super::record_visited_path(target.clone());
        Ok(rendered)
    }
}

/// Trusted read-owned observations persisted for suffix replay.
#[derive(Clone, Copy, Debug)]
struct ReadStats {
    total_lines: u64,
    total_chars: u64,
    returned_lines: u64,
    selected: bool,
    default_read_chars: usize,
}

/// Selected plain-text output plus its trusted observations and truthful truncation flag.
struct PlainRead {
    /// Bounded body without the trailing default-omission hint.
    body: String,
    /// Default-omission hint when retained within the body cap, without altering `body`.
    hint: Option<String>,
    stats: ReadStats,
    /// True when content was limited by the default omission cap or a hard scalar budget.
    clipped: bool,
}

/// Successful routed read output before envelope serialization.
struct RouteReadSuccess {
    /// Bounded body without the trailing default-omission hint.
    output: Option<String>,
    /// Default-omission hint kept separate for serialized envelope budgeting.
    omission_hint: Option<String>,
    truncated: bool,
    stats: Option<ReadStats>,
    file_len: Option<u64>,
    feedback: Option<VirtualFileFeedback>,
}

fn truncate_chars(text: &mut String, max_chars: usize) {
    let boundary = crate::char_prefix(text, max_chars).len();
    text.truncate(boundary);
}

fn count_source_lines(text: &str) -> u64 {
    u64::try_from(text.lines().count()).unwrap_or(u64::MAX)
}

fn finish_plain_read(
    selection: &ReadSelection,
    selected: SelectedText,
    cap: usize,
    default_read_chars: usize,
) -> PlainRead {
    let SelectedText {
        text: mut body,
        total_lines,
        total_chars,
        line_range_count,
        default_clipped,
        hint,
        capture_clipped,
        ..
    } = selected;
    let mut clipped = capture_clipped || default_clipped;
    let mut body_clipped = capture_clipped;
    let hint_chars = hint.as_ref().map_or(0, |hint| hint.chars().count());
    let hint_fits = hint_chars > 0 && hint_chars <= cap;
    if hint_fits {
        let available = cap - hint_chars;
        if body.chars().count() > available {
            truncate_chars(&mut body, available);
            clipped = true;
            body_clipped = true;
        }
    } else if body.chars().count() > cap {
        truncate_chars(&mut body, cap);
        clipped = true;
        body_clipped = true;
    }
    let hint = if hint_fits { hint } else { None };
    let returned_lines = if selection.has_line_bounds() && !body_clipped {
        line_range_count
    } else {
        count_source_lines(&body)
    };
    let stats = ReadStats {
        total_lines,
        total_chars,
        returned_lines,
        selected: selection.is_explicit(),
        default_read_chars,
    };
    PlainRead {
        body,
        hint,
        stats,
        clipped,
    }
}

fn hashline_selected(selection: &ReadSelection, text: &str, default_read_chars: usize) -> SelectedText {
    let (_, body) = omp_edit::text::strip_bom(text);
    selection.select(body, default_read_chars)
}

fn hashline_stats(selection: &ReadSelection, selected: &SelectedText, default_read_chars: usize) -> ReadStats {
    ReadStats {
        total_lines: selected.total_lines,
        total_chars: selected.total_chars,
        returned_lines: if selection.has_line_bounds() {
            selected.line_range_count
        } else {
            u64::try_from(selected.lines.len()).unwrap_or(u64::MAX)
        },
        selected: selection.is_explicit(),
        default_read_chars,
    }
}

fn scan_text_bounded(
    selection: &ReadSelection,
    text: &str,
    cap: usize,
    default_read_chars: usize,
) -> CoreResult<SelectedText> {
    let mut scanner = selection.scanner(Some(cap), default_read_chars);
    scanner.push_str(text);
    scanner.finish()
}

#[allow(clippy::too_many_arguments)]
fn submit_read_extra(
    presentation: Option<&ToolPresentationHandle>,
    format: &str,
    file_len: Option<u64>,
    stats: Option<&ReadStats>,
    clipped: bool,
    virtual_dispatch: bool,
) {
    let Some(presentation) = presentation else {
        return;
    };
    let mut extra = Map::new();
    if virtual_dispatch {
        extra.insert(
            virtual_output::VIRTUAL_EXTRA.to_string(),
            Value::Bool(true),
        );
    }
    extra.insert(
        READ_FILE_FORMAT_EXTRA.to_string(),
        Value::String(format.to_string()),
    );
    if let Some(len) = file_len {
        extra.insert(READ_FILE_LEN_EXTRA.to_string(), Value::from(len));
    }
    if let Some(stats) = stats {
        extra.insert(
            READ_FILE_TOTAL_LINES_EXTRA.to_string(),
            Value::from(stats.total_lines),
        );
        extra.insert(
            READ_FILE_TOTAL_CHARS_EXTRA.to_string(),
            Value::from(stats.total_chars),
        );
        extra.insert(
            READ_FILE_RETURNED_LINES_EXTRA.to_string(),
            Value::from(stats.returned_lines),
        );
        extra.insert(
            READ_FILE_SELECTED_EXTRA.to_string(),
            Value::Bool(stats.selected),
        );
        extra.insert(
            READ_FILE_DEFAULT_READ_CHARS_EXTRA.to_string(),
            Value::from(stats.default_read_chars),
        );
    }
    if clipped {
        extra.insert(READ_FILE_CLIPPED_EXTRA.to_string(), Value::Bool(true));
    }
    // Display metadata is best-effort and never changes a successful read.
    let _ = presentation.submit_extra(extra);
}

fn read_stats(extra: Option<&Map<String, Value>>) -> Option<ReadStats> {
    let extra = extra?;
    let total_lines = extra.get(READ_FILE_TOTAL_LINES_EXTRA)?.as_u64()?;
    let total_chars = extra.get(READ_FILE_TOTAL_CHARS_EXTRA)?.as_u64()?;
    let returned_lines = extra.get(READ_FILE_RETURNED_LINES_EXTRA)?.as_u64()?;
    let selected = extra
        .get(READ_FILE_SELECTED_EXTRA)
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let default_read_chars = extra
        .get(READ_FILE_DEFAULT_READ_CHARS_EXTRA)
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(selection::DEFAULT_READ_CHARS);
    Some(ReadStats {
        total_lines,
        total_chars,
        returned_lines,
        selected,
        default_read_chars,
    })
}

fn line_label(count: u64) -> String {
    if count == 1 {
        "1 line".to_string()
    } else {
        format!("{count} lines")
    }
}

/// Removes the trusted default-omission hint (or a clipped prefix of it) before counting visible
/// source lines, so hint rows never inflate or distort returned-line statistics.
fn strip_omission_hint<'a>(
    body: &'a str,
    stats: ReadStats,
    truncated: bool,
) -> &'a str {
    let hint_expected = !stats.selected
        && stats.default_read_chars > 0
        && stats.total_chars > stats.default_read_chars as u64;
    if !hint_expected {
        return body;
    }
    let hint = selection::omission_hint(stats.total_lines, stats.total_chars);
    if let Some(prefix) = body.strip_suffix(&hint) {
        return prefix;
    }
    if truncated {
        if let Some(index) = body.rfind(selection::OMISSION_HINT_MARKER) {
            return &body[..index];
        }
    }
    body
}

fn visible_line_count(body: &str, hashline: bool) -> u64 {
    if hashline {
        let mut lines = body.lines();
        let Some(first) = lines.next() else {
            return 0;
        };
        if first.starts_with('[') {
            if first.ends_with(']') {
                u64::try_from(lines.count()).unwrap_or(u64::MAX)
            } else {
                0
            }
        } else {
            count_source_lines(body)
        }
    } else {
        count_source_lines(body)
    }
}

fn read_information_suffix(
    output: &str,
    hashline: bool,
    truncated: bool,
    extra: Option<&Map<String, Value>>,
    hook_rewritten: bool,
) -> String {
    let Some(stats) = read_stats(extra) else {
        return String::new();
    };
    let Some(extra) = extra else {
        return String::new();
    };
    let body = strip_omission_hint(output, stats, truncated);
    let returned = if truncated || hook_rewritten {
        visible_line_count(body, hashline)
    } else {
        stats.returned_lines
    };
    let default_clipped = !stats.selected
        && stats.default_read_chars > 0
        && stats.total_chars > stats.default_read_chars as u64;
    let whole_complete = !stats.selected
        && !default_clipped
        && !truncated
        && !hook_rewritten
        && returned == stats.total_lines;
    if whole_complete {
        let mut suffix = line_label(stats.total_lines);
        let observed_len = extra
            .get(READ_FILE_LEN_EXTRA)
            .and_then(Value::as_u64);
        let returned_len = u64::try_from(output.len()).unwrap_or(u64::MAX);
        if !hashline {
            if let Some(len) = observed_len {
                if len == returned_len {
                    suffix.push_str(&format!(", {len} B"));
                }
            }
        }
        return suffix;
    }
    let mut suffix = format!("{returned} of {}", line_label(stats.total_lines));
    if truncated {
        suffix.push_str(" (partial)");
        if let Some(len) = extra
            .get(READ_FILE_LEN_EXTRA)
            .and_then(Value::as_u64)
        {
            suffix.push_str(&format!(", {len} B file"));
        }
    }
    suffix
}

fn read_file_header_suffix(
    result: &ToolCallResult,
    extra: Option<&Map<String, Value>>,
    hashline: bool,
) -> String {
    let output_lines = result.output.lines().count();
    let lines = if hashline && output_lines > 0 {
        output_lines - 1
    } else {
        output_lines
    };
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
            name: "write".to_string(),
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

    /// Supplies only the compact requested path title; the executor composes any distinct
    /// invocation description before it.
    ///
    /// Spec: TOOL-API-04, PROTO-API-13
    fn presentation(&self, call: &ToolCallRequest) -> ToolPresentationHints {
        write_path_presentation(call)
    }

    fn output_is_error(&self, output: &str) -> bool {
        virtual_output::is_error(output)
    }

    fn output_truncated(&self, output: &str) -> bool {
        virtual_output::is_truncated(output)
    }

    fn preserve_output(&self, output: &str) -> bool {
        virtual_output::is_envelope(output)
    }

    /// Projects the original requested content as an additions-only fenced diff on confirmed
    /// disk success without reading the old file. Ordinary success starts directly with the diff
    /// fence; only a hook-rewritten invocation labels it as the original request rather than
    /// evidence of actual file contents. Virtual targets never present the original requested
    /// content as a raw content diff; only the confirmed tool result remains authoritative, and
    /// a withheld commit suppresses content presentation entirely.
    ///
    /// Spec: TOOL-API-04, PROTO-API-13
    fn render_result(
        &self,
        call: &ToolCallRequest,
        result: &ToolCallResult,
        extra: Option<&Map<String, Value>>,
        hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        if result.is_error {
            return virtual_output::virtual_failure_reason(&result.output, extra).map(
                |failure_reason| ToolResultDisplay {
                    segments: Vec::new(),
                    header_suffix: None,
                    failure_reason: Some(failure_reason),
                },
            );
        }
        let virtual_target = call
            .arguments
            .get(PATH_ARGUMENT)
            .and_then(Value::as_str)
            .is_some_and(|path| !matches!(parse_virtual_target(path), Ok(None)));
        if virtual_target || virtual_output::trusted_virtual_extra(extra) {
            return None;
        }
        let requested = call
            .arguments
            .get(CONTENT_ARGUMENT)
            .and_then(Value::as_str)?;
        let label_prefix = if hook_rewritten {
            format!("{REQUESTED_ADDITIONS_LABEL}\n\n")
        } else {
            String::new()
        };
        let budget = rcode_protocol::TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS
            .saturating_sub(label_prefix.chars().count());
        let diff = additions_only_diff_markdown(requested, budget)?;
        let markdown = format!("{label_prefix}{diff}");
        Some(ToolResultDisplay {
            segments: vec![ToolResultSegment {
                text: markdown,
                format: rcode_protocol::TextFormat::Markdown,
                max_lines: NonZeroU16::new(8),
            }],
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

impl WriteFileTool {
    async fn execute_with_presentation(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        mut arguments: Map<String, Value>,
        presentation: Option<ToolPresentationHandle>,
    ) -> CoreResult<String> {
        let call_id = arguments
            .remove(CALL_ID_ARGUMENT)
            .and_then(|value| value.as_str().map(str::to_owned))
            .unwrap_or_default();
        let description = take_file_description(&mut arguments)?;
        let path = string_argument(&arguments, PATH_ARGUMENT)?;
        let content = string_argument(&arguments, CONTENT_ARGUMENT)?;
        let create_parents = bool_argument(&arguments, CREATE_PARENTS_ARGUMENT)?;
        match parse_virtual_target(path) {
            Ok(None) => {}
            target => {
                virtual_output::mark_virtual_dispatch();
                if let Some(presentation) = &presentation {
                    let mut extra = Map::new();
                    extra.insert(
                        virtual_output::VIRTUAL_EXTRA.to_string(),
                        Value::Bool(true),
                    );
                    let _ = presentation.submit_extra(extra);
                }
                let result = match target {
                    Err(_) => Err(crate::virtual_access::malformed_target_error(scope, path)),
                    Ok(Some(_)) => write_virtual(
                        scope,
                        workspace_policy,
                        path,
                        content,
                        create_parents,
                        &call_id,
                        description.as_deref(),
                    )
                    .await,
                    Ok(None) => unreachable!(),
                };
                return virtual_result(path, result, workspace_policy.max_output_chars);
            }
        }

        let requested = Path::new(path);
        if requested.file_name().is_none() {
            return Err(policy::tool_error(
                "write path must include a file name",
            ));
        }
        // Authorization resolves symlinks, evaluates rules over requested and resolved paths,
        // enforces the narrowed ceiling, and completes any approval wait before any directory or
        // file effect.
        let authored_preview = FileApprovalPreviewSource::Write(content);
        let authorized = authorize(
            scope,
            workspace_policy,
            FileOperation::Write,
            requested,
            None,
            &call_id,
            description.as_deref(),
            authored_preview,
        )
        .await?;
        let target = authorized.resolved_path.clone();
        if tokio::fs::metadata(&target)
            .await
            .map(|metadata| metadata.is_dir())
            .unwrap_or(false)
        {
            return Err(policy::tool_error(format!(
                "write target '{}' is a directory",
                target.display()
            )));
        }
        let parent = target.parent().ok_or_else(|| {
            policy::tool_error("write path must include a file name")
        })?;

        // The commit guard serializes the final effect across write and edit; it is taken
        // only after authorization and approval have completed.
        let _guard = commit_guard().await;
        authorized.revalidate().await?;
        if create_parents {
            create_parent_directories(&target).await?;
        } else {
            let metadata = tokio::fs::symlink_metadata(parent)
                .await
                .map_err(|error| policy::io_error("inspect parent directory", parent, error))?;
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(policy::tool_error(format!(
                    "write parent '{}' is not a directory",
                    parent.display()
                )));
            }
        }
        // Revalidate after directory creation so a concurrent symlink swap in the new path
        // components rejects the write before any file is replaced.
        authorized.revalidate().await?;
        atomic_write(&target, content.as_bytes(), false).await?;
        super::record_visited_path(target.clone());
        Ok(format!(
            "wrote {} bytes to {}",
            content.len(),
            target.display()
        ))
    }
}

/// Maps a path-free checked terminal error onto the original requested target path.
///
/// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05
fn checked_route_error(
    chain: &crate::virtual_access::RouteChain,
    operation: &str,
    error: CoreError,
) -> CoreError {
    if matches!(error, CoreError::Cancelled) {
        return error;
    }
    policy::tool_error(format!(
        "{operation} '{}' failed: {error}",
        chain.display_path()
    ))
}

/// Reads a virtual route's final destination, preserving disk read output and binding credit to
/// the full ordered pinned chain plus final destination identity/version.
///
/// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, PROTO-ACC-25
#[allow(clippy::too_many_arguments)]
async fn read_virtual_route(
    scope: &Scope,
    workspace_policy: &WorkspacePolicy,
    path: &str,
    call_id: &str,
    description: Option<&str>,
    state: &EditState,
    mode: ConfigEditMode,
    credit_id: &str,
    selection: &ReadSelection,
    default_read_chars: usize,
) -> CoreResult<RouteReadSuccess> {
    let read_decision = artifact::current_read_enabled(scope);
    let chain = crate::virtual_access::authorize_read_route(
        scope,
        workspace_policy,
        FileOperation::Read,
        path,
        call_id,
        description,
        FileApprovalPreviewSource::Read(*selection, default_read_chars),
        read_decision,
    )
    .await?;
    if chain.virtual_target().is_some() {
        chain.revalidate()?;
        let Some(snapshot) = chain.read_final(scope).await? else {
            let message = if chain.forwarded() {
                format!("virtual file not found: {}", chain.display_path())
            } else {
                "virtual file not found".to_string()
            };
            return Err(policy::tool_error(message));
        };
        let cap = workspace_policy.max_output_chars;
        let artifact_provenance = if artifact::is_trusted_route(scope, &chain) {
            let final_id = chain
                .virtual_target()
                .map(|access| access.request.path.as_str())
                .unwrap_or("");
            Some(artifact::requested_provenance(
                chain.display_path(),
                snapshot.feedback.as_ref(),
                final_id,
            )?)
        } else {
            None
        };
        let feedback = match &artifact_provenance {
            Some(provenance) => Some(provenance.feedback()),
            None => snapshot.feedback,
        };
        if matches!(mode, ConfigEditMode::Hashline) {
            let selected = match &artifact_provenance {
                Some(_) => {
                    let (_, body) = omp_edit::text::strip_bom(&snapshot.text);
                    selection.select_exact(body, default_read_chars)?
                }
                None => hashline_selected(selection, &snapshot.text, default_read_chars),
            };
            let stats = hashline_stats(selection, &selected, default_read_chars);
            let (mut body, omission_hint, truncated) = state.render_routed_virtual_read(
                scope,
                &chain,
                snapshot.version.clone(),
                snapshot.text,
                credit_id,
                mode,
                selection,
                default_read_chars,
                cap,
            );
            if let Some(provenance) = &artifact_provenance {
                let prefix = provenance.prefix_line();
                if selection.is_explicit() {
                    let full = format!("{}{}", body, omission_hint.as_deref().unwrap_or(""));
                    let candidate = format!("{prefix}{full}");
                    if truncated
                        || !virtual_output::success_with_feedback_fits(
                            chain.display_path(),
                            &candidate,
                            feedback.as_ref(),
                            cap,
                        )
                    {
                        return Err(artifact::range_too_large_error());
                    }
                }
                body = format!("{prefix}{body}");
            }
            if chain.is_direct_mcp_detail() {
                if let Some(access) = chain.virtual_target() {
                    virtual_output::record_detail_candidate(
                        &access.request,
                        &snapshot.version,
                        &body,
                    );
                }
            }
            return Ok(RouteReadSuccess {
                output: Some(body),
                omission_hint,
                feedback,
                truncated,
                stats: Some(stats),
                file_len: None,
            });
        }
        if let Some(provenance) = &artifact_provenance {
            if selection.is_explicit() {
                let selected = selection.select_exact(&snapshot.text, default_read_chars)?;
                let returned_lines = if selection.has_line_bounds() {
                    selected.line_range_count
                } else {
                    count_source_lines(&selected.text)
                };
                let stats = ReadStats {
                    total_lines: selected.total_lines,
                    total_chars: selected.total_chars,
                    returned_lines,
                    selected: true,
                    default_read_chars,
                };
                let rendered = format!("{}{}", provenance.prefix_line(), selected.text);
                if !virtual_output::success_with_feedback_fits(
                    chain.display_path(),
                    &rendered,
                    feedback.as_ref(),
                    cap,
                ) {
                    return Err(artifact::range_too_large_error());
                }
                return Ok(RouteReadSuccess {
                    output: Some(rendered),
                    omission_hint: None,
                    feedback,
                    truncated: false,
                    stats: Some(stats),
                    file_len: None,
                });
            }
        }
        let prefix = artifact_provenance
            .as_ref()
            .map(artifact::ArtifactProvenance::prefix_line);
        let body_cap = match &prefix {
            Some(prefix) => cap.saturating_sub(prefix.chars().count()),
            None => cap,
        };
        let selected = scan_text_bounded(selection, &snapshot.text, body_cap, default_read_chars)?;
        let PlainRead {
            body,
            hint: omission_hint,
            stats,
            clipped,
        } = finish_plain_read(selection, selected, body_cap, default_read_chars);
        let body = match prefix {
            Some(prefix) => {
                let mut combined = String::with_capacity(prefix.len() + body.len());
                combined.push_str(&prefix);
                combined.push_str(&body);
                combined
            }
            None => body,
        };
        let (rendered, _, _) = state.render_routed_virtual_read(
            scope,
            &chain,
            snapshot.version.clone(),
            body,
            credit_id,
            mode,
            selection,
            default_read_chars,
            cap,
        );
        if chain.is_direct_mcp_detail() {
            if let Some(access) = chain.virtual_target() {
                virtual_output::record_detail_candidate(
                    &access.request,
                    &snapshot.version,
                    &rendered,
                );
            }
        }
        return Ok(RouteReadSuccess {
            output: Some(rendered),
            omission_hint,
            feedback,
            truncated: clipped,
            stats: Some(stats),
            file_len: None,
        });
    }
    let Some(disk) = chain.disk_target() else {
        return Err(policy::tool_error("resolved file target is unavailable"));
    };
    chain.revalidate()?;
    let cap = workspace_policy.max_output_chars;
    let hashline_mode = matches!(mode, ConfigEditMode::Hashline);
    if hashline_mode {
        let read = disk
            .authorization()
            .read_full_cancellable_checked()
            .await
            .map_err(|error| checked_route_error(&chain, "read", error))?;
        let checked_io::CheckedRead { target, bytes } = read;
        if is_routed_image(&bytes) {
            return routed_image_read(scope, &chain, selection, bytes);
        }
        let file_len = u64::try_from(bytes.len()).ok();
        let text = decode_text(bytes, usize::MAX)?;
        let selected = hashline_selected(selection, &text, default_read_chars);
        let stats = hashline_stats(selection, &selected, default_read_chars);
        let checked_io::CheckedTarget {
            path: checked_path,
            identity,
        } = target;
        let preimage = identity.encode().into_bytes();
        let (rendered, omission_hint, truncated) = state.render_routed_disk_read(
            scope,
            &chain,
            &checked_path,
            &preimage,
            text,
            credit_id,
            mode,
            selection,
            default_read_chars,
            cap,
        );
        return Ok(RouteReadSuccess {
            output: Some(rendered),
            omission_hint,
            feedback: None,
            truncated,
            stats: Some(stats),
            file_len,
        });
    }
    let initial_limit = cap
        .saturating_add(4)
        .max(12)
        .min(READ_IMAGE_MAX_BYTES);
    let initial = disk
        .authorization()
        .read_bounded_checked(initial_limit)
        .await
        .map_err(|error| checked_route_error(&chain, "read", error))?;
    let checked_io::BoundedRead {
        target,
        bytes,
        exceeded,
    } = initial;
    if is_routed_image(&bytes) {
        if selection.is_explicit() {
            return Err(checked_route_error(
                &chain,
                "read",
                policy::tool_error(READ_RANGE_IMAGE_ERROR),
            ));
        }
        let bytes = if !exceeded {
            bytes
        } else if initial_limit >= READ_IMAGE_MAX_BYTES {
            return Err(routed_image_too_large(&chain));
        } else {
            let full = disk
                .authorization()
                .read_bounded_checked(READ_IMAGE_MAX_BYTES)
                .await
                .map_err(|error| checked_route_error(&chain, "read", error))?;
            if full.exceeded {
                return Err(routed_image_too_large(&chain));
            }
            full.bytes
        };
        return routed_image_read(scope, &chain, selection, bytes);
    }
    let (target, bytes) = if exceeded {
        let full = disk
            .authorization()
            .read_full_cancellable_checked()
            .await
            .map_err(|error| checked_route_error(&chain, "read", error))?;
        (full.target, full.bytes)
    } else {
        (target, bytes)
    };
    let file_len = u64::try_from(bytes.len()).ok();
    let text = decode_text(bytes, usize::MAX)?;
    let selected = scan_text_bounded(selection, &text, cap, default_read_chars)?;
    let PlainRead {
        body,
        hint: omission_hint,
        stats,
        clipped,
    } = finish_plain_read(selection, selected, cap, default_read_chars);
    let checked_io::CheckedTarget {
        path: checked_path,
        identity,
    } = target;
    let preimage = identity.encode().into_bytes();
    let (rendered, _, _) = state.render_routed_disk_read(
        scope,
        &chain,
        &checked_path,
        &preimage,
        body,
        credit_id,
        mode,
        selection,
        default_read_chars,
        cap,
    );
    Ok(RouteReadSuccess {
        output: Some(rendered),
        omission_hint,
        feedback: None,
        truncated: clipped,
        stats: Some(stats),
        file_len,
    })
}

fn is_routed_image(bytes: &[u8]) -> bool {
    let head = &bytes[..bytes.len().min(16)];
    // PNG
    if head.starts_with(b"\x89PNG\r\n\x1a\n") {
        return true;
    }
    // JPEG
    if head.starts_with(b"\xff\xd8\xff") {
        return true;
    }
    // WebP
    if head.starts_with(b"RIFF") && head.get(8..12) == Some(b"WEBP") {
        return true;
    }
    // GIF87a / GIF89a
    if head.starts_with(b"GIF87a") || head.starts_with(b"GIF89a") {
        return true;
    }
    // BMP (14-byte file header with zero reserved bytes 6..10 and valid pixel offset)
    if head.len() >= 14
        && head.starts_with(b"BM")
        && head[6..10] == [0, 0, 0, 0]
        && u32::from_le_bytes(head[10..14].try_into().unwrap()) >= 14
    {
        return true;
    }
    // TIFF (classic little/big endian and BigTIFF)
    if head.starts_with(b"II\x2a\x00")
        || head.starts_with(b"MM\x00\x2a")
        || head.starts_with(b"II\x2b\x00")
        || head.starts_with(b"MM\x00\x2b")
    {
        return true;
    }
    // ICO (reserved=0, type=1, count>=1)
    if head.len() >= 6
        && head.starts_with(b"\x00\x00\x01\x00")
        && u16::from_le_bytes([head[4], head[5]]) >= 1
    {
        return true;
    }
    // QOI (14-byte header: "qoif", non-zero w/h, channels 3|4, colorspace 0|1)
    if head.len() >= 14
        && head.starts_with(b"qoif")
        && matches!(head[12], 3 | 4)
        && matches!(head[13], 0 | 1)
    {
        return true;
    }
    // Binary PNM (P4/P5/P6) and PAM (P7\n)
    if head.len() >= 3
        && head[0] == b'P'
        && matches!(head[1], b'4' | b'5' | b'6' | b'7')
        && matches!(head[2], b' ' | b'\t' | b'\r' | b'\n')
    {
        return true;
    }
    false
}

fn routed_image_too_large(chain: &crate::virtual_access::RouteChain) -> CoreError {
    policy::tool_error(format!(
        "image '{}' {READ_IMAGE_TOO_LARGE}",
        chain.display_path()
    ))
}

fn routed_image_read(
    scope: &Scope,
    chain: &crate::virtual_access::RouteChain,
    selection: &ReadSelection,
    bytes: Vec<u8>,
) -> CoreResult<RouteReadSuccess> {
    if selection.is_explicit() {
        return Err(checked_route_error(
            chain,
            "read",
            policy::tool_error(READ_RANGE_IMAGE_ERROR),
        ));
    }
    if bytes.len() > READ_IMAGE_MAX_BYTES {
        return Err(routed_image_too_large(chain));
    }
    rcode_protocol::attach_tool_images(
        scope,
        &[ImageInput::Bytes {
            mime_type: None,
            bytes: bytes.into(),
        }],
    )?;
    Ok(RouteReadSuccess {
        output: Some(format!("Image: {}", chain.display_path())),
        omission_hint: None,
        feedback: None,
        truncated: false,
        stats: None,
        file_len: None,
    })
}

/// Writes a virtual route's final destination, preserving CAS, metadata-only preimages and
/// content withholding for virtual endpoints and checked handle writes for disk endpoints.
///
/// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, PROTO-ACC-25
#[allow(clippy::too_many_arguments)]
async fn write_virtual(
    scope: &Scope,
    policy: &WorkspacePolicy,
    path: &str,
    content: &str,
    create_parents: bool,
    call_id: &str,
    description: Option<&str>,
) -> CoreResult<(Option<String>, Option<VirtualFileFeedback>)> {
    let chain = crate::virtual_access::authorize_route(
        scope,
        policy,
        FileOperation::Write,
        path,
        call_id,
        description,
        FileApprovalPreviewSource::Write(content),
    )
    .await?;
    if chain.virtual_target().is_some() {
        chain.revalidate()?;
        let snapshot = chain.read_final(scope).await?;
        let expected = match snapshot {
            Some(snapshot) => VirtualFileExpected::Version(snapshot.version),
            None => VirtualFileExpected::Missing,
        };
        chain.revalidate()?;
        let committed = chain
            .commit_final(
                scope,
                VirtualFileCommit {
                    expected,
                    change: VirtualFileChange::Put {
                        text: content.to_string(),
                    },
                },
            )
            .await?;
        let output = if committed.content_withheld {
            None
        } else {
            let persisted_len = committed.actual_text.as_deref().unwrap_or(content).len();
            Some(format!(
                "wrote {persisted_len} bytes to {}",
                chain.display_path()
            ))
        };
        return Ok((output, committed.feedback));
    }
    let Some(disk) = chain.disk_target() else {
        return Err(policy::tool_error("resolved file target is unavailable"));
    };
    chain.revalidate()?;
    let _guard = commit_guard().await;
    chain.revalidate()?;
    disk.authorization()
        .write_checked(
            content.as_bytes(),
            create_parents,
            checked_io::PreimageExpectation::Any,
        )
        .await
        .map_err(|error| checked_route_error(&chain, "write", error))?;
    Ok((
        Some(format!(
            "wrote {} bytes to {}",
            content.len(),
            chain.display_path()
        )),
        None,
    ))
}

fn virtual_result(
    path: &str,
    result: CoreResult<(Option<String>, Option<VirtualFileFeedback>)>,
    cap: usize,
) -> CoreResult<String> {
    let (status, output, error, feedback) = match result {
        Err(CoreError::Cancelled) => return Err(CoreError::Cancelled),
        Err(error @ CoreError::ServiceMissing(_)) => return Err(error),
        Ok((output, feedback)) => ("success", output, None, feedback),
        Err(error) => ("failure", None, Some(error.to_string()), None),
    };
    Ok(virtual_output::envelope(vec![TargetResult {
        path: path.to_string(),
        status: status.to_string(),
        output,
        error,
        truncated: false,
        feedback: None,
    }.with_feedback(feedback)], cap))
}

/// Creates the missing parent directories of a canonical actual target one component at a time,
/// rejecting a symlink or non-directory at any existing/racy component.
///
/// Spec: TOOL-API-04, TOOL-ACC-03
async fn create_parent_directories(target: &Path) -> CoreResult<()> {
    let parent = target.parent().ok_or_else(|| {
        policy::tool_error(format!(
            "write target '{}' must include a parent directory",
            target.display()
        ))
    })?;
    let mut missing: Vec<&Path> = Vec::new();
    let mut current = parent;
    loop {
        match tokio::fs::symlink_metadata(current).await {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    return Err(policy::tool_error(format!(
                        "write target parent '{}' is not a directory",
                        current.display()
                    )));
                }
                break;
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                missing.push(current);
                match current.parent() {
                    Some(next) if !next.as_os_str().is_empty() => current = next,
                    _ => {
                        return Err(policy::io_error(
                            "resolve parent directory",
                            current,
                            error,
                        ))
                    }
                }
            }
            Err(error) => {
                return Err(policy::io_error("inspect parent directory", current, error));
            }
        }
    }
    for directory in missing.into_iter().rev() {
        match tokio::fs::create_dir(directory).await {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                let metadata = tokio::fs::symlink_metadata(directory)
                    .await
                    .map_err(|error| {
                        policy::io_error("inspect parent directory", directory, error)
                    })?;
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    return Err(policy::tool_error(format!(
                        "write target parent '{}' is not a directory",
                        directory.display()
                    )));
                }
            }
            Err(error) => {
                return Err(policy::io_error("create parent directory", directory, error));
            }
        }
    }
    Ok(())
}

/// Atomically writes bytes to `target` through a unique temporary file in the same parent
/// directory. The caller must already be authorized for `target` and may hold [`commit_guard`]
/// while rechecking pre-images and calling this writer.
///
/// Spec: TOOL-API-04, TOOL-ACC-03
pub(crate) async fn atomic_write(
    target: &Path,
    contents: &[u8],
    create_parents: bool,
) -> CoreResult<()> {
    if target.file_name().is_none() {
        return Err(policy::tool_error(format!(
            "write target '{}' must include a file name",
            target.display()
        )));
    }
    let parent = target.parent().ok_or_else(|| {
        policy::tool_error(format!(
            "write target '{}' must include a parent directory",
            target.display()
        ))
    })?;
    if create_parents {
        create_parent_directories(target).await?;
    }
    let metadata = tokio::fs::symlink_metadata(parent)
        .await
        .map_err(|error| policy::io_error("inspect parent directory", parent, error))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(policy::tool_error(format!(
            "write target parent '{}' is not a directory",
            parent.display()
        )));
    }
    atomic_write_in_directory(parent, target, contents).await
}

async fn atomic_write_in_directory(
    parent: &Path,
    target: &Path,
    contents: &[u8],
) -> CoreResult<()> {
    let mut attempt = 0_u32;
    loop {
        let sequence = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let temporary_name = format!(".rcode-{}-{sequence}.tmp", std::process::id());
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
    tokio::fs::rename(from, to).await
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
