//! Canonical workspace-boundary enforcement shared by the executor and every built-in tool.
//!
//! The trusted native-writer model only guarantees containment against mistaken or
//! path-traversal-prone callers; it is not an adversarial sandbox for in-process native code and
//! cannot close TOCTOU windows between these checks and the filesystem operation that follows.
//!
//! Spec: TOOL-API-03, TOOL-API-04, TOOL-ACC-03

use rcode_core::{CoreError, CoreResult};
use rcode_protocol::WorkspacePolicy;
use std::path::{Path, PathBuf};

pub(crate) const EXTENSION: &str = "rcode-tool-runtime";

/// Canonical boundaries resolved for one tool operation.
pub(crate) struct Boundaries {
    /// Canonical effective workspace root.
    pub(crate) workspace_root: PathBuf,
}

/// Builds a policy/tool error that surfaces as `ToolCallResult { is_error: true, .. }`.
///
/// Spec: TOOL-API-03
pub(crate) fn tool_error(message: impl Into<String>) -> CoreError {
    CoreError::External { extension: EXTENSION.to_string(), message: message.into() }
}

/// Wraps an I/O error with the operation and path that produced it.
///
/// Spec: TOOL-API-04
pub(crate) fn io_error(operation: &str, path: &Path, source: std::io::Error) -> CoreError {
    CoreError::Io(std::io::Error::new(
        source.kind(),
        format!("{operation} '{}' failed: {source}", path.display()),
    ))
}

/// Resolves and canonicalizes the full ancestry chain plus the effective workspace root.
///
/// One working-directory base is captured for the operation so every relative boundary resolves
/// against the same snapshot. Each consecutive canonical child MUST stay inside its canonical
/// parent; unresolvable boundaries fail closed.
///
/// Spec: TOOL-API-03, TOOL-API-04, TOOL-ACC-03
pub(crate) async fn resolve_boundaries(policy: &WorkspacePolicy) -> CoreResult<Boundaries> {
    let base = std::env::current_dir().map_err(|error| {
        tool_error(format!(
            "workspace policy violation: cannot capture the working directory: {error}"
        ))
    })?;

    let mut parent: Option<PathBuf> = None;
    for boundary in policy.ancestor_roots.iter() {
        let canonical = canonicalize_boundary(boundary, &base).await?;
        if let Some(parent) = &parent {
            if !canonical.starts_with(parent.as_path()) {
                return Err(escape_error(
                    "ancestor boundary",
                    boundary,
                    &canonical,
                    parent.as_path(),
                ));
            }
        }
        parent = Some(canonical);
    }

    let root = canonicalize_boundary(&policy.workspace_root, &base).await?;
    if let Some(parent) = &parent {
        if !root.starts_with(parent.as_path()) {
            return Err(escape_error(
                "workspace root",
                &policy.workspace_root,
                &root,
                parent.as_path(),
            ));
        }
    }

    Ok(Boundaries { workspace_root: root })
}

async fn canonicalize_boundary(boundary: &Path, base: &Path) -> CoreResult<PathBuf> {
    let joined;
    let resolved = if boundary.is_absolute() {
        boundary
    } else {
        joined = base.join(boundary);
        joined.as_path()
    };
    tokio::fs::canonicalize(resolved).await.map_err(|error| {
        tool_error(format!(
            "workspace policy violation: cannot resolve workspace boundary '{}': {error}",
            boundary.display()
        ))
    })
}

fn escape_error(
    what: &str,
    boundary: &Path,
    canonical: &Path,
    canonical_parent: &Path,
) -> CoreError {
    tool_error(format!(
        "workspace policy violation: {what} '{}' resolves to '{}' outside its canonical parent '{}'",
        boundary.display(),
        canonical.display(),
        canonical_parent.display()
    ))
}

/// Resolves a tool argument path; relative targets are anchored at the canonical workspace root.
///
/// Spec: TOOL-API-04, TOOL-ACC-03
pub(crate) fn resolve_target(boundaries: &Boundaries, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        boundaries.workspace_root.join(path)
    }
}

/// Rejects a resolved target outside the canonical effective workspace root.
///
/// Spec: TOOL-API-04, TOOL-ACC-03
pub(crate) fn ensure_within(
    boundaries: &Boundaries,
    candidate: &Path,
    operation: &str,
) -> CoreResult<()> {
    if candidate.starts_with(boundaries.workspace_root.as_path()) {
        return Ok(());
    }
    Err(tool_error(format!(
        "workspace policy violation: {operation} target '{}' is outside the workspace root '{}'",
        candidate.display(),
        boundaries.workspace_root.display()
    )))
}
