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
    let base = match policy.base_directory.as_deref() {
        Some(base) => std::borrow::Cow::Borrowed(base),
        None => std::borrow::Cow::Owned(std::env::current_dir().map_err(|error| {
            tool_error(format!(
                "workspace policy violation: cannot capture the working directory: {error}"
            ))
        })?),
    };

    let mut parent: Option<PathBuf> = None;
    for boundary in policy.ancestor_roots.iter() {
        let canonical = canonicalize_boundary(boundary, base.as_ref()).await?;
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

    let root = canonicalize_boundary(&policy.workspace_root, base.as_ref()).await?;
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
    let resolved: std::borrow::Cow<'_, Path> = if boundary.is_absolute() {
        std::borrow::Cow::Borrowed(boundary)
    } else {
        #[cfg(windows)]
        {
            match anchor_drive_relative_boundary(boundary, base)? {
                Some(anchored) => std::borrow::Cow::Owned(anchored),
                None => std::borrow::Cow::Owned(base.join(boundary)),
            }
        }
        #[cfg(not(windows))]
        {
            std::borrow::Cow::Owned(base.join(boundary))
        }
    };
    tokio::fs::canonicalize(resolved.as_ref()).await.map_err(|error| {
        tool_error(format!(
            "workspace policy violation: cannot resolve workspace boundary '{}': {error}",
            boundary.display()
        ))
    })
}

#[cfg(windows)]
fn anchor_drive_relative_boundary(
    boundary: &Path,
    base: &Path,
) -> CoreResult<Option<PathBuf>> {
    use std::path::{Component, Prefix};

    let mut components = boundary.components();
    let Some(Component::Prefix(prefix)) = components.next() else {
        return Ok(None);
    };
    let boundary_drive = match prefix.kind() {
        Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => drive,
        _ => return Ok(None),
    };

    let base_drive = match base.components().next() {
        Some(Component::Prefix(prefix)) if base.is_absolute() => match prefix.kind() {
            Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => Some(drive),
            _ => None,
        },
        _ => None,
    }
    .ok_or_else(|| {
        tool_error(format!(
            "workspace policy violation: cannot anchor drive-relative boundary '{}' to a base without an absolute drive",
            boundary.display()
        ))
    })?;
    if !boundary_drive.eq_ignore_ascii_case(&base_drive) {
        return Err(tool_error(format!(
            "workspace policy violation: drive-relative boundary '{}' does not match base '{}'",
            boundary.display(),
            base.display()
        )));
    }

    let mut anchored = base.to_path_buf();
    for component in components {
        if matches!(component, Component::Prefix(_) | Component::RootDir) {
            return Err(tool_error(format!(
                "workspace policy violation: drive-relative boundary '{}' contains an unexpected root",
                boundary.display()
            )));
        }
        anchored.push(component.as_os_str());
    }
    Ok(Some(anchored))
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
