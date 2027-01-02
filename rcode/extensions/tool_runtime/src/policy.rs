//! Canonical workspace-boundary enforcement shared by the executor and every built-in tool.
//!
//! The trusted native-writer model only guarantees containment against mistaken or
//! path-traversal-prone callers; it is not an adversarial sandbox for in-process native code and
//! cannot close TOCTOU windows between these checks and the filesystem operation that follows.
//!
//! Spec: TOOL-API-03, TOOL-API-04, TOOL-ACC-03

use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{FileAction, FileOperation, WorkspacePolicy};
use std::path::{Component, Path, PathBuf};

pub(crate) const EXTENSION: &str = "rcode-tool-runtime";

/// Canonical boundaries resolved for one tool operation.
pub(crate) struct Boundaries {
    /// Captured working-directory base used to resolve relative boundaries.
    pub(crate) base_directory: PathBuf,
    /// Canonical strict ancestor roots, root-first.
    pub(crate) ancestor_roots: Vec<PathBuf>,
    /// Canonical effective workspace root.
    pub(crate) workspace_root: PathBuf,
    /// Normalized lexically anchored effective workspace root before symlink resolution, so an
    /// authored path through a legitimate workspace-root symlink still counts as inside.
    pub(crate) lexical_workspace_root: PathBuf,
}

impl Boundaries {
    /// Root of the original policy that child narrowing must not shift; relative file rules
    /// anchor here even when the effective workspace is narrower.
    ///
    /// Spec: TOOL-API-02, TOOL-API-04, TOOL-ACC-03
    pub(crate) fn original_policy_root(&self) -> &Path {
        self.ancestor_roots
            .first()
            .map(PathBuf::as_path)
            .unwrap_or(self.workspace_root.as_path())
    }

    /// Whether the trusted narrowing chain records any strict ancestor.
    ///
    /// Strictness is derived from the chain itself, not canonical path inequality: a lexically
    /// narrowed child whose symlink alias canonicalizes to the original root is still a hard
    /// ceiling that approval cannot override.
    ///
    /// Spec: TOOL-API-04, TOOL-ACC-03
    pub(crate) fn is_strictly_narrowed(&self) -> bool {
        !self.ancestor_roots.is_empty()
    }

    /// Whether a normalized absolute path is inside the effective workspace root, accepting
    /// either its canonical spelling or its lexically anchored symlink spelling.
    ///
    /// Spec: TOOL-API-04, TOOL-ACC-03
    pub(crate) fn contains_effective(&self, candidate: &Path) -> bool {
        candidate.starts_with(self.workspace_root.as_path())
            || candidate.starts_with(self.lexical_workspace_root.as_path())
    }
}

/// Decision for one file operation after applying rules, defaults, and the narrowed ceiling.
///
/// Spec: TOOL-API-02, TOOL-API-04, TOOL-ACC-03
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FilePolicyDecision {
    Allow,
    Ask,
    DenyRule,
    DenyCeiling,
}

impl FilePolicyDecision {
    /// Strictest decision wins: hard ceiling, then explicit rule denial, then ask, then allow.
    pub(crate) fn combine(self, other: Self) -> Self {
        fn rank(decision: FilePolicyDecision) -> u8 {
            match decision {
                FilePolicyDecision::DenyCeiling => 3,
                FilePolicyDecision::DenyRule => 2,
                FilePolicyDecision::Ask => 1,
                FilePolicyDecision::Allow => 0,
            }
        }
        if rank(other) > rank(self) {
            other
        } else {
            self
        }
    }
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
pub(crate) fn process_home_dir() -> Option<PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";

    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// One working-directory base is captured for the operation so every relative boundary resolves
/// against the same snapshot. Each consecutive canonical child MUST stay inside its canonical
/// parent; unresolvable boundaries fail closed.
///
/// Spec: TOOL-API-03, TOOL-API-04, TOOL-ACC-03, CTR-INV-18
pub(crate) async fn resolve_boundaries(policy: &WorkspacePolicy) -> CoreResult<Boundaries> {
    let home = process_home_dir();
    let base = match policy.base_directory.as_deref() {
        Some(base) => rcode_protocol::expand_tilde(base, home.as_deref())
            .map_err(|error| tool_error(error.to_string()))?,
        None => std::env::current_dir().map_err(|error| {
            tool_error(format!(
                "workspace policy violation: cannot capture the working directory: {error}"
            ))
        })?,
    };
    resolve_boundaries_from(policy, &base).await
}

/// Resolves the ancestry chain against one already-captured base directory.
///
/// Spec: TOOL-API-03, TOOL-API-04, TOOL-ACC-03
pub(crate) async fn resolve_boundaries_from(
    policy: &WorkspacePolicy,
    base: &Path,
) -> CoreResult<Boundaries> {
    let mut parent: Option<PathBuf> = None;
    let mut ancestor_roots = Vec::with_capacity(policy.ancestor_roots.len());
    for boundary in policy.ancestor_roots.iter() {
        let canonical = canonicalize_boundary(boundary, base).await?;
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
        ancestor_roots.push(canonical.clone());
        parent = Some(canonical);
    }

    let root = canonicalize_boundary(&policy.workspace_root, base).await?;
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
    let lexical_workspace_root = lexical_boundary(&policy.workspace_root, base);

    Ok(Boundaries {
        base_directory: base.to_path_buf(),
        ancestor_roots,
        workspace_root: root,
        lexical_workspace_root,
    })
}

fn lexical_boundary(boundary: &Path, base: &Path) -> PathBuf {
    let home = process_home_dir();
    let expanded = rcode_protocol::expand_tilde(boundary, home.as_deref())
        .unwrap_or_else(|_| boundary.to_path_buf());
    let resolved = if expanded.is_absolute() {
        expanded
    } else {
        base.join(expanded)
    };
    normalize_lexical(&resolved)
}

async fn canonicalize_boundary(boundary: &Path, base: &Path) -> CoreResult<PathBuf> {
    let home = process_home_dir();
    let expanded = rcode_protocol::expand_tilde(boundary, home.as_deref())
        .map_err(|error| tool_error(error.to_string()))?;
    let resolved: std::borrow::Cow<'_, Path> = if expanded.is_absolute() {
        std::borrow::Cow::Owned(expanded)
    } else {
        #[cfg(windows)]
        {
            match anchor_drive_relative_boundary(&expanded, base)? {
                Some(anchored) => std::borrow::Cow::Owned(anchored),
                None => std::borrow::Cow::Owned(base.join(&expanded)),
            }
        }
        #[cfg(not(windows))]
        {
            std::borrow::Cow::Owned(base.join(&expanded))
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

/// Resolves a tool argument path; leading `~` expands against the user home directory (`CTR-INV-18`),
/// and relative targets are anchored at the canonical workspace root.
///
/// Spec: TOOL-API-04, TOOL-ACC-03, CTR-INV-18
pub(crate) fn resolve_target(boundaries: &Boundaries, path: &Path) -> CoreResult<PathBuf> {
    let home = process_home_dir();
    let expanded = rcode_protocol::expand_tilde(path, home.as_deref())
        .map_err(|error| tool_error(error.to_string()))?;
    Ok(if expanded.is_absolute() {
        expanded
    } else {
        boundaries.workspace_root.join(expanded)
    })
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

/// Lexically normalizes a path (`.` removal and `..` folding) without touching the filesystem.
///
/// `..` components saturate at a path root; for relative paths that begin with `..` the leading
/// parents are preserved. Repeated separators and `.` disappear so rules compare component-wise.
///
/// Spec: TOOL-API-02, TOOL-API-04
pub(crate) fn normalize_lexical(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => match normalized.components().next_back() {
                Some(Component::Normal(_)) => {
                    normalized.pop();
                }
                Some(Component::RootDir) | Some(Component::Prefix(_)) => {}
                _ => normalized.push(Component::ParentDir.as_os_str()),
            },
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

/// Evaluates the file policy for one requested/resolved path pair.
///
/// Both the normalized requested path and the symlink-resolved path are checked; explicit denial
/// on either wins over ask, and ask wins over allow. A genuinely narrowed child workspace root is
/// a hard ceiling that rules and approval cannot override.
///
/// Spec: TOOL-API-02, TOOL-API-04, TOOL-ACC-03
pub(crate) fn evaluate_file_path(
    boundaries: &Boundaries,
    policy: &WorkspacePolicy,
    action: FileOperation,
    requested: &Path,
    resolved: &Path,
) -> FilePolicyDecision {
    if boundaries.is_strictly_narrowed()
        && (!boundaries.contains_effective(requested)
            || !boundaries.contains_effective(resolved))
    {
        return FilePolicyDecision::DenyCeiling;
    }

    let mut decision = FilePolicyDecision::Allow;
    for candidate in [requested, resolved] {
        let candidate_decision =
            match matching_rule_action(policy, boundaries, action, candidate) {
                Some(FileAction::Allow) => FilePolicyDecision::Allow,
                Some(FileAction::Deny) => FilePolicyDecision::DenyRule,
                Some(FileAction::Ask) => FilePolicyDecision::Ask,
                None => {
                    if boundaries.contains_effective(candidate) {
                        FilePolicyDecision::Allow
                    } else {
                        FilePolicyDecision::Ask
                    }
                }
            };
        decision = decision.combine(candidate_decision);
    }
    decision
}

fn matching_rule_action(
    policy: &WorkspacePolicy,
    boundaries: &Boundaries,
    action: FileOperation,
    candidate: &Path,
) -> Option<FileAction> {
    let original_root = boundaries.original_policy_root();
    for rule in &policy.files.rules {
        if rule.path.as_os_str().is_empty() {
            continue;
        }
        if let Some(rule_operation) = rule.operation {
            if rule_operation != action {
                continue;
            }
        }
        let rule_path = if rule.path.is_absolute() {
            normalize_lexical(&rule.path)
        } else {
            normalize_lexical(&original_root.join(&rule.path))
        };
        let matches = if rule.recursive {
            candidate.starts_with(rule_path.as_path())
        } else {
            candidate == rule_path.as_path()
        };
        if matches {
            return Some(rule.action);
        }
    }
    None
}
