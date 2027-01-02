//! CLI-local `/workspace mv` and `/session mv` admission and delegation (`CLI-API-03`).

use super::{command_argument, LineOutcome, Ui};
use rcode_core::CoreResult;
use rcode_protocol::{CommandInvocation, OperationContext, SessionId, WorkspaceMoves};
use std::path::{Component, Path, PathBuf};

pub(super) const MOVE_DURABILITY_WARNING: &str =
    "warning: the move is already committed, but the required post-commit directory sync failed; power loss may lose the persisted move — do not retry";

pub(super) const MOVE_SERVICE_UNAVAILABLE: &str =
    "move unavailable: WorkspaceMoves service is not registered";

enum PendingMove {
    Workspace { from: PathBuf, to: PathBuf },
    Session { session_id: SessionId, to: PathBuf },
}

impl Ui {
    pub(super) async fn dispatch_workspace_move(
        &mut self,
        invocation: &CommandInvocation,
    ) -> CoreResult<LineOutcome> {
        let from = command_argument(invocation, "from").unwrap_or_default();
        let to = command_argument(invocation, "to").unwrap_or_default();
        let cwd = match std::env::current_dir() {
            Ok(cwd) => cwd,
            Err(error) => {
                return self
                    .reject_move(format!("move path resolution failed: {error}"))
                    .await;
            }
        };
        let from = match resolve_source_path(&cwd, from) {
            Ok(from) => from,
            Err(message) => return self.reject_move(message).await,
        };
        let to = match resolve_destination_path(&cwd, to) {
            Ok(to) => to,
            Err(message) => return self.reject_move(message).await,
        };
        self.run_move(PendingMove::Workspace { from, to }).await
    }

    pub(super) async fn dispatch_session_move(
        &mut self,
        invocation: &CommandInvocation,
    ) -> CoreResult<LineOutcome> {
        let raw_session_id = command_argument(invocation, "session_id").unwrap_or_default();
        if raw_session_id.is_empty() {
            return self
                .reject_move("session move requires an exact session ID".to_string())
                .await;
        }
        let to = command_argument(invocation, "to").unwrap_or_default();
        let cwd = match std::env::current_dir() {
            Ok(cwd) => cwd,
            Err(error) => {
                return self
                    .reject_move(format!("move path resolution failed: {error}"))
                    .await;
            }
        };
        let to = match resolve_destination_path(&cwd, to) {
            Ok(to) => to,
            Err(message) => return self.reject_move(message).await,
        };
        self.run_move(PendingMove::Session {
            session_id: SessionId::new(raw_session_id),
            to,
        })
        .await
    }

    async fn reject_move(&mut self, message: String) -> CoreResult<LineOutcome> {
        self.surface.write_private(&message).await?;
        self.finish_command().await?;
        Ok(LineOutcome::Continue)
    }

    async fn run_move(&mut self, pending: PendingMove) -> CoreResult<LineOutcome> {
        let Some(moves) = self.scope.service::<dyn WorkspaceMoves>() else {
            return self.reject_move(MOVE_SERVICE_UNAVAILABLE.to_string()).await;
        };
        let Some(permit) = self.control.try_admit() else {
            self.finish_command().await?;
            return Ok(LineOutcome::Continue);
        };
        let operation_id = self.issue_operation_id()?;
        let operation =
            OperationContext::new(operation_id.clone()).with_source(self.operation_source);
        self.active_operations.insert(operation_id.clone());

        let feedback = match pending {
            PendingMove::Workspace { from, to } => {
                match self
                    .await_with_events(moves.move_workspace(operation, &from, &to))
                    .await
                {
                    Ok(Ok(result)) if result.outcome.durability_warning => {
                        Some(MOVE_DURABILITY_WARNING.to_string())
                    }
                    Ok(Ok(_)) => None,
                    Ok(Err(error)) | Err(error) => Some(error.to_string()),
                }
            }
            PendingMove::Session { session_id, to } => {
                match self
                    .await_with_events(moves.move_session(operation, &session_id, &to))
                    .await
                {
                    Ok(Ok(result)) if result.outcome.durability_warning => {
                        Some(MOVE_DURABILITY_WARNING.to_string())
                    }
                    Ok(Ok(_)) => None,
                    Ok(Err(error)) | Err(error) => Some(error.to_string()),
                }
            }
        };

        self.active_operations.remove(&operation_id);
        drop(permit);
        if let Some(message) = feedback {
            self.surface.write_private(&message).await?;
        }
        self.finish_command().await?;
        Ok(LineOutcome::Continue)
    }
}

/// Resolves an existing source by canonicalizing it, or an absent source lexically from `cwd`.
pub(super) fn resolve_source_path(cwd: &Path, raw: &str) -> Result<PathBuf, String> {
    let candidate = candidate_path(cwd, raw, "source")?;
    match std::fs::canonicalize(&candidate) {
        Ok(path) => Ok(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Ok(lexical_normalize(&candidate))
        }
        Err(error) => Err(format!("cannot resolve source path '{raw}': {error}")),
    }
}

/// Resolves `<to>` to an existing canonical directory.
pub(super) fn resolve_destination_path(cwd: &Path, raw: &str) -> Result<PathBuf, String> {
    let candidate = candidate_path(cwd, raw, "destination")?;
    let canonical = std::fs::canonicalize(&candidate).map_err(|error| {
        format!("destination must be an existing directory ('{raw}'): {error}")
    })?;
    let metadata = std::fs::metadata(&canonical).map_err(|error| {
        format!("cannot inspect destination directory ('{raw}'): {error}")
    })?;
    if !metadata.is_dir() {
        return Err(format!("destination is not a directory: '{raw}'"));
    }
    Ok(canonical)
}

fn process_home_dir() -> Option<PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";

    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

fn candidate_path(cwd: &Path, raw: &str, label: &str) -> Result<PathBuf, String> {
    if raw.is_empty() {
        return Err(format!("{label} path must not be empty"));
    }
    let home = process_home_dir();
    let path = rcode_protocol::expand_tilde_str(raw, home.as_deref())
        .map_err(|error| format!("cannot resolve {label} path '{raw}': {error}"))?;
    Ok(if path.is_absolute() {
        path
    } else {
        cwd.join(path)
    })
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            Component::Normal(segment) => normalized.push(segment),
        }
    }
    normalized
}
