//! Trusted Session workspace identity resolution for `/config` (`CCM-API-01`, `CCM-API-03`).

use rcode_core::Scope;
use rcode_protocol::{SessionController, SessionId, SessionStore, WorkspaceScopes};
use std::path::PathBuf;

/// Resolves one Session's exact canonical persisted directory from the read-only store.
pub(crate) async fn canonical_session_cwd(
    scope: &Scope,
    session_id: &SessionId,
) -> Option<PathBuf> {
    let store = scope.service::<dyn SessionStore>()?;
    let meta = store.load_session(session_id).await.ok()?;
    if &meta.session_id != session_id {
        return None;
    }
    let directory = meta.directory?;
    let canonical = std::fs::canonicalize(&directory).ok()?;
    (canonical == directory).then_some(canonical)
}

/// Resolves an attached live Session's canonical cwd only while its exact incarnation and
/// directory share one active Workspace Scope (never a same-directory non-live sibling).
pub(crate) async fn active_workspace_cwd(
    scope: &Scope,
    session_id: Option<&SessionId>,
) -> Option<PathBuf> {
    let session_id = session_id?;
    let cwd = canonical_session_cwd(scope, session_id).await?;
    let controller = scope.service::<dyn SessionController>()?;
    let live = controller.read_live_session_status(session_id, false).await.ok()??;
    let workspaces = scope.service::<dyn WorkspaceScopes>()?;
    let live_ws = workspaces.workspace_for_session(session_id, live.scope_id)?;
    let dir_ws = workspaces.workspace_for_directory(cwd.to_str()?)?;
    (live_ws.id() == dir_ws.id()).then_some(cwd)
}
