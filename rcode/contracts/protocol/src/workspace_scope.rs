//! Shared Workspace Scope lookup contract (`PROTO-API-06`, `AGT-API-03`, `CTR-API-02`).

use crate::SessionId;
use rcode_core::{Scope, ScopeId};

/// Trusted, synchronous, zero-I/O resolution of the runtime-owned shared Workspace Scope.
///
/// One canonical `Arc<dyn WorkspaceScopes>` is registered by `agent_runtime` on root `Services`
/// via `Scope::register_service::<dyn WorkspaceScopes>` and resolved by consumers through
/// `Scope::service::<dyn WorkspaceScopes>()` on root or descendant scopes. A `None` lookup for a
/// workspace-targeted operation never downgrades to root/global publication.
///
/// Spec: PROTO-API-06, PROTO-ACC-31, CTR-API-02
pub trait WorkspaceScopes: Send + Sync {
    /// Returns the active Workspace Scope only for the exact live Session incarnation whose
    /// current Session `Scope` id equals `session_scope` and whose canonical directory is bound.
    fn workspace_for_session(
        &self,
        session_id: &SessionId,
        session_scope: ScopeId,
    ) -> Option<Scope>;

    /// Exact, case-sensitive lookup of an already-canonical directory string among currently
    /// bound live Workspace Scopes; performs zero canonicalization or I/O.
    fn workspace_for_directory(&self, canonical_cwd: &str) -> Option<Scope>;
}
