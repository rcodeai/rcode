//! Runtime-owned shared Workspace Scope registry (`AGT-API-03`, `PROTO-API-06`).

use crate::util::lock_or_recover;
use rcode_core::{Scope, ScopeId};
use rcode_protocol::{SessionId, WorkspaceScopes};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

struct WorkspaceEntry {
    scope: Scope,
    members: HashMap<SessionId, ScopeId>,
}

#[derive(Default)]
struct WorkspaceScopeTable {
    entries: HashMap<String, WorkspaceEntry>,
    /// Live Session membership index: `session_id -> (canonical_cwd, session_scope_id)`.
    sessions: HashMap<SessionId, (String, ScopeId)>,
}

/// Single mutex-linearized owner of all shared Workspace Scopes for one runtime root.
///
/// A Workspace Scope is forked directly from root, is a sibling of every Session Scope, and
/// exists in `entries` iff its `members` map is non-empty. All map mutation and lookup linearize
/// under `table`; no `.await`, I/O, store access, or bus publish runs while holding the lock.
pub(crate) struct WorkspaceScopeRegistry {
    root: Scope,
    table: Mutex<WorkspaceScopeTable>,
}

impl WorkspaceScopeRegistry {
    pub(crate) fn new(root: Scope) -> Arc<Self> {
        Arc::new(Self {
            root,
            table: Mutex::new(WorkspaceScopeTable::default()),
        })
    }

    /// Binds one live Session incarnation to its exact canonical directory's Workspace Scope.
    ///
    /// Returns a non-`Clone` RAII membership token owned by the private `SessionHandle`. A
    /// `directory` of `None` binds nothing and returns `None`.
    pub(crate) fn bind(
        self: &Arc<Self>,
        session_id: &SessionId,
        session_scope_id: ScopeId,
        directory: Option<&Path>,
    ) -> Option<WorkspaceMembership> {
        let canonical_cwd = directory?.to_str()?.to_string();
        let mut table = lock_or_recover(&self.table);
        if let Some((old_dir, old_scope)) = table.sessions.get(session_id).cloned() {
            if old_dir != canonical_cwd {
                Self::remove_member_locked(&mut table, &old_dir, session_id, old_scope);
            }
        }
        let entry = table
            .entries
            .entry(canonical_cwd.clone())
            .or_insert_with(|| WorkspaceEntry {
                scope: self.root.fork(),
                members: HashMap::new(),
            });
        entry.members.insert(session_id.clone(), session_scope_id);
        table.sessions.insert(
            session_id.clone(),
            (canonical_cwd.clone(), session_scope_id),
        );
        Some(WorkspaceMembership {
            registry: Arc::clone(self),
            canonical_cwd,
            session_id: session_id.clone(),
            session_scope_id,
            released: false,
        })
    }

    /// Releases exactly the membership matching all three recorded identities, retiring the
    /// Workspace Scope on last release. A stale token never removes a newer incarnation.
    fn release(&self, canonical_cwd: &str, session_id: &SessionId, session_scope_id: ScopeId) {
        let mut table = lock_or_recover(&self.table);
        Self::remove_member_locked(&mut table, canonical_cwd, session_id, session_scope_id);
    }

    fn remove_member_locked(
        table: &mut WorkspaceScopeTable,
        canonical_cwd: &str,
        session_id: &SessionId,
        session_scope_id: ScopeId,
    ) {
        let indexed_matches = table
            .sessions
            .get(session_id)
            .is_some_and(|(dir, scope_id)| dir == canonical_cwd && *scope_id == session_scope_id);
        if indexed_matches {
            table.sessions.remove(session_id);
        }
        let remove_entry = {
            let Some(entry) = table.entries.get_mut(canonical_cwd) else {
                return;
            };
            if entry.members.get(session_id) != Some(&session_scope_id) {
                return;
            }
            entry.members.remove(session_id);
            entry.members.is_empty()
        };
        if remove_entry {
            if let Some(retired) = table.entries.remove(canonical_cwd) {
                retired.scope.cancel();
            }
        }
    }

    /// Retires every remaining Workspace Scope during runtime shutdown.
    pub(crate) fn retire_all(&self) {
        let retired: Vec<Scope> = {
            let mut table = lock_or_recover(&self.table);
            table.sessions.clear();
            table
                .entries
                .drain()
                .map(|(_, entry)| entry.scope)
                .collect()
        };
        for scope in retired {
            scope.cancel();
        }
    }
}

impl WorkspaceScopes for WorkspaceScopeRegistry {
    fn workspace_for_session(
        &self,
        session_id: &SessionId,
        session_scope: ScopeId,
    ) -> Option<Scope> {
        let table = lock_or_recover(&self.table);
        let (canonical_cwd, stored_scope) = table.sessions.get(session_id)?;
        if *stored_scope != session_scope {
            return None;
        }
        let entry = table.entries.get(canonical_cwd.as_str())?;
        if entry.members.get(session_id) != Some(&session_scope) || entry.members.is_empty() {
            return None;
        }
        Some(entry.scope.clone())
    }

    fn workspace_for_directory(&self, canonical_cwd: &str) -> Option<Scope> {
        let table = lock_or_recover(&self.table);
        table
            .entries
            .get(canonical_cwd)
            .filter(|entry| !entry.members.is_empty())
            .map(|entry| entry.scope.clone())
    }
}

/// Non-`Clone` RAII guard for one live Session incarnation's Workspace Scope membership.
pub(crate) struct WorkspaceMembership {
    registry: Arc<WorkspaceScopeRegistry>,
    canonical_cwd: String,
    session_id: SessionId,
    session_scope_id: ScopeId,
    released: bool,
}

impl WorkspaceMembership {
    pub(crate) fn release(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        self.registry.release(
            &self.canonical_cwd,
            &self.session_id,
            self.session_scope_id,
        );
    }
}

impl Drop for WorkspaceMembership {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use serde_json::Map;
    use std::thread;

    // Spec: AGT-ACC-50(d), AGT-ACC-50(f)
    #[test]
    fn ws_notice_stale_and_repeated_release_never_remove_newer_membership() {
        let root = Scope::new_root(Map::<String, serde_json::Value>::new());
        let registry = WorkspaceScopeRegistry::new(root.clone());
        let dir = Path::new("/ws/canonical-d");
        let s1 = SessionId::new("s1");
        let s1_scope_old = root.fork().id();
        let s1_scope_new = root.fork().id();

        let mut stale_token = registry.bind(&s1, s1_scope_old, Some(dir)).unwrap();
        let first_ws = registry.workspace_for_directory("/ws/canonical-d").unwrap();
        let mut current_token = registry.bind(&s1, s1_scope_new, Some(dir)).unwrap();
        // Same single membership replaced, never duplicated; ScopeId preserved while non-empty.
        assert_eq!(
            registry.workspace_for_directory("/ws/canonical-d").unwrap().id(),
            first_ws.id()
        );

        stale_token.release();
        stale_token.release();
        drop(stale_token);
        assert_eq!(
            registry
                .workspace_for_session(&s1, s1_scope_new)
                .map(|ws| ws.id()),
            Some(first_ws.id())
        );
        assert!(registry.workspace_for_session(&s1, s1_scope_old).is_none());

        current_token.release();
        current_token.release();
        assert!(registry.workspace_for_directory("/ws/canonical-d").is_none());
        assert!(first_ws.cancellation().is_cancelled());
        assert!(!root.cancellation().is_cancelled());
    }

    // Spec: AGT-ACC-50(b), AGT-ACC-50(d), AGT-ACC-50(f)
    #[test]
    fn ws_notice_concurrent_acquires_share_one_scope_and_last_release_retires() {
        let root = Scope::new_root(ConfigDocument::default());
        let registry = WorkspaceScopeRegistry::new(root.clone());
        let dir = Path::new("/ws/shared-d");
        let shared = thread::scope(|s| {
            let handles: Vec<_> = (0..8)
                .map(|index| {
                    let root = root.clone();
                    let registry = Arc::clone(&registry);
                    s.spawn(move || {
                        let session_id = SessionId::new(format!("s-{index}"));
                        let scope_id = root.fork().id();
                        let token = registry.bind(&session_id, scope_id, Some(dir)).unwrap();
                        let ws = registry
                            .workspace_for_session(&session_id, scope_id)
                            .expect("bound session resolves");
                        (token, ws.id())
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect::<Vec<_>>()
        });
        let expected_id = shared[0].1;
        assert!(shared.iter().all(|(_, id)| *id == expected_id));
        let first_scope = registry.workspace_for_directory("/ws/shared-d").unwrap();

        // Concurrent last releases: exactly one retirement, no underflow or panic.
        thread::scope(|s| {
            for (token, _) in shared {
                s.spawn(move || {
                    let mut token = token;
                    token.release();
                });
            }
        });
        assert!(registry.workspace_for_directory("/ws/shared-d").is_none());
        assert!(first_scope.cancellation().is_cancelled());

        let fresh = registry
            .bind(&SessionId::new("later"), root.fork().id(), Some(dir))
            .unwrap();
        let rebound = registry.workspace_for_directory("/ws/shared-d").unwrap();
        assert_ne!(rebound.id(), expected_id);
        assert!(!rebound.cancellation().is_cancelled());
        drop(fresh);
        assert!(registry.workspace_for_directory("/ws/shared-d").is_none());
    }
}
