//! Root `WorkspaceMoves` service and shared lifecycle/move admission registry (`AGT-API-12`).

use crate::runtime::{
    canonical_session_directory, AdmissionGuard, RuntimeCore, SessionHandle,
};
use crate::util::lock_or_recover;
use crate::SOURCE;
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::topics;
use rcode_protocol::{
    ActivityStatus, MoveOutcome, OperationContext, OperationResult, SessionId, SessionMeta,
    SessionMovedEvent, WorkspaceMovedEvent, WorkspaceMoves, WorkspaceStorageEntry,
};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::oneshot;

pub(crate) fn move_admission_error(detail: &str) -> CoreError {
    CoreError::External {
        extension: SOURCE.to_string(),
        message: format!("move admission rejected: {detail}"),
    }
}

struct LifecycleEntry {
    session_id: SessionId,
    dirs: HashSet<PathBuf>,
    unknown: bool,
}

struct PendingMoveEntry {
    token: u64,
    session_ids: HashSet<SessionId>,
    paths: HashSet<PathBuf>,
    workspace: bool,
    unknown_source: bool,
}

#[derive(Default)]
struct MoveAdmissionState {
    next_token: u64,
    lifecycles: HashMap<u64, LifecycleEntry>,
    moves: Vec<PendingMoveEntry>,
}

impl MoveAdmissionState {
    fn mint_token(&mut self) -> u64 {
        self.next_token = self.next_token.wrapping_add(1).max(1);
        self.next_token
    }

    fn lifecycle_conflict(&self, session_id: &SessionId, dirs: &HashSet<PathBuf>, unknown: bool) -> bool {
        self.moves.iter().any(|pending| {
            pending.session_ids.contains(session_id)
                || (unknown && pending.workspace)
                || (!unknown && !dirs.is_disjoint(&pending.paths))
        })
    }

    fn workspace_move_conflict(
        &self,
        paths: &HashSet<PathBuf>,
        sessions: &HashMap<SessionId, Arc<SessionHandle>>,
    ) -> Option<CoreError> {
        for handle in sessions.values() {
            if handle
                .meta()
                .directory
                .as_ref()
                .is_some_and(|dir| paths.contains(dir))
            {
                return Some(move_admission_error("workspace has a live session"));
            }
        }
        if self.moves.iter().any(|pending| pending.unknown_source) {
            return Some(move_admission_error(
                "session move source is not yet resolved",
            ));
        }
        if self
            .lifecycles
            .values()
            .any(|entry| entry.unknown || !entry.dirs.is_disjoint(paths))
        {
            return Some(move_admission_error(
                "workspace has an in-flight lifecycle operation",
            ));
        }
        if self
            .moves
            .iter()
            .any(|pending| !pending.paths.is_disjoint(paths))
        {
            return Some(move_admission_error("overlapping pending move"));
        }
        None
    }

    fn session_move_conflict(
        &self,
        session_id: &SessionId,
        paths: &HashSet<PathBuf>,
        live: bool,
    ) -> Option<CoreError> {
        if live {
            return Some(move_admission_error("target session is live"));
        }
        if self
            .lifecycles
            .values()
            .any(|entry| &entry.session_id == session_id)
        {
            return Some(move_admission_error(
                "target session has an in-flight lifecycle operation",
            ));
        }
        if self.moves.iter().any(|pending| {
            pending.session_ids.contains(session_id)
                || (pending.workspace && !pending.paths.is_disjoint(paths))
        }) {
            return Some(move_admission_error("overlapping pending move"));
        }
        None
    }

    fn pending_session_clear(&self, session_id: &SessionId, directory: Option<&Path>) -> bool {
        !self.moves.iter().any(|pending| {
            pending.session_ids.contains(session_id)
                || (pending.workspace
                    && directory.is_some_and(|dir| pending.paths.contains(dir)))
        })
    }
}

pub(crate) struct MoveAdmissionRegistry {
    state: Mutex<MoveAdmissionState>,
}

impl Default for MoveAdmissionRegistry {
    fn default() -> Self {
        Self {
            state: Mutex::new(MoveAdmissionState::default()),
        }
    }
}

pub(crate) struct LifecycleMoveReservation {
    registry: Arc<MoveAdmissionRegistry>,
    session_id: SessionId,
    token: u64,
}

impl LifecycleMoveReservation {
    pub(crate) fn narrow(&mut self, directory: Option<PathBuf>) -> CoreResult<()> {
        let mut state = lock_or_recover(&self.registry.state);
        let dirs: HashSet<PathBuf> = directory.into_iter().collect();
        if state.lifecycle_conflict(&self.session_id, &dirs, false) {
            return Err(move_admission_error("session workspace has a pending move"));
        }
        if let Some(entry) = state.lifecycles.get_mut(&self.token) {
            entry.dirs = dirs;
            entry.unknown = false;
        }
        Ok(())
    }
}

impl Drop for LifecycleMoveReservation {
    fn drop(&mut self) {
        let mut state = lock_or_recover(&self.registry.state);
        state.lifecycles.remove(&self.token);
    }
}

pub(crate) struct PendingMoveReservation {
    registry: Arc<MoveAdmissionRegistry>,
    token: u64,
    target: PathBuf,
}

impl PendingMoveReservation {
    fn new(registry: &Arc<MoveAdmissionRegistry>, token: u64, target: PathBuf) -> Self {
        Self {
            registry: Arc::clone(registry),
            token,
            target,
        }
    }

    fn narrow_source(&self, source: &Path) {
        let mut state = lock_or_recover(&self.registry.state);
        if let Some(entry) = state.moves.iter_mut().find(|entry| entry.token == self.token) {
            entry.paths = [source.to_path_buf(), self.target.clone()].into();
            entry.unknown_source = false;
        }
    }
}

impl Drop for PendingMoveReservation {
    fn drop(&mut self) {
        let mut state = lock_or_recover(&self.registry.state);
        state.moves.retain(|entry| entry.token != self.token);
    }
}

impl MoveAdmissionRegistry {
    pub(crate) fn begin_lifecycle(
        self: &Arc<Self>,
        session_id: &SessionId,
        directory: Option<PathBuf>,
    ) -> CoreResult<LifecycleMoveReservation> {
        let mut state = lock_or_recover(&self.state);
        let unknown = directory.is_none();
        let dirs: HashSet<PathBuf> = directory.into_iter().collect();
        if state.lifecycle_conflict(session_id, &dirs, unknown) {
            return Err(move_admission_error(
                "session or workspace is targeted by a pending move",
            ));
        }
        let token = state.mint_token();
        state.lifecycles.insert(
            token,
            LifecycleEntry {
                session_id: session_id.clone(),
                dirs,
                unknown,
            },
        );
        Ok(LifecycleMoveReservation {
            registry: Arc::clone(self),
            session_id: session_id.clone(),
            token,
        })
    }

    pub(crate) fn begin_workspace_move(
        self: &Arc<Self>,
        source: &Path,
        target: &Path,
        sessions: &Mutex<HashMap<SessionId, Arc<SessionHandle>>>,
    ) -> CoreResult<PendingMoveReservation> {
        let paths: HashSet<PathBuf> = [source.to_path_buf(), target.to_path_buf()].into();
        let mut state = lock_or_recover(&self.state);
        let live = lock_or_recover(sessions);
        let conflict = state.workspace_move_conflict(&paths, &live);
        if let Some(error) = conflict {
            drop(live);
            return Err(error);
        }
        let token = state.mint_token();
        state.moves.push(PendingMoveEntry {
            token,
            session_ids: HashSet::new(),
            paths,
            workspace: true,
            unknown_source: false,
        });
        drop(live);
        Ok(PendingMoveReservation::new(
            self,
            token,
            target.to_path_buf(),
        ))
    }

    pub(crate) fn begin_session_move(
        self: &Arc<Self>,
        session_id: &SessionId,
        target: &Path,
        sessions: &Mutex<HashMap<SessionId, Arc<SessionHandle>>>,
    ) -> CoreResult<PendingMoveReservation> {
        let paths: HashSet<PathBuf> = [target.to_path_buf()].into();
        let mut state = lock_or_recover(&self.state);
        let live = lock_or_recover(sessions);
        let is_live = live.contains_key(session_id);
        if let Some(error) = state.session_move_conflict(session_id, &paths, is_live) {
            drop(live);
            return Err(error);
        }
        let token = state.mint_token();
        let session_ids: HashSet<SessionId> = [session_id.clone()].into();
        state.moves.push(PendingMoveEntry {
            token,
            session_ids,
            paths,
            workspace: false,
            // Installed before loading the source; workspace moves cannot cross unresolved sources.
            unknown_source: true,
        });
        drop(live);
        Ok(PendingMoveReservation::new(
            self,
            token,
            target.to_path_buf(),
        ))
    }

    pub(crate) fn turn_admitted(
        &self,
        handle: &Arc<SessionHandle>,
        sessions: &Mutex<HashMap<SessionId, Arc<SessionHandle>>>,
    ) -> bool {
        let state = lock_or_recover(&self.state);
        let live = lock_or_recover(sessions);
        let current = live
            .get(&handle.session_id)
            .is_some_and(|entry| Arc::ptr_eq(entry, handle));
        drop(live);
        if !current {
            return false;
        }
        let dir = handle.meta().directory;
        state.pending_session_clear(&handle.session_id, dir.as_deref())
    }

    pub(crate) fn session_move_clear(
        &self,
        session_id: &SessionId,
        directory: Option<&Path>,
    ) -> bool {
        let state = lock_or_recover(&self.state);
        state.pending_session_clear(session_id, directory)
    }
}

fn canonical_source_directory(path: &Path) -> PathBuf {
    let home = crate::runtime::process_home_dir();
    let expanded = rcode_protocol::expand_tilde(path, home.as_deref())
        .unwrap_or_else(|_| path.to_path_buf());
    let absolute = if expanded.is_absolute() {
        expanded
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(&expanded))
            .unwrap_or(expanded)
    };
    std::fs::canonicalize(&absolute).unwrap_or(absolute)
}

impl RuntimeCore {
    pub(crate) fn begin_lifecycle_move_reservation(
        &self,
        session_id: &SessionId,
        directory: Option<PathBuf>,
    ) -> CoreResult<LifecycleMoveReservation> {
        self.move_admission.begin_lifecycle(session_id, directory)
    }

    pub(crate) fn move_turn_admitted(&self, handle: &Arc<SessionHandle>) -> bool {
        self.move_admission.turn_admitted(handle, &self.sessions)
    }

    pub(crate) fn session_move_clear(
        &self,
        session_id: &SessionId,
        directory: Option<&Path>,
    ) -> bool {
        self.move_admission.session_move_clear(session_id, directory)
    }

    async fn move_workspace_owner(
        self: Arc<Self>,
        _permit: AdmissionGuard,
        operation: OperationContext,
        from: PathBuf,
        to: PathBuf,
    ) -> CoreResult<OperationResult<MoveOutcome<WorkspaceStorageEntry>>> {
        let operation_id = operation.operation_id().clone();
        let result = async {
            let target = canonical_session_directory(Some(to))?;
            let source = canonical_source_directory(&from);
            let _fence = self
                .move_admission
                .begin_workspace_move(&source, &target, &self.sessions)?;
            if self.root.cancellation().is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            let store = self.resolve_store();
            let outcome = store.relocate_workspace(&source, &target).await?;
            if source != target {
                self.publish_logged(
                    &self.root,
                    &topics::WORKSPACE_MOVED,
                    WorkspaceMovedEvent {
                        operation_id: operation_id.clone(),
                        source_directory: source,
                        destination_directory: outcome.value.directory.clone(),
                        workspace_id: outcome.value.id.clone(),
                    },
                )
                .await;
            }
            Ok(outcome)
        }
        .await;
        self.finish_operation(
            operation,
            "workspace.move",
            None,
            &self.root,
            result,
            ActivityStatus::Succeeded,
        )
        .await
    }

    async fn move_session_owner(
        self: Arc<Self>,
        _permit: AdmissionGuard,
        operation: OperationContext,
        session_id: SessionId,
        to: PathBuf,
    ) -> CoreResult<OperationResult<MoveOutcome<SessionMeta>>> {
        let operation_id = operation.operation_id().clone();
        let result = async {
            let target = canonical_session_directory(Some(to))?;
            // Atomic duplicate session ID rejection before reading the source; disjoint sessions
            // and paths proceed concurrently without waiting on a gate.
            let fence = self
                .move_admission
                .begin_session_move(&session_id, &target, &self.sessions)?;
            let store = self.resolve_store();
            let source_meta = store.load_session(&session_id).await?;
            let source = source_meta.directory.ok_or_else(|| {
                CoreError::Config(format!(
                    "session '{}' has no canonical workspace directory",
                    session_id.0
                ))
            })?;
            fence.narrow_source(&source);
            if self.root.cancellation().is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            // After this handoff the store operation is authoritative: await its real outcome
            // rather than reporting cancellation for a possibly committed move.
            let outcome = store.move_session(&session_id, &target).await?;
            if source != target {
                self.publish_logged(
                    &self.root,
                    &topics::SESSION_MOVED,
                    SessionMovedEvent {
                        operation_id: operation_id.clone(),
                        source_directory: source,
                        destination_directory: target,
                        session_id: session_id.clone(),
                    },
                )
                .await;
            }
            Ok(outcome)
        }
        .await;
        self.finish_operation(
            operation,
            "session.move",
            Some(session_id),
            &self.root,
            result,
            ActivityStatus::Succeeded,
        )
        .await
    }
}

pub(crate) struct WorkspaceMoveBinding {
    runtime: Weak<RuntimeCore>,
}

impl WorkspaceMoveBinding {
    pub(crate) fn new(runtime: &Arc<RuntimeCore>) -> Self {
        Self {
            runtime: Arc::downgrade(runtime),
        }
    }

    fn upgrade(&self) -> CoreResult<Arc<RuntimeCore>> {
        let runtime = self.runtime.upgrade().ok_or(CoreError::Cancelled)?;
        runtime.ensure_activated()?;
        Ok(runtime)
    }
}

#[async_trait]
impl WorkspaceMoves for WorkspaceMoveBinding {
    async fn move_workspace(
        &self,
        operation: OperationContext,
        from: &Path,
        to: &Path,
    ) -> CoreResult<OperationResult<MoveOutcome<WorkspaceStorageEntry>>> {
        let runtime = self.upgrade()?;
        let permit = runtime.admit_lifecycle()?;
        let from = from.to_path_buf();
        let to = to.to_path_buf();
        let (sender, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let result = runtime
                .move_workspace_owner(permit, operation, from, to)
                .await;
            let _ = sender.send(result);
        });
        receiver.await.map_err(|_| CoreError::External {
            extension: SOURCE.to_string(),
            message: "workspace move owner task failed".to_string(),
        })?
    }

    async fn move_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        to: &Path,
    ) -> CoreResult<OperationResult<MoveOutcome<SessionMeta>>> {
        let runtime = self.upgrade()?;
        let permit = runtime.admit_lifecycle()?;
        let session_id = session_id.clone();
        let to = to.to_path_buf();
        let (sender, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let result = runtime
                .move_session_owner(permit, operation, session_id, to)
                .await;
            let _ = sender.send(result);
        });
        receiver.await.map_err(|_| CoreError::External {
            extension: SOURCE.to_string(),
            message: "session move owner task failed".to_string(),
        })?
    }
}
