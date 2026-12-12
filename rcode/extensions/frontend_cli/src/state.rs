//! Multi-session frontend focus state, active-turn bookkeeping, and shared locking.
//!
//! Spec: CLI-API-03, CLI-ACC-01, CLI-ACC-02

use crate::config::ResolvedFrontendConfig;
use crate::history::History;
use rcode_protocol::{SessionId, SessionMeta, TurnId};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard, PoisonError};
use uuid::Uuid;

/// UI state that both the run loop and the cooperative interrupt hook observe.
///
/// Per-session domain state never lives here; this is focus/display bookkeeping only
/// (`CLI-API-03`, `EXT-INV-05`).
pub(crate) struct CliState {
    pub(crate) config: ResolvedFrontendConfig,
    pub(crate) sessions: Vec<SessionMeta>,
    pub(crate) focused: Option<SessionId>,
    /// Turns submitted by this frontend, keyed by session; used to match completions.
    pub(crate) active_turns: HashMap<SessionId, TurnId>,
    /// Sessions with a turn in flight (observed through `session.turn.started`).
    pub(crate) busy: HashSet<SessionId>,
    pub(crate) history: History,
    /// Active history persistence sink; `None` disables writes (`CLI-API-04`).
    pub(crate) history_path: Option<PathBuf>,
    /// Whether startup history initialization or a checkpoint restore already seeded the
    /// in-memory sink (`CLI-API-04`, `CLI-API-05`).
    pub(crate) history_initialized: bool,
    /// Last configured `history_file` observed by the switch path (`CLI-API-04`).
    pub(crate) history_last_configured: Option<PathBuf>,
}

impl Default for CliState {
    fn default() -> Self {
        Self {
            config: ResolvedFrontendConfig::default(),
            sessions: Vec::new(),
            focused: None,
            active_turns: HashMap::new(),
            busy: HashSet::new(),
            history: History::default(),
            history_path: None,
            history_initialized: false,
            history_last_configured: None,
        }
    }
}

impl CliState {
    /// Inserts or refreshes a session, auto-focusing the first known session.
    ///
    /// Returns `true` when the session was previously unknown so event handlers can avoid
    /// duplicate notices for locally created sessions.
    pub(crate) fn upsert_session(&mut self, meta: SessionMeta) -> bool {
        self.upsert_session_with_focus(meta, true)
    }

    /// Inserts or refreshes a session, optionally auto-focusing it when no session is focused.
    pub(crate) fn upsert_session_with_focus(
        &mut self,
        meta: SessionMeta,
        auto_focus: bool,
    ) -> bool {
        if auto_focus && self.focused.is_none() {
            self.focused = Some(meta.session_id.clone());
        }
        if let Some(existing) = self
            .sessions
            .iter_mut()
            .find(|existing| existing.session_id == meta.session_id)
        {
            *existing = meta;
            return false;
        }
        self.sessions.push(meta);
        true
    }

    /// Removes a session and any turn bookkeeping for it, refocusing the newest survivor.
    ///
    /// Returns `true` when the session was known.
    pub(crate) fn remove_session(&mut self, session_id: &SessionId) -> bool {
        self.active_turns.remove(session_id);
        self.busy.remove(session_id);
        let Some(index) = self
            .sessions
            .iter()
            .position(|meta| &meta.session_id == session_id)
        else {
            return false;
        };
        self.sessions.remove(index);
        if self.focused.as_ref() == Some(session_id) {
            self.focused = self.sessions.last().map(|meta| meta.session_id.clone());
        }
        true
    }

    /// Whether a turn submitted by this frontend is still running in the focused session.
    pub(crate) fn focused_turn(&self) -> Option<(&SessionId, &TurnId)> {
        let focused = self.focused.as_ref()?;
        self.active_turns
            .get_key_value(focused)
            .map(|(session_id, turn_id)| (session_id, turn_id))
    }
}

/// Locks a shared mutex, recovering the value if a previous holder panicked.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Mints a fresh `turn-<uuid>` (UUIDv4) identifier for `session.turn.submitted` (`CLI-API-03`).
pub(crate) fn new_turn_id() -> TurnId {
    TurnId::new(format!("turn-{}", Uuid::new_v4()))
}

/// Formats a session for `/sessions`, `/new`, and focus notices.
pub(crate) fn session_label(meta: &SessionMeta) -> String {
    match meta.title.as_deref().filter(|title| !title.is_empty()) {
        Some(title) => format!("{} ({title})", meta.session_id.0),
        None => meta.session_id.0.clone(),
    }
}
