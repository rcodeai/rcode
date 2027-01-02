//! Transient per-session project-rules cache and visited-directory sets (`WTR-API-02`).
//!
//! Entries only publish after an authorized load whose live master/instructions switches,
//! settings snapshot, and gate `generation` evidence re-verified after I/O. Losing master
//! `m` or `instructions` (`I`) purges the whole cache and all per-Session visited sets;
//! `instructions.reference` (`R`) is re-checked live at zero-I/O render time.

use super::files::LoadedInstructions;
use crate::config::InstructionSettings;
use rcode_protocol::SessionId;
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};

/// Per-Session visited-directory cap; overflow clears the visited set so memory stays bounded.
pub(crate) const MAX_VISITED_DIRS_PER_SESSION: usize = 1024;
/// Global cap on concurrent per-Session rule cache entries.
const MAX_CACHED_SESSIONS: usize = 256;

pub(crate) struct SessionRulesEntry {
    pub root: PathBuf,
    pub generation: u64,
    pub settings: InstructionSettings,
    pub dirs: BTreeSet<PathBuf>,
    pub loaded: LoadedInstructions,
}

#[derive(Default)]
pub(crate) struct RulesCache {
    entries: HashMap<SessionId, SessionRulesEntry>,
}

impl RulesCache {
    /// Returns the prior visited directories only when the root and visited-set inputs
    /// (`filenames`, `max_depth`) are unchanged; otherwise the caller starts fresh.
    pub(crate) fn prior_dirs(
        &self,
        session: &SessionId,
        root: &Path,
        settings: &InstructionSettings,
    ) -> BTreeSet<PathBuf> {
        match self.entries.get(session) {
            Some(entry)
                if entry.root == root
                    && entry.settings.filenames == settings.filenames
                    && entry.settings.max_depth == settings.max_depth =>
            {
                entry.dirs.clone()
            }
            _ => BTreeSet::new(),
        }
    }

    pub(crate) fn insert(&mut self, session: SessionId, entry: SessionRulesEntry) {
        if !self.entries.contains_key(&session) && self.entries.len() >= MAX_CACHED_SESSIONS {
            if let Some(victim) = self.entries.keys().next().cloned() {
                self.entries.remove(&victim);
            }
        }
        self.entries.insert(session, entry);
    }

    /// Pure cache read used by zero-I/O render: live grant/generation/settings checks happen
    /// in the caller; reference segments are gated by `allow_refs` (live `R`).
    pub(crate) fn render_for(
        &self,
        session: &SessionId,
        root: &Path,
        generation: u64,
        settings: &InstructionSettings,
        allow_refs: bool,
    ) -> Option<String> {
        let entry = self.entries.get(session)?;
        if entry.root != root || entry.generation != generation || entry.settings != *settings {
            return None;
        }
        let text = entry.loaded.render_with_refs(allow_refs)?;
        if text.trim().is_empty() {
            return None;
        }
        Some(text)
    }

    pub(crate) fn remove_session(&mut self, session: &SessionId) {
        self.entries.remove(session);
    }

    /// Purges every cached rule segment and per-Session visited set (`m` or `I` loss, quiesce).
    pub(crate) fn purge_all(&mut self) {
        self.entries.clear();
    }
}
