//! Lazy project-instruction loading, event/hook triggers, and `ProjectRules` provider (`WTR-API-02`).

pub(crate) mod files;
mod cache;

#[cfg(test)]
mod tests;

use self::cache::{RulesCache, SessionRulesEntry, MAX_VISITED_DIRS_PER_SESSION};
use crate::command::TrustFence;
use crate::config::{instruction_settings, master_enabled, InstructionSettings};
use rcode_core::{EventEnvelope, EventReceiver, HookOutcome, Scope};
use rcode_protocol::{
    hooks, keys, SessionClosedEvent, SessionController, SessionId, ToolFileVisitedEvent,
};
use rcode_system_prompt_contract::{
    PromptContext, PromptPlacement, PromptSectionKind, SystemPromptProvider,
};
use rcode_workspace_trust_contract::{
    WorkspaceTrustGate, WorkspaceTrustSnapshot, PERMISSION_INSTRUCTIONS,
    PERMISSION_INSTRUCTIONS_REFERENCE,
};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub(crate) const PROVIDER_ID: &str = "workspace_trust.instructions";

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct AdmissionInner {
    sealed: bool,
    active: usize,
    changes: watch::Sender<usize>,
}

/// Tracks admitted async loads so `DrainProducers` can join them without detached work.
struct Admission {
    inner: Mutex<AdmissionInner>,
}

impl Admission {
    fn new() -> Self {
        let (changes, _) = watch::channel(0usize);
        Self { inner: Mutex::new(AdmissionInner { sealed: false, active: 0, changes }) }
    }

    fn seal(&self) {
        lock(&self.inner).sealed = true;
    }

    fn try_admit(&self, fence: &TrustFence) -> Option<AdmissionPermit<'_>> {
        if fence.ingress_stopped.load(Ordering::Acquire) || fence.drained.load(Ordering::Acquire) {
            return None;
        }
        let mut inner = lock(&self.inner);
        if inner.sealed {
            return None;
        }
        inner.active += 1;
        inner.changes.send_replace(inner.active);
        Some(AdmissionPermit { admission: self })
    }

    async fn drain(&self) {
        let mut receiver = lock(&self.inner).changes.subscribe();
        loop {
            if *receiver.borrow_and_update() == 0 {
                return;
            }
            if receiver.changed().await.is_err() {
                return;
            }
        }
    }
}

struct AdmissionPermit<'a> {
    admission: &'a Admission,
}

impl Drop for AdmissionPermit<'_> {
    fn drop(&mut self) {
        let mut inner = lock(&self.admission.inner);
        inner.active = inner.active.saturating_sub(1);
        inner.changes.send_replace(inner.active);
    }
}

/// Shared owner of instruction cache, hook trigger, and `tool.file_visited` observer loop.
pub(crate) struct InstructionsController {
    root: Scope,
    gate: Arc<dyn WorkspaceTrustGate>,
    fence: Arc<TrustFence>,
    cache: Mutex<RulesCache>,
    admission: Admission,
    observer: Mutex<Option<JoinHandle<()>>>,
}

impl InstructionsController {
    pub(crate) fn new(
        root: Scope,
        gate: Arc<dyn WorkspaceTrustGate>,
        fence: Arc<TrustFence>,
    ) -> Arc<Self> {
        Arc::new(Self {
            root,
            gate,
            fence,
            cache: Mutex::new(RulesCache::default()),
            admission: Admission::new(),
            observer: Mutex::new(None),
        })
    }

    pub(crate) fn provider(self: &Arc<Self>) -> Arc<dyn SystemPromptProvider> {
        Arc::new(ProjectRulesProvider { controller: Arc::clone(self) })
    }

    pub(crate) fn register_turn_hook(self: &Arc<Self>, scope: &Scope) -> rcode_core::CoreResult<()> {
        let controller = Arc::clone(self);
        scope.hooks().register(&hooks::SESSION_BEFORE_TURN, 0, move |hook_scope, payload| {
            let controller = Arc::clone(&controller);
            let session_id = payload.session_id.clone();
            Box::pin(async move {
                controller.on_before_turn(hook_scope, &session_id).await;
                Ok(HookOutcome::Continue)
            })
        })
    }

    pub(crate) fn spawn_observer(
        self: &Arc<Self>,
        mut visited: EventReceiver<ToolFileVisitedEvent>,
        mut closed: EventReceiver<SessionClosedEvent>,
    ) {
        let controller = Arc::clone(self);
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = controller.root.cancellation().cancelled() => break,
                    envelope = visited.recv() => match envelope {
                        Some(envelope) => controller.on_file_visited(&envelope).await,
                        None => break,
                    },
                    closed_event = closed.recv() => match closed_event {
                        Some(closed_event) => {
                            lock(&controller.cache).remove_session(&closed_event.payload.session_id);
                        }
                        None => break,
                    },
                }
            }
        });
        *lock(&self.observer) = Some(handle);
    }

    pub(crate) async fn stop_observer(&self) {
        let handle = lock(&self.observer).take();
        if let Some(handle) = handle {
            handle.abort();
            let _ = handle.await;
        }
    }

    pub(crate) fn seal_ingress(&self) {
        self.admission.seal();
    }

    pub(crate) async fn drain_producers(&self) {
        self.admission.seal();
        self.admission.drain().await;
    }

    pub(crate) fn clear_transient(&self) {
        lock(&self.cache).purge_all();
    }

    /// Returns `(m, instructions.enabled, I granted)` for `root_path` from memory-only seams.
    fn master_and_instructions(&self, root_path: &Path) -> (bool, bool, bool) {
        let m = master_enabled(&self.root);
        let settings = instruction_settings(&self.root);
        let snap = self.gate.snapshot(root_path);
        (
            m,
            m && settings.enabled,
            m && settings.enabled && snap.is_granted(PERMISSION_INSTRUCTIONS),
        )
    }

    fn authorized(&self, root_path: &Path) -> Option<(WorkspaceTrustSnapshot, InstructionSettings)> {
        if self.fence.ingress_stopped.load(Ordering::Acquire)
            || self.fence.drained.load(Ordering::Acquire)
        {
            return None;
        }
        let m = master_enabled(&self.root);
        let settings = instruction_settings(&self.root);
        let snap = self.gate.snapshot(root_path);
        if m && settings.enabled && snap.is_granted(PERMISSION_INSTRUCTIONS) {
            Some((snap, settings))
        } else {
            None
        }
    }

    /// Purges caches when `m`/`instructions.enabled`/`I` are no longer live.
    fn purge_if_unauthorized(&self, root_path: &Path) {
        let (m, cfg_enabled, has_i) = self.master_and_instructions(root_path);
        if !m || !cfg_enabled || !has_i {
            lock(&self.cache).purge_all();
        }
    }

    /// Ensures the trust gate cache is populated (`load` if uncached) and still authorized.
    async fn ensure_loaded_authorized(&self, root_path: &Path) -> bool {
        if self.authorized(root_path).is_none() {
            return false;
        }
        if self.gate.snapshot(root_path).generation == 0 {
            if self.gate.load(root_path).await.is_err() {
                return false;
            }
        }
        self.authorized(root_path).is_some()
    }

    fn make_auth<'a>(
        &'a self,
        root_path: &'a Path,
    ) -> impl Fn() -> files::LiveAuth + Sync + 'a {
        move || {
            let m = master_enabled(&self.root) && !self.fence.drained.load(Ordering::Acquire);
            let settings = instruction_settings(&self.root);
            let snap = self.gate.snapshot(root_path);
            let instructions =
                m && settings.enabled && snap.is_granted(PERMISSION_INSTRUCTIONS);
            files::LiveAuth {
                generation: snap.generation,
                instructions,
                references: instructions
                    && snap.is_granted(PERMISSION_INSTRUCTIONS_REFERENCE),
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_load_and_publish(
        &self,
        session_id: &SessionId,
        root_path: &Path,
        probe_dirs: Vec<PathBuf>,
        visited_dirs: BTreeSet<PathBuf>,
        settings: InstructionSettings,
        pre_generation: u64,
    ) {
        let auth = self.make_auth(root_path);
        let chains = [probe_dirs];
        let outcome = files::load(root_path, &chains, &settings, &auth).await;
        match outcome {
            files::LoadOutcome::Loaded(loaded) => {
                // Re-verify switches, settings fingerprint, live `I`, and generation evidence.
                let Some((snap, current_settings)) = self.authorized(root_path) else {
                    self.purge_if_unauthorized(root_path);
                    return;
                };
                if current_settings != settings
                    || pre_generation == 0
                    || snap.generation != pre_generation
                    || self.fence.drained.load(Ordering::Acquire)
                {
                    return;
                }
                let dirs: BTreeSet<PathBuf> = visited_dirs
                    .into_iter()
                    .take(MAX_VISITED_DIRS_PER_SESSION)
                    .collect();
                lock(&self.cache).insert(
                    session_id.clone(),
                    SessionRulesEntry {
                        root: root_path.to_path_buf(),
                        generation: snap.generation,
                        settings: current_settings,
                        dirs,
                        loaded,
                    },
                );
            }
            files::LoadOutcome::Unauthorized => {
                // Lost `m` or `I` (or `instructions.enabled`): purge all caches and visited sets.
                lock(&self.cache).purge_all();
            }
            files::LoadOutcome::Stale => {
                self.purge_if_unauthorized(root_path);
            }
        }
    }

    pub(crate) async fn on_before_turn(&self, scope: &Scope, session_id: &SessionId) {
        if self.fence.ingress_stopped.load(Ordering::Acquire)
            || self.fence.drained.load(Ordering::Acquire)
        {
            return;
        }
        let Ok(Some(meta)) = scope.get_inherited(&keys::SESSION_META) else {
            return;
        };
        if &meta.session_id != session_id {
            return;
        }
        let Some(root_path) = meta.directory.filter(|p| !p.as_os_str().is_empty()) else {
            return;
        };
        if self.authorized(&root_path).is_none() {
            self.purge_if_unauthorized(&root_path);
            return;
        }
        let Some(_permit) = self.admission.try_admit(&self.fence) else {
            return;
        };
        if !self.ensure_loaded_authorized(&root_path).await {
            self.purge_if_unauthorized(&root_path);
            return;
        }
        let Some((snap, settings)) = self.authorized(&root_path) else {
            self.purge_if_unauthorized(&root_path);
            return;
        };

        let prior_dirs = lock(&self.cache).prior_dirs(session_id, &root_path, &settings);
        let mut chains: Vec<Vec<PathBuf>> = vec![vec![root_path.clone()]];
        for dir in &prior_dirs {
            chains.push(vec![dir.clone()]);
        }
        let merged = files::merge_chains(&root_path, &chains, settings.max_depth);
        let visited: BTreeSet<PathBuf> = merged
            .iter()
            .take(MAX_VISITED_DIRS_PER_SESSION)
            .cloned()
            .collect();
        self.run_load_and_publish(
            session_id,
            &root_path,
            merged,
            visited,
            settings,
            snap.generation,
        )
        .await;
    }

    pub(crate) async fn on_file_visited(&self, envelope: &EventEnvelope<ToolFileVisitedEvent>) {
        if self.fence.ingress_stopped.load(Ordering::Acquire)
            || self.fence.drained.load(Ordering::Acquire)
        {
            return;
        }
        let session_id = &envelope.payload.session_id;
        let Some(controller) = self.root.service::<dyn SessionController>() else {
            return;
        };
        // Authoritative live Session Scope incarnation fence (never SessionId-only inference).
        let Ok(Some(status)) = controller.read_live_session_status(session_id, false).await else {
            return;
        };
        if envelope.scope_id == self.root.id()
            || !envelope.scope_lineage.contains(&status.scope_id)
        {
            return;
        }
        let Ok(live) = controller.list_active_sessions().await else {
            return;
        };
        let Some(meta) = live.into_iter().find(|m| m.session_id == *session_id) else {
            return;
        };
        let Some(root_path) = meta.directory.filter(|p| !p.as_os_str().is_empty()) else {
            return;
        };

        // Authorization precedes all path derivation, canonicalization, probe, open, or cache write.
        if self.authorized(&root_path).is_none() {
            self.purge_if_unauthorized(&root_path);
            return;
        }
        let Some(_permit) = self.admission.try_admit(&self.fence) else {
            return;
        };
        if !self.ensure_loaded_authorized(&root_path).await {
            self.purge_if_unauthorized(&root_path);
            return;
        }
        let Some((snap, settings)) = self.authorized(&root_path) else {
            self.purge_if_unauthorized(&root_path);
            return;
        };

        // Use only the executor-checked canonical payload path; verify containment in `root`.
        let path = &envelope.payload.path;
        if !path.is_absolute() || !path.starts_with(&root_path) {
            return;
        }
        let dir = match tokio::fs::metadata(path).await {
            Ok(md) if md.is_dir() => path.clone(),
            _ => path.parent().map(Path::to_path_buf).unwrap_or_else(|| root_path.clone()),
        };
        if !dir.starts_with(&root_path) {
            return;
        }
        let chain = files::directory_chain(&root_path, &dir, settings.max_depth);
        let prior_dirs = lock(&self.cache).prior_dirs(session_id, &root_path, &settings);
        let new_dirs: Vec<PathBuf> = chain
            .into_iter()
            .filter(|d| !prior_dirs.contains(d))
            .collect();
        if new_dirs.is_empty() {
            return;
        }
        let mut all_dirs: BTreeSet<PathBuf> = prior_dirs;
        all_dirs.insert(root_path.clone());
        for d in new_dirs {
            if all_dirs.len() >= MAX_VISITED_DIRS_PER_SESSION {
                break;
            }
            all_dirs.insert(d);
        }
        let probe_vec = files::merge_chains(&root_path, &[all_dirs.iter().cloned().collect()], settings.max_depth);
        self.run_load_and_publish(
            session_id,
            &root_path,
            probe_vec,
            all_dirs,
            settings,
            snap.generation,
        )
        .await;
    }

    fn render(&self, ctx: &PromptContext<'_>) -> rcode_core::CoreResult<Option<String>> {
        let fallback_meta;
        let meta = match ctx.session_meta {
            Some(meta) => meta,
            None => {
                fallback_meta = ctx.scope.get_inherited(&keys::SESSION_META).ok().flatten();
                match fallback_meta.as_ref() {
                    Some(meta) => meta,
                    None => return Ok(None),
                }
            }
        };
        let Some(root_path) = meta.directory.as_deref().filter(|p| !p.as_os_str().is_empty()) else {
            return Ok(None);
        };
        if !master_enabled(&self.root) {
            return Ok(None);
        }
        let settings = instruction_settings(&self.root);
        if !settings.enabled {
            return Ok(None);
        }
        // Memory-only cached gate snapshot: zero I/O in render.
        let snap = self.gate.snapshot(root_path);
        if snap.generation == 0 || !snap.is_granted(PERMISSION_INSTRUCTIONS) {
            return Ok(None);
        }
        let session_id: &SessionId = match ctx.session_id {
            Some(id) => id,
            None => &meta.session_id,
        };
        let allow_refs = snap.is_granted(PERMISSION_INSTRUCTIONS_REFERENCE);
        Ok(lock(&self.cache).render_for(
            session_id,
            root_path,
            snap.generation,
            &settings,
            allow_refs,
        ))
    }
}

/// `ProjectRules` provider (`workspace_trust.instructions`, `TurnVolatile`, `order = 0`).
struct ProjectRulesProvider {
    controller: Arc<InstructionsController>,
}

impl SystemPromptProvider for ProjectRulesProvider {
    fn id(&self) -> &'static str {
        PROVIDER_ID
    }

    fn kind(&self) -> PromptSectionKind {
        PromptSectionKind::ProjectRules
    }

    fn order(&self) -> i32 {
        0
    }

    fn placement(&self) -> PromptPlacement {
        PromptPlacement::TurnVolatile
    }

    fn render(&self, ctx: &PromptContext<'_>) -> rcode_core::CoreResult<Option<String>> {
        self.controller.render(ctx)
    }
}
