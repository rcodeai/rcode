//! Staged discovery, atomic publication, `Live(name)` and shared discovery state (`MCP-API-03`).

use crate::config::ToolPolicy;
use crate::error::fixed_error;
use crate::state::{ConfigApply, McpShared};
use crate::tool::McpTool;
use crate::vfs::McpVirtualFiles;
use rcode_config_contract::ConfigSourceLayer;
use rcode_core::{ConfigSnapshot, CoreResult, Scope};
use rcode_protocol::{
    keys, DeferredToolDeclaration, DeferredToolMode, DeferredToolOwnerToken, DeferredToolSet,
    ParamType, ParameterSpec, SessionMeta, ToolDefinition, ToolRegistry, VirtualFileProvider,
    VirtualFileVersion,
};
use rcode_system_prompt_contract::SystemPromptProvider;
use rcode_workspace_trust_contract::{
    PERMISSION_CONFIG_LOCAL_MCP, PERMISSION_CONFIG_SHARED_MCP,
};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use uuid::Uuid;

pub(crate) const MAX_LIST_PAGES: usize = 128;
pub(crate) const MAX_LIST_ITEMS: usize = 1024;
pub(crate) const MAX_CURSOR_BYTES: usize = 1024;
pub(crate) const MAX_PUBLISHED_TOOLS: usize = 256;
pub(crate) const MAX_SCHEMA_BYTES: usize = 512 * 1024;
pub(crate) const MAX_INDEX_CURSORS: usize = 256;
pub(crate) const MAX_EVIDENCE: usize = 1024;
pub(crate) const MAX_DESCRIPTION_SCALARS: usize = 256;
/// Bounded restages of an in-flight `tools/list` batch after a live `config_generation` reload.
const MAX_STAGE_RESTAGES: usize = 3;

pub(crate) fn lock_sync<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) fn fresh_hex_id() -> String {
    Uuid::new_v4().to_string().replace('-', "")
}

/// Serializes a JSON value with sorted object keys and no insignificant whitespace.
pub(crate) fn write_canonical_value(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(true) => out.extend_from_slice(b"true"),
        Value::Bool(false) => out.extend_from_slice(b"false"),
        Value::Number(number) => out.extend_from_slice(number.to_string().as_bytes()),
        Value::String(text) => {
            if let Ok(encoded) = serde_json::to_vec(text) {
                out.extend_from_slice(&encoded);
            }
        }
        Value::Array(items) => {
            out.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                write_canonical_value(item, out);
            }
            out.push(b']');
        }
        Value::Object(map) => write_canonical_map(map, out),
    }
}

pub(crate) fn write_canonical_map(map: &Map<String, Value>, out: &mut Vec<u8>) {
    let sorted: BTreeMap<&str, &Value> = map.iter().map(|(k, v)| (k.as_str(), v)).collect();
    out.push(b'{');
    for (index, (key, value)) in sorted.into_iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        if let Ok(encoded) = serde_json::to_vec(key) {
            out.extend_from_slice(&encoded);
        }
        out.push(b':');
        write_canonical_value(value, out);
    }
    out.push(b'}');
}

pub(crate) fn canonical_value_digest(value: &Value) -> [u8; 32] {
    let mut buf = Vec::new();
    write_canonical_value(value, &mut buf);
    Sha256::digest(&buf).into()
}

pub(crate) fn canonical_map_digest(map: &Map<String, Value>) -> [u8; 32] {
    let mut buf = Vec::new();
    write_canonical_map(map, &mut buf);
    Sha256::digest(&buf).into()
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OmissionCounts {
    pub ambiguous: u64,
    pub invalid_schema: u64,
    pub collision: u64,
    pub filter_budget: u64,
}

impl OmissionCounts {
    pub(crate) fn saturating_add_assign(&mut self, other: &Self) {
        self.ambiguous = self.ambiguous.saturating_add(other.ambiguous);
        self.invalid_schema = self.invalid_schema.saturating_add(other.invalid_schema);
        self.collision = self.collision.saturating_add(other.collision);
        self.filter_budget = self.filter_budget.saturating_add(other.filter_budget);
    }
}

/// Authoritative projection pin bound to one project server generation (`MCP-API-01`).
#[derive(Clone, Debug)]
pub struct WorkspaceToolPin {
    pub canonical_cwd: PathBuf,
    pub layer: ConfigSourceLayer,
    pub pinned_revision: u64,
    pub pinned_layer: Arc<ConfigSnapshot>,
    pub pinned_trust_generation: u64,
}

#[derive(Clone)]
pub(crate) struct PublishedTool {
    pub server_id: String,
    /// Model-facing exposed name (`ws-<raw>` for project servers).
    pub tool_name: String,
    pub raw_tool_name: String,
    pub workspace: Option<WorkspaceToolPin>,
    pub description: String,
    pub declaration: DeferredToolDeclaration,
    /// Canonical `"mcp://tools/<ref>"` inspection/detail reference URI.
    pub reference: String,
    /// Bare 32-hex `<ref>` component.
    pub ref_id: String,
    pub tool_digest: [u8; 32],
}

impl PublishedTool {
    pub(crate) fn schema_ref_uri(&self) -> String {
        format!("mcp://schemas/{}", self.ref_id)
    }
}

pub(crate) struct ServerMap {
    pub server_id: String,
    pub binding_identity_digest: String,
    pub config_generation: u64,
    pub attempt_id: u64,
    pub publication_seq: u64,
    pub counts: OmissionCounts,
    pub tools: BTreeMap<String, PublishedTool>,
    pub by_ref: BTreeMap<String, String>,
    pub workspace: Option<WorkspaceToolPin>,
}

impl ServerMap {
    fn insert(&mut self, entry: PublishedTool) {
        self.by_ref
            .insert(entry.ref_id.clone(), entry.tool_name.clone());
        self.tools.insert(entry.tool_name.clone(), entry);
    }
}

#[derive(Clone)]
pub(crate) struct MapContext {
    pub server_id: String,
    pub binding_identity_digest: String,
    pub config_generation: u64,
    pub attempt_id: u64,
    pub workspace: Option<WorkspaceToolPin>,
}

pub(crate) struct LiveTool {
    pub context: MapContext,
    pub entry: PublishedTool,
}

#[derive(Clone)]
pub(crate) struct CursorRecord {
    pub publication_seq: Vec<(String, u64)>,
    pub eligible_order_digest: [u8; 32],
    pub next_offset: usize,
}

/// One coherent published-state snapshot for an index page (`MCP-API-04`, `MCP-ACC-06`).
pub(crate) struct IndexSnapshot {
    pub items: Vec<PublishedTool>,
    pub offset: usize,
    pub counts: OmissionCounts,
    pub publication_seq: Vec<(String, u64)>,
    pub eligible_order_digest: [u8; 32],
    pub page_size: usize,
    pub max_chars: usize,
}

/// Selecting evidence recorded only by `tools/<ref>` provider `read` (`MCP-API-04`).
#[derive(Clone)]
pub(crate) struct SelectionEvidence {
    pub server_id: String,
    pub tool_name: String,
    pub ref_id: String,
    pub schema_uri: String,
    pub binding_identity_digest: String,
    pub config_generation: u64,
    pub declaration_version: u64,
    pub reference: String,
    pub canonical_request_path: String,
    pub detail_max_chars: Option<usize>,
    pub excerpt_nonempty: bool,
    pub workspace: Option<WorkspaceToolPin>,
}

#[derive(Default)]
pub(crate) struct EvidenceTable {
    order: VecDeque<VirtualFileVersion>,
    entries: HashMap<VirtualFileVersion, SelectionEvidence>,
}

impl EvidenceTable {
    pub(crate) fn record(&mut self, version: VirtualFileVersion, evidence: SelectionEvidence) {
        if !self.entries.contains_key(&version) {
            self.order.push_back(version.clone());
        }
        self.entries.insert(version, evidence);
        while self.order.len() > MAX_EVIDENCE {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            } else {
                break;
            }
        }
    }

    pub(crate) fn get(&self, version: &VirtualFileVersion) -> Option<&SelectionEvidence> {
        self.entries.get(version)
    }
}

#[derive(Default)]
pub(crate) struct CursorTable {
    order: VecDeque<String>,
    entries: HashMap<String, CursorRecord>,
}

impl CursorTable {
    pub(crate) fn insert(&mut self, token: String, record: CursorRecord) {
        while self.entries.len() >= MAX_INDEX_CURSORS {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.order.push_back(token.clone());
        self.entries.insert(token, record);
    }

    pub(crate) fn get(&self, token: &str) -> Option<&CursorRecord> {
        self.entries.get(token)
    }
}

struct StagedClaim {
    names: HashSet<String>,
    contested: HashSet<String>,
}

struct DiscoveryRun {
    server_id: String,
    active: bool,
    /// Runs whose discovery lifetime overlapped this run (symmetric at registration).
    overlaps: HashSet<u64>,
    /// Names this server already owned when the run began; such ownership is never retracted.
    pre_owned: HashSet<String>,
    /// Names reconciled as contested during this run's overlap lifetime; a later commit in the
    /// same overlapping run must not republish them.
    contested: HashSet<String>,
}

struct DiscoveryState {
    /// Global (unpartitioned) server maps keyed by exact global server ID.
    maps: BTreeMap<String, ServerMap>,
    /// Project server maps keyed by `(canonical_cwd, effective ws- server ID)`.
    workspace_maps: BTreeMap<(PathBuf, String), ServerMap>,
    /// Immutable declaration/reference identity cache retained across disconnects and
    /// mode-only reloads. Contains no connection, attempt, generation or publication stamp;
    /// live runtime stamps are always read from `maps`.
    retained: BTreeMap<String, BTreeMap<String, PublishedTool>>,
    workspace_retained: BTreeMap<(PathBuf, String), BTreeMap<String, PublishedTool>>,
    tokens: BTreeMap<String, DeferredToolOwnerToken>,
    workspace_tokens: BTreeMap<(PathBuf, String), DeferredToolOwnerToken>,
    /// Concurrent discovery batches' staged names resolved together before any swap.
    staged_claims: BTreeMap<u64, StagedClaim>,
    next_claim_id: u64,
    /// Discovery-run cohort for lifetime-overlap reconciliation; completed runs are kept only
    /// while an active overlapping run can still refer to them (bounded, no unbounded history).
    runs: BTreeMap<u64, DiscoveryRun>,
    next_run_id: u64,
    cursors: CursorTable,
    evidence: EvidenceTable,
    next_publication_seq: u64,
}

impl DiscoveryState {
    fn publication_seq_vec(&self, canonical_cwd: Option<&Path>) -> Vec<(String, u64)> {
        let mut seq: Vec<(String, u64)> = self
            .maps
            .iter()
            .map(|(server_id, map)| (server_id.clone(), map.publication_seq))
            .collect();
        if let Some(cwd) = canonical_cwd {
            for ((map_cwd, server_id), map) in &self.workspace_maps {
                if map_cwd == cwd {
                    seq.push((
                        format!("{}\u{0}{}", cwd.to_string_lossy(), server_id),
                        map.publication_seq,
                    ));
                }
            }
        }
        seq
    }

    fn global_counts(&self, canonical_cwd: Option<&Path>) -> OmissionCounts {
        let mut total = OmissionCounts::default();
        for map in self.maps.values() {
            total.saturating_add_assign(&map.counts);
        }
        if let Some(cwd) = canonical_cwd {
            for ((map_cwd, _), map) in &self.workspace_maps {
                if map_cwd == cwd {
                    total.saturating_add_assign(&map.counts);
                }
            }
        }
        total
    }

    fn find_by_ref(&self, canonical_cwd: Option<&Path>, ref_id: &str) -> Option<(MapContext, PublishedTool)> {
        for map in self.maps.values() {
            if let Some(tool_name) = map.by_ref.get(ref_id) {
                if let Some(entry) = map.tools.get(tool_name) {
                    return Some((map_context(map), entry.clone()));
                }
            }
        }
        let cwd = canonical_cwd?;
        for ((map_cwd, _), map) in &self.workspace_maps {
            if map_cwd != cwd {
                continue;
            }
            if let Some(tool_name) = map.by_ref.get(ref_id) {
                if let Some(entry) = map.tools.get(tool_name) {
                    return Some((map_context(map), entry.clone()));
                }
            }
        }
        None
    }
}

fn map_context(map: &ServerMap) -> MapContext {
    MapContext {
        server_id: map.server_id.clone(),
        binding_identity_digest: map.binding_identity_digest.clone(),
        config_generation: map.config_generation,
        attempt_id: map.attempt_id,
        workspace: map.workspace.clone(),
    }
}

pub(crate) fn pin_matches(existing: Option<&WorkspaceToolPin>, current: &WorkspaceToolPin) -> bool {
    existing.is_some_and(|pin| {
        pin.canonical_cwd == current.canonical_cwd
            && pin.layer == current.layer
            && pin.pinned_revision == current.pinned_revision
            && pin.pinned_trust_generation == current.pinned_trust_generation
            && Arc::ptr_eq(&pin.pinned_layer, &current.pinned_layer)
    })
}

pub(crate) fn scope_canonical_cwd(scope: &Scope) -> Option<PathBuf> {
    scope
        .get_inherited::<SessionMeta>(&keys::SESSION_META)
        .ok()
        .flatten()
        .and_then(|meta| meta.directory)
}

#[derive(Clone)]
struct ProjectTarget {
    canonical_cwd: PathBuf,
    pin: WorkspaceToolPin,
}

struct DiscoveryRunGuard<'a> {
    discovery: &'a Discovery,
    run_id: u64,
}

impl Drop for DiscoveryRunGuard<'_> {
    fn drop(&mut self) {
        self.discovery.finish_discovery_run(self.run_id);
    }
}

/// Owning module handle for discovery, publication, VFS and selection authority (`MCP-API-03`).
pub struct Discovery {
    pub(crate) shared: Arc<McpShared>,
    pub(crate) deferred: DeferredToolSet,
    pub(crate) tool_registry: Arc<ToolRegistry>,
    root_scope: Scope,
    state: Mutex<DiscoveryState>,
    vfs_handle: OnceLock<Arc<McpVirtualFiles>>,
    self_ref: OnceLock<Weak<Discovery>>,
    pub(crate) catalog_seq: AtomicU64,
}

impl Discovery {
    pub fn new(
        shared: Arc<McpShared>,
        deferred: DeferredToolSet,
        tool_registry: Arc<ToolRegistry>,
        root_scope: Scope,
    ) -> Arc<Self> {
        let discovery = Arc::new(Self {
            shared,
            deferred,
            tool_registry,
            root_scope,
            state: Mutex::new(DiscoveryState {
                maps: BTreeMap::new(),
                workspace_maps: BTreeMap::new(),
                retained: BTreeMap::new(),
                workspace_retained: BTreeMap::new(),
                tokens: BTreeMap::new(),
                workspace_tokens: BTreeMap::new(),
                staged_claims: BTreeMap::new(),
                next_claim_id: 1,
                runs: BTreeMap::new(),
                next_run_id: 1,
                cursors: CursorTable::default(),
                evidence: EvidenceTable::default(),
                next_publication_seq: 1,
            }),
            vfs_handle: OnceLock::new(),
            self_ref: OnceLock::new(),
            catalog_seq: AtomicU64::new(1),
        });
        let _ = discovery.self_ref.set(Arc::downgrade(&discovery));
        discovery.shared.attach_discovery(Arc::downgrade(&discovery));
        discovery
    }

    pub(crate) async fn discover_workspace_and_publish(
        &self,
        canonical_cwd: &Path,
        server_id: &str,
        identity_digest: &str,
        config_generation: u64,
        attempt_id: u64,
        pin: WorkspaceToolPin,
        conn: &crate::transport::McpConnection,
        cancel: crate::transport::CancellationToken,
    ) -> CoreResult<bool> {
        if pin.canonical_cwd != canonical_cwd {
            return Ok(false);
        }
        let target = ProjectTarget {
            canonical_cwd: canonical_cwd.to_path_buf(),
            pin,
        };
        let mut restages_left = MAX_STAGE_RESTAGES;
        loop {
            if cancel.is_cancelled()
                || !self.project_batch_current(
                    &target,
                    server_id,
                    identity_digest,
                    config_generation,
                    attempt_id,
                    conn,
                )
            {
                return Ok(false);
            }
            let staged = self.stage_tools_list(conn, &cancel).await?;
            if self.project_batch_current(
                &target,
                server_id,
                identity_digest,
                config_generation,
                attempt_id,
                conn,
            ) {
                let (counts, candidates) =
                    filter_candidates(server_id, staged, &self.tool_registry, true);
                if self.commit_workspace_staged(
                    &target,
                    server_id,
                    identity_digest,
                    config_generation,
                    attempt_id,
                    conn,
                    counts,
                    candidates,
                    &cancel,
                )? {
                    return Ok(true);
                }
            }
            if restages_left > 0
                && !cancel.is_cancelled()
                && self.project_batch_current(
                    &target,
                    server_id,
                    identity_digest,
                    config_generation,
                    attempt_id,
                    conn,
                )
            {
                restages_left -= 1;
                continue;
            }
            return Ok(false);
        }
    }

    async fn stage_tools_list(
        &self,
        conn: &crate::transport::McpConnection,
        cancel: &crate::transport::CancellationToken,
    ) -> CoreResult<Vec<Value>> {
        let mut staged: Vec<Value> = Vec::new();
        let mut seen_cursors: HashSet<String> = HashSet::new();
        let mut next_cursor: Option<String> = None;
        for _page in 0..MAX_LIST_PAGES {
            if cancel.is_cancelled() || self.shared.is_stop_ingress() {
                return Err(fixed_error());
            }
            let params = match &next_cursor {
                None => serde_json::json!({}),
                Some(cursor) => serde_json::json!({ "cursor": cursor }),
            };
            let result = conn
                .request("tools/list", params, cancel.clone())
                .await
                .map_err(|_| fixed_error())?;
            let tools = result
                .get("tools")
                .and_then(Value::as_array)
                .ok_or_else(fixed_error)?;
            staged.extend(tools.iter().cloned());
            if staged.len() > MAX_LIST_ITEMS {
                return Err(fixed_error());
            }
            match result.get("nextCursor") {
                None | Some(Value::Null) => return Ok(staged),
                Some(Value::String(cursor)) => {
                    if cursor.is_empty()
                        || cursor.len() > MAX_CURSOR_BYTES
                        || !seen_cursors.insert(cursor.clone())
                    {
                        return Err(fixed_error());
                    }
                    next_cursor = Some(cursor.clone());
                }
                Some(_) => return Err(fixed_error()),
            }
        }
        Err(fixed_error())
    }

    fn project_batch_current(
        &self,
        target: &ProjectTarget,
        server_id: &str,
        identity_digest: &str,
        config_generation: u64,
        attempt_id: u64,
        conn: &crate::transport::McpConnection,
    ) -> bool {
        !self.shared.is_stop_ingress()
            && !self.root_scope.cancellation().is_cancelled()
            && self.shared.workspace_projection_live(
                &target.canonical_cwd,
                target.pin.layer,
                &target.pin,
            )
            && self
                .shared
                .workspace_is_server_enabled(&target.canonical_cwd, server_id)
            && self
                .shared
                .workspace_server_identity_digest(&target.canonical_cwd, server_id)
                .as_deref()
                == Some(identity_digest)
            && self
                .shared
                .scoped_live_connection(
                    Some(&target.canonical_cwd),
                    server_id,
                    config_generation,
                    attempt_id,
                )
                .is_some_and(|live| std::ptr::eq(live.as_ref(), conn))
    }


    pub async fn discover_and_publish(
        &self,
        server_id: &str,
        identity_digest: &str,
        _config_generation: u64,
        attempt_id: u64,
        conn: &crate::transport::McpConnection,
        cancel: crate::transport::CancellationToken,
    ) -> CoreResult<bool> {
        // Register the discovery run before any list I/O so overlapping discovery lifetimes
        // are known even when one run commits before the other stages its names.
        let run_id = self.begin_discovery_run(server_id);
        let _run_guard = DiscoveryRunGuard { discovery: self, run_id };
        // Config reloads bump `config_generation` and restamp unchanged-connection slots.
        // A batch staged across such an edit is never committed with its stale generation;
        // instead restage event-driven on the live generation and same live connection
        // (MCP-API-03 `(binding_identity_digest, config_generation, attempt_id)` currency).
        let mut restages_left = MAX_STAGE_RESTAGES;
        loop {
            if cancel.is_cancelled() || self.shared.is_stop_ingress() {
                return Ok(false);
            }
            let target_generation = self.shared.config_generation();
            if !self.batch_current(
                server_id,
                identity_digest,
                target_generation,
                attempt_id,
                conn,
            ) {
                return Ok(false);
            }
            // Stage full tools/list privately; any page/cap failure drops everything.
            let mut staged: Vec<Value> = Vec::new();
            let mut seen_cursors: HashSet<String> = HashSet::new();
            let mut next_cursor: Option<String> = None;
            let mut completed = false;
            for _page in 0..MAX_LIST_PAGES {
                if cancel.is_cancelled() || self.shared.is_stop_ingress() {
                    return Ok(false);
                }
                let params = match &next_cursor {
                    None => serde_json::json!({}),
                    Some(cursor) => serde_json::json!({ "cursor": cursor }),
                };
                let result = conn
                    .request("tools/list", params, cancel.clone())
                    .await
                    .map_err(|_| fixed_error())?;
                let tools = result
                    .get("tools")
                    .and_then(Value::as_array)
                    .ok_or_else(fixed_error)?;
                staged.extend(tools.iter().cloned());
                if staged.len() > MAX_LIST_ITEMS {
                    return Err(fixed_error());
                }
                match result.get("nextCursor") {
                    None | Some(Value::Null) => {
                        completed = true;
                        break;
                    }
                    Some(Value::String(cursor)) => {
                        if cursor.is_empty()
                            || cursor.len() > MAX_CURSOR_BYTES
                            || !seen_cursors.insert(cursor.clone())
                        {
                            return Err(fixed_error());
                        }
                        next_cursor = Some(cursor.clone());
                    }
                    Some(_) => return Err(fixed_error()),
                }
            }
            if !completed {
                return Err(fixed_error());
            }
            if self.batch_current(
                server_id,
                identity_digest,
                target_generation,
                attempt_id,
                conn,
            ) {
                let (counts, candidates) =
                    filter_candidates(server_id, staged, &self.tool_registry, false);
                let claim_names: HashSet<String> =
                    candidates.iter().map(|c| c.name.clone()).collect();
                let claim_id = self.register_staged_claim(server_id, claim_names);
                if cancel.is_cancelled() || self.shared.is_stop_ingress() {
                    self.release_staged_claim(claim_id);
                    return Ok(false);
                }
                match self.commit_staged(
                    server_id,
                    identity_digest,
                    target_generation,
                    attempt_id,
                    conn,
                    counts,
                    candidates,
                    claim_id,
                    run_id,
                ) {
                    Ok(true) => return Ok(true),
                    Err(error) => return Err(error),
                    Ok(false) => {}
                }
            }
            // Generation changed (or batch went stale) before commit: restage only while the
            // exact same connection/attempt is still live at the current generation.
            if restages_left > 0
                && !cancel.is_cancelled()
                && !self.shared.is_stop_ingress()
                && self.batch_current(
                    server_id,
                    identity_digest,
                    self.shared.config_generation(),
                    attempt_id,
                    conn,
                )
            {
                restages_left -= 1;
                continue;
            }
            return Ok(false);
        }
    }

    fn begin_discovery_run(&self, server_id: &str) -> u64 {
        let _fence = self.shared.mutation_fence();
        let mut state = lock_sync(&self.state);
        let id = state.next_run_id;
        state.next_run_id = state.next_run_id.wrapping_add(1);
        let pre_owned = state
            .maps
            .get(server_id)
            .map(|map| map.tools.keys().cloned().collect())
            .unwrap_or_default();
        let active_ids: Vec<u64> = state
            .runs
            .iter()
            .filter(|(_, run)| run.active)
            .map(|(id, _)| *id)
            .collect();
        let mut overlaps = HashSet::new();
        let mut contested = HashSet::new();
        for other_id in active_ids {
            overlaps.insert(other_id);
            if let Some(other) = state.runs.get_mut(&other_id) {
                other.overlaps.insert(id);
                contested.extend(other.contested.iter().cloned());
            }
        }
        state.runs.insert(
            id,
            DiscoveryRun {
                server_id: server_id.to_owned(),
                active: true,
                overlaps,
                pre_owned,
                contested,
            },
        );
        id
    }

    fn finish_discovery_run(&self, run_id: u64) {
        let _fence = self.shared.mutation_fence();
        let mut state = lock_sync(&self.state);
        if let Some(run) = state.runs.get_mut(&run_id) {
            run.active = false;
        }
        let referenced: HashSet<u64> = state
            .runs
            .values()
            .filter(|run| run.active)
            .flat_map(|run| run.overlaps.iter().copied())
            .collect();
        state.runs.retain(|id, run| run.active || referenced.contains(id));
        let existing: HashSet<u64> = state.runs.keys().copied().collect();
        for run in state.runs.values_mut() {
            run.overlaps.retain(|id| existing.contains(id));
        }
    }

    fn batch_current(
        &self,
        server_id: &str,
        identity_digest: &str,
        config_generation: u64,
        attempt_id: u64,
        conn: &crate::transport::McpConnection,
    ) -> bool {
        // `MCP-API-03` / `MCP-INV-03`: the captured config generation itself must still be
        // current and match the live connection slot's generation and attempt.
        config_generation == self.shared.config_generation()
            && self.shared.is_server_enabled(server_id)
            && self.shared.is_server_unfenced(server_id)
            && !self.shared.is_stop_ingress()
            && !self.root_scope.cancellation().is_cancelled()
            && self.shared.server_identity_digest(server_id).as_deref() == Some(identity_digest)
            && self
                .shared
                .live_connection(server_id, config_generation, attempt_id)
                .is_some_and(|live| std::ptr::eq(live.as_ref(), conn))
    }

    /// Registers a staged batch's candidate names before any serialized swap so concurrent
    /// claimants resolve together and contested names are omitted from every claimant.
    fn register_staged_claim(&self, _server_id: &str, names: HashSet<String>) -> u64 {
        let _fence = self.shared.mutation_fence();
        let mut state = lock_sync(&self.state);
        let id = state.next_claim_id;
        state.next_claim_id = state.next_claim_id.wrapping_add(1);
        // Record overlap conflict evidence on BOTH claims at registration, so either claim
        // retains it if the other releases/cancels before the remaining claim commits.
        let mut contested = HashSet::new();
        let existing_ids: Vec<u64> = state.staged_claims.keys().copied().collect();
        for existing_id in existing_ids {
            if let Some(existing) = state.staged_claims.get_mut(&existing_id) {
                let overlap: Vec<String> = existing.names.intersection(&names).cloned().collect();
                for name in overlap {
                    contested.insert(name.clone());
                    existing.contested.insert(name);
                }
            }
        }
        state.staged_claims.insert(id, StagedClaim { names, contested });
        id
    }

    fn release_staged_claim(&self, claim_id: u64) {
        let _fence = self.shared.mutation_fence();
        lock_sync(&self.state).staged_claims.remove(&claim_id);
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_staged(
        &self,
        server_id: &str,
        identity_digest: &str,
        config_generation: u64,
        attempt_id: u64,
        conn: &crate::transport::McpConnection,
        counts: OmissionCounts,
        candidates: Vec<Candidate>,
        claim_id: u64,
        run_id: u64,
    ) -> CoreResult<bool> {
        // Serialize claim resolution, replace_owner and map/retained swap; never holds map
        // locks across replace_owner or any `.await`.
        let _fence = self.shared.mutation_fence();
        let outcome = self.commit_staged_locked(
            server_id,
            identity_digest,
            config_generation,
            attempt_id,
            conn,
            counts,
            candidates,
            claim_id,
            run_id,
        );
        lock_sync(&self.state).staged_claims.remove(&claim_id);
        outcome
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_staged_locked(
        &self,
        server_id: &str,
        identity_digest: &str,
        config_generation: u64,
        attempt_id: u64,
        conn: &crate::transport::McpConnection,
        mut counts: OmissionCounts,
        mut candidates: Vec<Candidate>,
        claim_id: u64,
        run_id: u64,
    ) -> CoreResult<bool> {
        if !self.batch_current(server_id, identity_digest, config_generation, attempt_id, conn) {
            return Ok(false);
        }
        let candidate_names: HashSet<String> =
            candidates.iter().map(|candidate| candidate.name.clone()).collect();

        let (
            previous,
            own_retained,
            token,
            claim_conflicts,
            other_owned,
            retract_by_server,
        ) = {
            let mut state = lock_sync(&self.state);
            let previous = state.maps.get(server_id).map(|map| {
                let mut refs = BTreeMap::new();
                for (name, entry) in &map.tools {
                    refs.insert(name.clone(), entry.clone());
                }
                refs
            });
            let own_retained = state.retained.get(server_id).cloned();
            let existing_token = state.tokens.get(server_id).cloned();
            let token = match existing_token {
                Some(token) => token,
                None => {
                    let token = self.deferred.create_owner();
                    state.tokens.insert(server_id.to_owned(), token.clone());
                    token
                }
            };

            // Concurrent staged claims: omit contested names from all claimants.
            let mut claim_conflicts = HashSet::new();
            let own_names = state
                .staged_claims
                .get(&claim_id)
                .map(|claim| claim.names.clone())
                .unwrap_or_default();
            if let Some(own) = state.staged_claims.get(&claim_id) {
                claim_conflicts.extend(own.contested.iter().cloned());
            }
            let other_claim_ids: Vec<u64> = state
                .staged_claims
                .keys()
                .copied()
                .filter(|other| *other != claim_id)
                .collect();
            for other_id in other_claim_ids {
                if let Some(other) = state.staged_claims.get_mut(&other_id) {
                    let overlap: Vec<String> =
                        other.names.intersection(&own_names).cloned().collect();
                    for name in overlap {
                        claim_conflicts.insert(name.clone());
                        other.contested.insert(name);
                    }
                }
            }

            let mut other_owned = HashSet::new();
            for (other_server, map) in &state.maps {
                if other_server != server_id {
                    for name in map.tools.keys() {
                        other_owned.insert(name.clone());
                    }
                }
            }

            // Reconciliation for runs whose lifetimes overlapped this discovery: a name newly
            // published by an overlapping server (not pre-owned before that run) is retracted
            // from that claimant as well as omitted here; pre-existing owners are never evicted.
            let mut retract_by_server: BTreeMap<String, HashSet<String>> = BTreeMap::new();
            if let Some(run) = state.runs.get(&run_id) {
                let overlap_ids: Vec<u64> = run.overlaps.iter().copied().collect();
                for other_id in overlap_ids {
                    let Some(other_run) = state.runs.get(&other_id) else {
                        continue;
                    };
                    if other_run.server_id == server_id {
                        continue;
                    }
                    let Some(other_map) = state.maps.get(&other_run.server_id) else {
                        continue;
                    };
                    let names = retract_by_server
                        .entry(other_run.server_id.clone())
                        .or_default();
                    for name in &candidate_names {
                        if other_map.tools.contains_key(name)
                            && !other_run.pre_owned.contains(name)
                        {
                            names.insert(name.clone());
                        }
                    }
                }
            }
            (
                previous,
                own_retained,
                token,
                claim_conflicts,
                other_owned,
                retract_by_server,
            )
        };
        let retract_all: HashSet<String> = retract_by_server
            .values()
            .flat_map(|names| names.iter().cloned())
            .collect();
        let run_conflicts: HashSet<String> = {
            let state = lock_sync(&self.state);
            state
                .runs
                .get(&run_id)
                .map(|run| run.contested.clone())
                .unwrap_or_default()
        };
        if !retract_all.is_empty() {
            let mut state = lock_sync(&self.state);
            let mut target_ids: Vec<u64> = state
                .runs
                .get(&run_id)
                .map(|run| run.overlaps.iter().copied().collect())
                .unwrap_or_default();
            target_ids.push(run_id);
            for target_id in target_ids {
                if let Some(run) = state.runs.get_mut(&target_id) {
                    run.contested.extend(retract_all.iter().cloned());
                }
            }
        }

        let deferred_names: HashSet<String> = candidates
            .iter()
            .filter(|candidate| self.deferred.get(&candidate.name).is_some())
            .map(|candidate| candidate.name.clone())
            .collect();
        // Only names currently owned by this server (live map) count as its previous names;
        // retained names from a disconnect are not ownership and cannot mask a foreign owner.
        let own_previous_names: HashSet<String> = previous
            .as_ref()
            .map(|map| map.keys().cloned().collect())
            .unwrap_or_default();

        let mut kept = Vec::new();
        for candidate in candidates.drain(..) {
            let cross_owner_map_collision = other_owned.contains(&candidate.name);
            let concurrent_claim_collision = claim_conflicts.contains(&candidate.name);
            let overlap_reconciliation_collision = retract_all.contains(&candidate.name);
            let run_conflict_collision = run_conflicts.contains(&candidate.name);
            let foreign_deferred_collision = deferred_names.contains(&candidate.name)
                && !own_previous_names.contains(&candidate.name);
            if cross_owner_map_collision
                || concurrent_claim_collision
                || overlap_reconciliation_collision
                || run_conflict_collision
                || foreign_deferred_collision
            {
                counts.collision = counts.collision.saturating_add(1);
            } else {
                kept.push(candidate);
            }
        }

        if !self.batch_current(server_id, identity_digest, config_generation, attempt_id, conn) {
            return Ok(false);
        }

        for (other_server, names) in &retract_by_server {
            self.retract_names_locked(other_server, names);
        }

        let mut tools = BTreeMap::new();
        let mut declarations = Vec::with_capacity(kept.len());
        for candidate in kept {
            let reused = previous
                .as_ref()
                .and_then(|prev| prev.get(&candidate.name))
                .or_else(|| own_retained.as_ref().and_then(|retained| retained.get(&candidate.name)))
                .filter(|prev_entry| {
                    // Reuse only the immutable declaration/reference identity (same server,
                    // name, digest and definition). Runtime stamp/connection/attempt always
                    // come from the live ServerMap, never from retained state.
                    prev_entry.server_id == server_id
                        && prev_entry.tool_name == candidate.name
                        && prev_entry.tool_digest == candidate.tool_digest
                        && prev_entry.declaration.definition() == &candidate.definition
                });
            if let Some(prev_entry) = reused {
                tools.insert(
                    candidate.name.clone(),
                    PublishedTool {
                        server_id: server_id.to_owned(),
                        tool_name: candidate.name.clone(),
                        raw_tool_name: candidate.raw_name.clone(),
                        workspace: None,
                        description: candidate.description.clone(),
                        declaration: prev_entry.declaration.clone(),
                        reference: prev_entry.reference.clone(),
                        ref_id: prev_entry.ref_id.clone(),
                        tool_digest: candidate.tool_digest,
                    },
                );
                declarations.push(prev_entry.declaration.clone());
                continue;
            }

            let tool = Arc::new(McpTool::new(
                Arc::clone(&self.shared),
                self.self_weak(),
                self.deferred.clone(),
                Arc::clone(&self.tool_registry),
                server_id.to_owned(),
                candidate.name.clone(),
                candidate.definition.clone(),
                candidate.raw_name.clone(),
                None,
            ));
            let Ok(declaration) = DeferredToolDeclaration::new(tool.clone(), candidate.definition.clone())
            else {
                // Candidate failed declaration construction at assembly: omit defensively.
                counts.invalid_schema = counts.invalid_schema.saturating_add(1);
                continue;
            };
            tool.set_bound_version(declaration.version());
            let ref_id = fresh_hex_id();
            let reference = format!("mcp://tools/{ref_id}");
            declarations.push(declaration.clone());
            tools.insert(
                candidate.name.clone(),
                PublishedTool {
                    server_id: server_id.to_owned(),
                    tool_name: candidate.name,
                    raw_tool_name: candidate.raw_name,
                    workspace: None,
                    description: candidate.description,
                    declaration,
                    reference,
                    ref_id,
                    tool_digest: candidate.tool_digest,
                },
            );
        }

        // Stamp the verified batch generation under the mutation fence (`batch_current`
        // above proved it equals `shared.config_generation()` and cannot change under fence).
        let generation = config_generation;
        match self
            .deferred
            .replace_owner(&self.tool_registry, &token, declarations)
        {
            Ok(next_token) => {
                let mut state = lock_sync(&self.state);
                state.tokens.insert(server_id.to_owned(), next_token);
                let publication_seq = state.next_publication_seq;
                state.next_publication_seq = state.next_publication_seq.saturating_add(1);
                let retained_tools: BTreeMap<String, PublishedTool> = tools
                    .iter()
                    .map(|(name, entry)| (name.clone(), entry.clone()))
                    .collect();
                state.retained.insert(server_id.to_owned(), retained_tools);
                let global_names: HashSet<String> = tools.keys().cloned().collect();
                let mut map = ServerMap {
                    server_id: server_id.to_owned(),
                    binding_identity_digest: identity_digest.to_owned(),
                    config_generation: generation,
                    attempt_id,
                    publication_seq,
                    counts,
                    tools: BTreeMap::new(),
                    by_ref: BTreeMap::new(),
                    workspace: None,
                };
                for (_, entry) in tools {
                    map.insert(entry);
                }
                state.maps.insert(server_id.to_owned(), map);
                drop(state);
                self.cutover_project_aliases_for_global(&global_names);
                self.catalog_seq.fetch_add(1, Ordering::Relaxed);
                Ok(true)
            }
            Err(error) => {
                // Fail closed: drop map entry at once and best-effort clear this owner only.
                {
                    let mut state = lock_sync(&self.state);
                    state.maps.remove(server_id);
                    self.catalog_seq.fetch_add(1, Ordering::Relaxed);
                }
                let clear_token = {
                    let state = lock_sync(&self.state);
                    state.tokens.get(server_id).cloned()
                };
                if let Some(latest) = clear_token {
                    let result = self.deferred.replace_owner(
                        &self.tool_registry,
                        &latest,
                        Vec::new(),
                    );
                    if let Ok(next) = result {
                        let mut state = lock_sync(&self.state);
                        state.tokens.insert(server_id.to_owned(), next);
                    }
                }
                Err(error)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_workspace_staged(
        &self,
        target: &ProjectTarget,
        server_id: &str,
        identity_digest: &str,
        config_generation: u64,
        attempt_id: u64,
        conn: &crate::transport::McpConnection,
        mut counts: OmissionCounts,
        candidates: Vec<Candidate>,
        cancel: &crate::transport::CancellationToken,
    ) -> CoreResult<bool> {
        let _fence = self.shared.mutation_fence();
        if cancel.is_cancelled()
            || !self.project_batch_current(
                target,
                server_id,
                identity_digest,
                config_generation,
                attempt_id,
                conn,
            )
        {
            return Ok(false);
        }
        let map_key = (target.canonical_cwd.clone(), server_id.to_owned());
        let (previous, own_retained, token, other_owned, global_owned, retract_other) = {
            let mut state = lock_sync(&self.state);
            let previous = state
                .workspace_maps
                .get(&map_key)
                .map(|map| map.tools.clone());
            let own_retained = state.workspace_retained.get(&map_key).cloned();
            let token = match state.workspace_tokens.get(&map_key).cloned() {
                Some(token) => token,
                None => {
                    let token = self.deferred.create_scoped_owner(&target.canonical_cwd);
                    state
                        .workspace_tokens
                        .insert(map_key.clone(), token.clone());
                    token
                }
            };
            let mut other_owned = HashSet::new();
            let mut retract_other: Vec<(String, HashSet<String>)> = Vec::new();
            for (other_key, map) in &state.workspace_maps {
                if other_key.0 == target.canonical_cwd && *other_key != map_key {
                    for name in map.tools.keys() {
                        other_owned.insert(name.clone());
                        retract_other.push((
                            other_key.1.clone(),
                            HashSet::from([name.clone()]),
                        ));
                    }
                }
            }
            // Retraction list is filtered to this batch's candidate names below.
            let candidate_names: HashSet<String> =
                candidates.iter().map(|candidate| candidate.name.clone()).collect();
            retract_other.retain(|(_, names)| !names.is_disjoint(&candidate_names));
            // Global unpartitioned owners and all currently published global MCP maps win.
            let global_owned: HashSet<String> = state
                .maps
                .values()
                .flat_map(|map| map.tools.keys().cloned())
                .collect();
            (previous, own_retained, token, other_owned, global_owned, retract_other)
        };

        // Merge multi-name retract lists per peer server so each owner's batch is issued once.
        let retract_ids: HashSet<String> = retract_other
            .iter()
            .map(|(id, _)| id.clone())
            .collect();
        for other_server in retract_ids {
            let names: HashSet<String> = retract_other
                .iter()
                .filter(|(id, _)| *id == other_server)
                .flat_map(|(_, names)| names.iter().cloned())
                .collect();
            self.retract_workspace_names_locked(&target.canonical_cwd, &other_server, &names);
        }

        let mut kept = Vec::new();
        for candidate in candidates {
            if other_owned.contains(&candidate.name)
                || global_owned.contains(&candidate.name)
                || self.deferred.get(&candidate.name).is_some()
            {
                counts.collision = counts.collision.saturating_add(1);
            } else {
                kept.push(candidate);
            }
        }

        if !self.project_batch_current(
            target,
            server_id,
            identity_digest,
            config_generation,
            attempt_id,
            conn,
        ) {
            return Ok(false);
        }

        let mut tools = BTreeMap::new();
        let mut declarations = Vec::with_capacity(kept.len());
        for candidate in kept {
            let reused = previous
                .as_ref()
                .and_then(|prev| prev.get(&candidate.name))
                .or_else(|| own_retained.as_ref().and_then(|retained| retained.get(&candidate.name)))
                .filter(|prev_entry| {
                    prev_entry.server_id == server_id
                        && prev_entry.tool_name == candidate.name
                        && prev_entry.raw_tool_name == candidate.raw_name
                        && pin_matches(prev_entry.workspace.as_ref(), &target.pin)
                        && prev_entry.tool_digest == candidate.tool_digest
                        && prev_entry.declaration.definition() == &candidate.definition
                });
            if let Some(prev_entry) = reused {
                tools.insert(
                    candidate.name.clone(),
                    PublishedTool {
                        server_id: server_id.to_owned(),
                        tool_name: candidate.name.clone(),
                        raw_tool_name: candidate.raw_name.clone(),
                        workspace: Some(target.pin.clone()),
                        description: candidate.description.clone(),
                        declaration: prev_entry.declaration.clone(),
                        reference: prev_entry.reference.clone(),
                        ref_id: prev_entry.ref_id.clone(),
                        tool_digest: candidate.tool_digest,
                    },
                );
                declarations.push(prev_entry.declaration.clone());
                continue;
            }

            let tool = Arc::new(McpTool::new(
                Arc::clone(&self.shared),
                self.self_weak(),
                self.deferred.clone(),
                Arc::clone(&self.tool_registry),
                server_id.to_owned(),
                candidate.name.clone(),
                candidate.definition.clone(),
                candidate.raw_name.clone(),
                Some(target.pin.clone()),
            ));
            let Ok(declaration) = DeferredToolDeclaration::new(tool.clone(), candidate.definition.clone())
            else {
                counts.invalid_schema = counts.invalid_schema.saturating_add(1);
                continue;
            };
            tool.set_bound_version(declaration.version());
            let ref_id = fresh_hex_id();
            let reference = format!("mcp://tools/{ref_id}");
            declarations.push(declaration.clone());
            tools.insert(
                candidate.name.clone(),
                PublishedTool {
                    server_id: server_id.to_owned(),
                    tool_name: candidate.name,
                    raw_tool_name: candidate.raw_name,
                    workspace: Some(target.pin.clone()),
                    description: candidate.description,
                    declaration,
                    reference,
                    ref_id,
                    tool_digest: candidate.tool_digest,
                },
            );
        }

        match self
            .deferred
            .replace_owner(&self.tool_registry, &token, declarations)
        {
            Ok(next_token) => {
                let mut state = lock_sync(&self.state);
                state
                    .workspace_tokens
                    .insert(map_key.clone(), next_token);
                let publication_seq = state.next_publication_seq;
                state.next_publication_seq = state.next_publication_seq.saturating_add(1);
                state
                    .workspace_retained
                    .insert(map_key.clone(), tools.clone());
                let mut map = ServerMap {
                    server_id: server_id.to_owned(),
                    binding_identity_digest: identity_digest.to_owned(),
                    config_generation,
                    attempt_id,
                    publication_seq,
                    counts,
                    tools: BTreeMap::new(),
                    by_ref: BTreeMap::new(),
                    workspace: Some(target.pin.clone()),
                };
                for (_, entry) in tools {
                    map.insert(entry);
                }
                state.workspace_maps.insert(map_key, map);
                drop(state);
                self.catalog_seq.fetch_add(1, Ordering::Relaxed);
                Ok(true)
            }
            Err(error) => {
                self.clear_workspace_server_locked(&target.canonical_cwd, server_id, true);
                Err(error)
            }
        }
    }

    /// Late-global cutover: remove only colliding `ws-<raw>` aliases from affected project
    /// owners while retaining every non-colliding tool of the same server and workspace.
    fn cutover_project_aliases_for_global(&self, global_names: &HashSet<String>) {
        if global_names.is_empty() {
            return;
        }
        let targets: Vec<(PathBuf, String, HashSet<String>)> = {
            let state = lock_sync(&self.state);
            state
                .workspace_maps
                .iter()
                .filter_map(|((cwd, server_id), map)| {
                    let names: HashSet<String> =
                        map.tools.keys().filter(|name| global_names.contains(*name)).cloned().collect();
                    (!names.is_empty()).then(|| (cwd.clone(), server_id.clone(), names))
                })
                .collect()
        };
        for (cwd, server_id, names) in targets {
            self.retract_workspace_names_locked(&cwd, &server_id, &names);
        }
    }

    /// Reconciles all currently published global names against project aliases (callable on
    /// reconnect/reconcile hints without waiting for another global discovery batch).
    #[allow(dead_code)]
    pub(crate) fn reconcile_global_project_collisions(&self) {
        let _fence = self.shared.mutation_fence();
        let names: HashSet<String> = {
            let state = lock_sync(&self.state);
            state
                .maps
                .values()
                .flat_map(|map| map.tools.keys().cloned())
                .collect()
        };
        self.cutover_project_aliases_for_global(&names);
    }

    pub fn clear_workspace_server(&self, canonical_cwd: &Path, server_id: &str) {
        let _fence = self.shared.mutation_fence();
        self.clear_workspace_server_locked(canonical_cwd, server_id, false);
    }

    pub fn clear_workspace(&self, canonical_cwd: &Path) {
        let _fence = self.shared.mutation_fence();
        let ids: Vec<String> = {
            let state = lock_sync(&self.state);
            state
                .workspace_maps
                .keys()
                .filter(|(cwd, _)| cwd == canonical_cwd)
                .map(|(_, server_id)| server_id.clone())
                .collect()
        };
        for server_id in ids {
            self.clear_workspace_server_locked(canonical_cwd, &server_id, true);
        }
    }

    fn clear_workspace_server_locked(
        &self,
        canonical_cwd: &Path,
        server_id: &str,
        drop_retained: bool,
    ) {
        let key = (canonical_cwd.to_path_buf(), server_id.to_owned());
        let (had_map, token) = {
            let mut state = lock_sync(&self.state);
            let removed = state.workspace_maps.remove(&key).is_some();
            if drop_retained {
                state.workspace_retained.remove(&key);
            }
            (removed, state.workspace_tokens.get(&key).cloned())
        };
        if had_map {
            self.catalog_seq.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(token) = token {
            if let Ok(next) = self
                .deferred
                .replace_owner(&self.tool_registry, &token, Vec::new())
            {
                let mut state = lock_sync(&self.state);
                state.workspace_tokens.insert(key, next);
            }
        }
    }

    fn retract_workspace_names_locked(
        &self,
        canonical_cwd: &Path,
        server_id: &str,
        names: &HashSet<String>,
    ) {
        if names.is_empty() {
            return;
        }
        let key = (canonical_cwd.to_path_buf(), server_id.to_owned());
        let (token, declarations) = {
            let mut state = lock_sync(&self.state);
            let next_seq = state.next_publication_seq;
            let removed_result: Option<(BTreeMap<String, PublishedTool>, Vec<DeferredToolDeclaration>)> = (|| {
                let map = state.workspace_maps.get_mut(&key)?;
                let mut removed_refs = Vec::new();
                let mut removed_count = 0u64;
                for name in names {
                    if let Some(removed) = map.tools.remove(name) {
                        removed_refs.push(removed.ref_id);
                        removed_count = removed_count.saturating_add(1);
                    }
                }
                if removed_count == 0 {
                    return None;
                }
                for ref_id in removed_refs {
                    map.by_ref.remove(&ref_id);
                }
                map.counts.collision = map.counts.collision.saturating_add(removed_count);
                map.publication_seq = next_seq;
                let declarations = map
                    .tools
                    .values()
                    .map(|entry| entry.declaration.clone())
                    .collect();
                Some((map.tools.clone(), declarations))
            })();
            let Some((tools_snapshot, declarations)) = removed_result else {
                return;
            };
            state.next_publication_seq = next_seq.saturating_add(1);
            state
                .workspace_retained
                .insert(key.clone(), tools_snapshot);
            let token = state.workspace_tokens.get(&key).cloned();
            (token, declarations)
        };
        if let Some(token) = token {
            match self
                .deferred
                .replace_owner(&self.tool_registry, &token, declarations)
            {
                Ok(next) => {
                    let mut state = lock_sync(&self.state);
                    state.workspace_tokens.insert(key, next);
                }
                Err(_) => {
                    self.clear_workspace_server_locked(canonical_cwd, server_id, false);
                    return;
                }
            }
        }
        self.catalog_seq.fetch_add(1, Ordering::Relaxed);
    }

    fn self_weak(&self) -> Weak<Discovery> {
        // Discovery is always held inside an Arc (constructor returns Arc<Self>); recover via
        // OnceLock-registered weak self reference if installed, otherwise fall back to registry
        // weak lookup populated by Discovery::attach_self on construction.
        self.self_ref
            .get()
            .cloned()
            .unwrap_or_else(Weak::new)
    }

    /// Removes contested names from an overlapping claimant's live map/root declarations and
    /// its retained identity (fence held). Never used for a pre-existing foreign owner.
    fn retract_names_locked(&self, server_id: &str, names: &HashSet<String>) {
        if names.is_empty() {
            return;
        }
        let (token, declarations) = {
            let mut state = lock_sync(&self.state);
            let next_seq = state.next_publication_seq;
            let (tools_snapshot, declarations) = {
                let Some(map) = state.maps.get_mut(server_id) else {
                    return;
                };
                let mut removed_refs = Vec::new();
                let mut removed_count = 0u64;
                for name in names {
                    if let Some(removed) = map.tools.remove(name) {
                        removed_refs.push(removed.ref_id);
                        removed_count = removed_count.saturating_add(1);
                    }
                }
                if removed_count == 0 {
                    return;
                }
                for ref_id in removed_refs {
                    map.by_ref.remove(&ref_id);
                }
                map.counts.collision = map.counts.collision.saturating_add(removed_count);
                map.publication_seq = next_seq;
                let declarations: Vec<DeferredToolDeclaration> = map
                    .tools
                    .values()
                    .map(|entry| entry.declaration.clone())
                    .collect();
                (map.tools.clone(), declarations)
            };
            state.next_publication_seq = next_seq.saturating_add(1);
            state.retained.insert(server_id.to_owned(), tools_snapshot);
            let token = state.tokens.get(server_id).cloned();
            (token, declarations)
        };
        if let Some(token) = token {
            match self
                .deferred
                .replace_owner(&self.tool_registry, &token, declarations)
            {
                Ok(next) => {
                    let mut state = lock_sync(&self.state);
                    state.tokens.insert(server_id.to_owned(), next);
                }
                Err(_) => {
                    self.clear_server_locked(server_id, false);
                    return;
                }
            }
        }
        self.catalog_seq.fetch_add(1, Ordering::Relaxed);
    }

    pub fn clear_server(&self, server_id: &str) {
        let _fence = self.shared.mutation_fence();
        self.clear_server_locked(server_id, false);
    }

    fn clear_server_locked(&self, server_id: &str, drop_retained: bool) {
        let (had_map, token) = {
            let mut state = lock_sync(&self.state);
            let removed = state.maps.remove(server_id).is_some();
            if drop_retained {
                state.retained.remove(server_id);
            }
            (removed, state.tokens.get(server_id).cloned())
        };
        if had_map {
            self.catalog_seq.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(token) = token {
            if let Ok(next) = self
                .deferred
                .replace_owner(&self.tool_registry, &token, Vec::new())
            {
                let mut state = lock_sync(&self.state);
                state.tokens.insert(server_id.to_owned(), next);
            }
        }
    }

    /// Reconciles publication state with a config edit under the already-held mutation fence.
    ///
    /// Sensitive reset/removal edits fail closed (drop map + declarations/retained identity);
    /// reconnect edits clear the live map but keep retained declaration/ref identity; kept
    /// servers only restamp `config_generation` so unchanged refs/declarations stay live.
    pub(crate) fn on_config_applied_locked(&self, change: &ConfigApply) {
        let mut clear_tokens = Vec::new();
        {
            let mut state = lock_sync(&self.state);
            for id in &change.reset_ids {
                state.retained.remove(id);
            }
            for id in change.reset_ids.iter().chain(change.reconnect_ids.iter()) {
                if state.maps.remove(id).is_some() {
                    self.catalog_seq.fetch_add(1, Ordering::Relaxed);
                }
                if let Some(token) = state.tokens.get(id).cloned() {
                    clear_tokens.push((id.clone(), token));
                }
            }
            for id in &change.restamp_ids {
                if let Some(map) = state.maps.get_mut(id) {
                    map.config_generation = change.generation;
                }
            }
        }
        for (id, token) in clear_tokens {
            if let Ok(next) = self
                .deferred
                .replace_owner(&self.tool_registry, &token, Vec::new())
            {
                let mut state = lock_sync(&self.state);
                state.tokens.insert(id, next);
            }
        }
    }

    pub fn published_tool_server(&self, name: &str) -> Option<String> {
        let state = lock_sync(&self.state);
        for (server_id, map) in &state.maps {
            if map.tools.contains_key(name) {
                return Some(server_id.clone());
            }
        }
        None
    }

    pub fn tool_mode_for(&self, name: &str, global_default: DeferredToolMode) -> DeferredToolMode {
        match self.published_tool_server(name) {
            Some(server_id) => self
                .shared
                .server_effective_tool_mode(&server_id)
                .unwrap_or(global_default),
            None => global_default,
        }
    }

    pub(crate) fn tool_mode_for_scope(
        &self,
        scope: &Scope,
        name: &str,
        global_default: DeferredToolMode,
    ) -> DeferredToolMode {
        if let Some(server_id) = self.published_tool_server(name) {
            return self
                .shared
                .server_effective_tool_mode(&server_id)
                .unwrap_or(global_default);
        }
        let Some(cwd) = scope_canonical_cwd(scope) else {
            return global_default;
        };
        let owner: Option<String> = {
            let state = lock_sync(&self.state);
            state.workspace_maps.iter().find_map(|((map_cwd, _), map)| {
                (map_cwd == &cwd && map.tools.contains_key(name))
                    .then(|| map.server_id.clone())
            })
        };
        match owner {
            Some(server_id) => self
                .shared
                .workspace_server_effective_tool_mode(&cwd, &server_id)
                .unwrap_or(global_default),
            None => global_default,
        }
    }

    pub fn virtual_file_provider(self: &Arc<Self>) -> Arc<dyn VirtualFileProvider> {
        self.vfs_arc() as Arc<dyn VirtualFileProvider>
    }

    pub fn selection_authority(
        self: &Arc<Self>,
    ) -> Arc<dyn rcode_protocol::DeferredToolSelectionAuthority> {
        self.vfs_arc() as Arc<dyn rcode_protocol::DeferredToolSelectionAuthority>
    }

    pub fn prompt_provider(&self) -> Arc<dyn SystemPromptProvider> {
        Arc::new(crate::prompt::McpUsagePrompt::new())
    }

    fn vfs_arc(self: &Arc<Self>) -> Arc<McpVirtualFiles> {
        self.vfs_handle
            .get_or_init(|| {
                Arc::new(McpVirtualFiles::new(
                    Arc::downgrade(self),
                    Arc::clone(&self.shared),
                ))
            })
            .clone()
    }

    pub(crate) fn find_by_ref_for_scope(
        &self,
        scope: &Scope,
        ref_id: &str,
    ) -> Option<(MapContext, PublishedTool)> {
        let cwd = scope_canonical_cwd(scope);
        lock_sync(&self.state).find_by_ref(cwd.as_deref(), ref_id)
    }

    #[cfg(test)]
    pub(crate) fn find_server_tool(&self, server_id: &str, tool_name: &str) -> Option<(MapContext, PublishedTool)> {
        let state = lock_sync(&self.state);
        let map = state.maps.get(server_id)?;
        let entry = map.tools.get(tool_name)?;
        Some((map_context(map), entry.clone()))
    }

    pub(crate) fn find_server_tool_for_scope(
        &self,
        scope: &Scope,
        server_id: &str,
        tool_name: &str,
    ) -> Option<(MapContext, PublishedTool)> {
        let state = lock_sync(&self.state);
        if let Some(map) = state.maps.get(server_id) {
            let entry = map.tools.get(tool_name)?;
            return Some((map_context(map), entry.clone()));
        }
        let cwd = scope_canonical_cwd(scope)?;
        let map = state
            .workspace_maps
            .get(&(cwd, server_id.to_owned()))?;
        let entry = map.tools.get(tool_name)?;
        Some((map_context(map), entry.clone()))
    }

    /// Global-only `Live(name)` (`snapshot()`/`get()` expose only global owners).
    pub(crate) fn live_tool(&self, tool_name: &str) -> Option<LiveTool> {
        let (context, entry) = {
            let state = lock_sync(&self.state);
            let (_, map) = state
                .maps
                .iter()
                .find(|(_, map)| map.tools.contains_key(tool_name))?;
            let entry = map.tools.get(tool_name)?;
            (map_context(map), entry.clone())
        };
        if !self.live_context_valid(&context) {
            return None;
        }
        let root_decl = self.deferred.get(tool_name)?;
        if root_decl.version() != entry.declaration.version() {
            return None;
        }
        Some(LiveTool { context, entry })
    }

    /// Scope-aware `Live(name)`: global owners take precedence, otherwise caller workspace.
    pub(crate) fn live_tool_for_scope(&self, scope: &Scope, tool_name: &str) -> Option<LiveTool> {
        if let Some(live) = self.live_tool(tool_name) {
            if self
                .deferred
                .get_for_scope(scope, tool_name)
                .is_some_and(|decl| decl.version() == live.entry.declaration.version())
            {
                return Some(live);
            }
            return None;
        }
        let cwd = scope_canonical_cwd(scope)?;
        let found: Option<(MapContext, PublishedTool)> = {
            let state = lock_sync(&self.state);
            state.workspace_maps.iter().find_map(|((map_cwd, _), map)| {
                if map_cwd != &cwd {
                    return None;
                }
                let entry = map.tools.get(tool_name)?;
                if entry.server_id != map.server_id {
                    return None;
                }
                Some((map_context(map), entry.clone()))
            })
        };
        let (context, entry) = found?;
        if !self.live_entry_for_scope_unlocked_check(scope, &context, &entry) {
            return None;
        }
        Some(LiveTool { context, entry })
    }

    pub(crate) fn live_context_valid(&self, context: &MapContext) -> bool {
        if context.workspace.is_some() {
            return self.live_workspace_pin_valid(context);
        }
        let server_id = context.server_id.as_str();
        if !matches!(
            self.shared.server_tool_policy(server_id),
            Some(ToolPolicy::Allow | ToolPolicy::Ask)
        ) {
            return false;
        }
        self.shared.is_server_enabled(server_id)
            && self.shared.is_server_unfenced(server_id)
            && !self.shared.is_stop_ingress()
            && self.shared.server_identity_digest(server_id).as_deref()
                == Some(context.binding_identity_digest.as_str())
            && self.shared.config_generation() == context.config_generation
    }

    fn live_workspace_pin_valid(&self, context: &MapContext) -> bool {
        let Some(pin) = &context.workspace else {
            return false;
        };
        if pin.canonical_cwd.as_os_str().is_empty() || self.shared.is_stop_ingress() {
            return false;
        }
        if !matches!(
            self.shared
                .workspace_server_tool_policy(&pin.canonical_cwd, &context.server_id),
            Some(ToolPolicy::Allow | ToolPolicy::Ask)
        ) || !self
            .shared
            .workspace_is_server_enabled(&pin.canonical_cwd, &context.server_id)
            || self
                .shared
                .workspace_server_identity_digest(&pin.canonical_cwd, &context.server_id)
                .as_deref()
                != Some(context.binding_identity_digest.as_str())
            || !self.shared.workspace_projection_live(
                &pin.canonical_cwd,
                pin.layer,
                pin,
            )
        {
            return false;
        }
        let permission = match pin.layer {
            ConfigSourceLayer::ProjectShared => PERMISSION_CONFIG_SHARED_MCP,
            ConfigSourceLayer::ProjectLocal => PERMISSION_CONFIG_LOCAL_MCP,
            ConfigSourceLayer::Global => return false,
        };
        let Some(gate) = self.shared.trust_gate() else {
            return false;
        };
        let trust = gate.snapshot(&pin.canonical_cwd);
        trust.generation != 0
            && trust.generation == pin.pinned_trust_generation
            && trust.is_granted(permission)
    }

    pub(crate) fn live_context_valid_for_scope(
        &self,
        scope: &Scope,
        context: &MapContext,
    ) -> bool {
        match &context.workspace {
            None => self.live_context_valid(context),
            Some(pin) => {
                scope_canonical_cwd(scope).as_deref() == Some(pin.canonical_cwd.as_path())
                    && self.live_workspace_pin_valid(context)
            }
        }
    }

    fn live_entry_for_scope_unlocked_check(
        &self,
        scope: &Scope,
        context: &MapContext,
        entry: &PublishedTool,
    ) -> bool {
        if !self.live_context_valid_for_scope(scope, context) {
            return false;
        }
        let still_published = {
            let state = lock_sync(&self.state);
            let found = match &context.workspace {
                None => state
                    .maps
                    .get(&context.server_id)
                    .and_then(|map| map.tools.get(&entry.tool_name)),
                Some(pin) => state
                    .workspace_maps
                    .get(&(pin.canonical_cwd.clone(), context.server_id.clone()))
                    .and_then(|map| map.tools.get(&entry.tool_name)),
            };
            found.is_some_and(|current| {
                current.declaration.version() == entry.declaration.version()
                    && current.ref_id == entry.ref_id
                    && current.server_id == context.server_id
            })
        };
        still_published
            && self
                .deferred
                .get_for_scope(scope, &entry.tool_name)
                .is_some_and(|decl| decl.version() == entry.declaration.version())
    }

    pub(crate) fn live_entry_for_scope(
        &self,
        scope: &Scope,
        context: &MapContext,
        entry: &PublishedTool,
    ) -> bool {
        self.live_entry_for_scope_unlocked_check(scope, context, entry)
    }

    pub(crate) fn record_evidence(&self, version: VirtualFileVersion, evidence: SelectionEvidence) {
        lock_sync(&self.state).evidence.record(version, evidence);
    }

    pub(crate) fn evidence_clone(&self, version: &VirtualFileVersion) -> Option<SelectionEvidence> {
        lock_sync(&self.state).evidence.get(version).cloned()
    }

    /// Captures cursor validation, `publication_seq`, global omission counts, index budget
    /// settings and the caller's VFS-eligible sorted items from ONE coherent snapshot while
    /// holding the process-wide mutation fence (`MCP-API-04`, `MCP-ACC-06`).
    pub(crate) fn index_snapshot(
        &self,
        scope: &Scope,
        cursor: Option<&str>,
        caller_allows: &dyn Fn(&str) -> bool,
    ) -> CoreResult<IndexSnapshot> {
        let _fence = self.shared.mutation_fence();
        let cwd = scope_canonical_cwd(scope);
        let (page_size, max_chars, publication_seq, counts, candidates, cursor_record) = {
            let state = lock_sync(&self.state);
            let page_size = self.shared.index_page_size();
            let max_chars = self.shared.index_max_chars();
            let publication_seq = state.publication_seq_vec(cwd.as_deref());
            let counts = state.global_counts(cwd.as_deref());
            let mut candidates: Vec<(MapContext, PublishedTool)> = Vec::new();
            for map in state.maps.values() {
                let context = map_context(map);
                for entry in map.tools.values() {
                    candidates.push((context.clone(), entry.clone()));
                }
            }
            if let Some(cwd) = &cwd {
                for ((map_cwd, _), map) in &state.workspace_maps {
                    if map_cwd == cwd {
                        let context = map_context(map);
                        for entry in map.tools.values() {
                            candidates.push((context.clone(), entry.clone()));
                        }
                    }
                }
            }
            let cursor_record = match cursor {
                None => None,
                Some(token) => Some(
                    state
                        .cursors
                        .get(token)
                        .cloned()
                        .ok_or_else(fixed_error)?,
                ),
            };
            (page_size, max_chars, publication_seq, counts, candidates, cursor_record)
        };
        let mut items: Vec<PublishedTool> = candidates
            .into_iter()
            .filter(|(context, entry)| {
                caller_allows(&entry.tool_name)
                    && self.live_entry_for_scope_unlocked_check(scope, context, entry)
            })
            .map(|(_, entry)| entry)
            .collect();
        items.sort_by(|left, right| {
            (left.server_id.as_str(), left.tool_name.as_str())
                .cmp(&(right.server_id.as_str(), right.tool_name.as_str()))
        });
        // Binds the caller's ordered eligible `(server, name, ref)` sequence.
        let mut hasher = Sha256::new();
        hasher.update((items.len() as u64).to_be_bytes());
        for entry in &items {
            for part in [&entry.server_id, &entry.tool_name, &entry.reference] {
                hasher.update((part.len() as u64).to_be_bytes());
                hasher.update(part.as_bytes());
            }
        }
        let eligible_order_digest: [u8; 32] = hasher.finalize().into();
        let offset = match cursor_record {
            None => 0,
            Some(record) => {
                if record.publication_seq != publication_seq
                    || record.eligible_order_digest != eligible_order_digest
                {
                    return Err(fixed_error());
                }
                record.next_offset
            }
        };
        Ok(IndexSnapshot {
            items,
            offset,
            counts,
            publication_seq,
            eligible_order_digest,
            page_size,
            max_chars,
        })
    }

    pub(crate) fn insert_cursor(&self, token: String, record: CursorRecord) {
        lock_sync(&self.state).cursors.insert(token, record);
    }

    /// Test-only publisher that runs real declaration/owner registration and map insertion so
    /// `Live(name)` and VFS index reads observe genuine publication state without sockets.
    #[cfg(test)]
    pub(crate) fn seed_test_publication(
        &self,
        server_id: &str,
        specs: &[(&str, &str)],
        counts: OmissionCounts,
    ) {
        let _fence = self.shared.mutation_fence();
        let identity_digest = self
            .shared
            .server_identity_digest(server_id)
            .unwrap_or_else(|| "test-digest".to_owned());
        let config_generation = self.shared.config_generation();
        let mut tools = BTreeMap::new();
        let mut declarations = Vec::new();
        for (name, description) in specs {
            let definition = ToolDefinition {
                name: (*name).to_owned(),
                description: (*description).to_owned(),
                parameters: Vec::new(),
                raw_json_schema: Some(serde_json::json!({"type":"object","properties":{}})),
            };
            let existing = self.find_server_tool(server_id, name);
            let tool = Arc::new(McpTool::new(
                Arc::clone(&self.shared),
                self.self_weak(),
                self.deferred.clone(),
                Arc::clone(&self.tool_registry),
                server_id.to_owned(),
                (*name).to_owned(),
                definition.clone(),
                (*name).to_owned(),
                None,
            ));
            let declaration =
                DeferredToolDeclaration::new(tool.clone(), definition).expect("test declaration");
            tool.set_bound_version(declaration.version());
            let (ref_id, reference) = match &existing {
                Some((_, prev)) => (prev.ref_id.clone(), prev.reference.clone()),
                _ => {
                    let id = fresh_hex_id();
                    (id.clone(), format!("mcp://tools/{id}"))
                }
            };
            declarations.push(declaration.clone());
            tools.insert(
                (*name).to_owned(),
                PublishedTool {
                    server_id: server_id.to_owned(),
                    tool_name: (*name).to_owned(),
                    raw_tool_name: (*name).to_owned(),
                    workspace: None,
                    description: (*description).to_owned(),
                    declaration,
                    reference,
                    ref_id,
                    tool_digest: [0; 32],
                },
            );
        }
        let token = {
            let mut state = lock_sync(&self.state);
            match state.tokens.get(server_id).cloned() {
                Some(token) => token,
                None => {
                    let token = self.deferred.create_owner();
                    state.tokens.insert(server_id.to_owned(), token.clone());
                    token
                }
            }
        };
        let next_token = self
            .deferred
            .replace_owner(&self.tool_registry, &token, declarations)
            .expect("test replace_owner");
        let mut state = lock_sync(&self.state);
        state.tokens.insert(server_id.to_owned(), next_token);
        let publication_seq = state.next_publication_seq;
        state.next_publication_seq = state.next_publication_seq.saturating_add(1);
        let mut map = ServerMap {
            server_id: server_id.to_owned(),
            binding_identity_digest: identity_digest,
            config_generation,
            attempt_id: 1,
            publication_seq,
            counts,
            tools: BTreeMap::new(),
            by_ref: BTreeMap::new(),
            workspace: None,
        };
        let global_names: HashSet<String> = tools.keys().cloned().collect();
        for (_, entry) in tools {
            map.insert(entry);
        }
        state.maps.insert(server_id.to_owned(), map);
        drop(state);
        self.cutover_project_aliases_for_global(&global_names);
        self.catalog_seq.fetch_add(1, Ordering::Relaxed);
    }

    /// Test-only scoped project publisher running the same scoped owner and global preflight
    /// rules without requiring a socket connection.
    #[cfg(test)]
    pub(crate) fn seed_test_workspace_publication(
        &self,
        canonical_cwd: &Path,
        server_id: &str,
        pin: &WorkspaceToolPin,
        raw_specs: &[(&str, &str)],
    ) -> Vec<String> {
        let _fence = self.shared.mutation_fence();
        let (config_generation, identity_digest) = self
            .shared
            .workspace_server_connect_snapshot(canonical_cwd, server_id)
            .map(|(generation, _, digest, _)| (generation, digest))
            .unwrap_or_else(|| (1, "test-workspace-digest".to_owned()));
        let mut tools = BTreeMap::new();
        let mut declarations = Vec::new();
        let mut published_names = Vec::new();
        for (raw_name, description) in raw_specs {
            let model_name = format!("ws-{raw_name}");
            if self.deferred.get(&model_name).is_some() {
                continue;
            }
            let definition = ToolDefinition {
                name: model_name.clone(),
                description: (*description).to_owned(),
                parameters: Vec::new(),
                raw_json_schema: Some(serde_json::json!({"type":"object","properties":{}})),
            };
            let tool = Arc::new(McpTool::new(
                Arc::clone(&self.shared),
                self.self_weak(),
                self.deferred.clone(),
                Arc::clone(&self.tool_registry),
                server_id.to_owned(),
                model_name.clone(),
                definition.clone(),
                (*raw_name).to_owned(),
                Some(pin.clone()),
            ));
            let declaration =
                DeferredToolDeclaration::new(tool.clone(), definition).expect("test declaration");
            tool.set_bound_version(declaration.version());
            let ref_id = fresh_hex_id();
            let reference = format!("mcp://tools/{ref_id}");
            declarations.push(declaration.clone());
            published_names.push(model_name.clone());
            tools.insert(
                model_name.clone(),
                PublishedTool {
                    server_id: server_id.to_owned(),
                    tool_name: model_name,
                    raw_tool_name: (*raw_name).to_owned(),
                    workspace: Some(pin.clone()),
                    description: (*description).to_owned(),
                    declaration,
                    reference,
                    ref_id,
                    tool_digest: [0; 32],
                },
            );
        }
        let key = (canonical_cwd.to_path_buf(), server_id.to_owned());
        let token = {
            let mut state = lock_sync(&self.state);
            match state.workspace_tokens.get(&key).cloned() {
                Some(token) => token,
                None => {
                    let token = self.deferred.create_scoped_owner(canonical_cwd);
                    state.workspace_tokens.insert(key.clone(), token.clone());
                    token
                }
            }
        };
        let next_token = self
            .deferred
            .replace_owner(&self.tool_registry, &token, declarations)
            .expect("test scoped replace_owner");
        let mut state = lock_sync(&self.state);
        state.workspace_tokens.insert(key.clone(), next_token);
        let publication_seq = state.next_publication_seq;
        state.next_publication_seq = state.next_publication_seq.saturating_add(1);
        let mut map = ServerMap {
            server_id: server_id.to_owned(),
            binding_identity_digest: identity_digest,
            config_generation,
            attempt_id: 1,
            publication_seq,
            counts: OmissionCounts::default(),
            tools: BTreeMap::new(),
            by_ref: BTreeMap::new(),
            workspace: Some(pin.clone()),
        };
        for (_, entry) in tools {
            map.insert(entry);
        }
        state.workspace_maps.insert(key, map);
        drop(state);
        self.catalog_seq.fetch_add(1, Ordering::Relaxed);
        published_names
    }
}

struct Candidate {
    /// Exposed model-facing tool name (`ws-<raw>` for project candidates).
    name: String,
    raw_name: String,
    description: String,
    definition: ToolDefinition,
    tool_digest: [u8; 32],
}

fn filter_candidates(
    server_id: &str,
    staged: Vec<Value>,
    tool_registry: &ToolRegistry,
    project: bool,
) -> (OmissionCounts, Vec<Candidate>) {
    let _ = server_id;
    let mut counts = OmissionCounts::default();

    // 1. Intra-server duplicate remote names: omit all occurrences of contested names.
    let mut name_freq: HashMap<&str, usize> = HashMap::new();
    for item in &staged {
        if let Some(name) = item.get("name").and_then(Value::as_str) {
            *name_freq.entry(name).or_insert(0) += 1;
        }
    }

    let mut after_dups: Vec<(&Value, &str)> = Vec::new();
    for item in &staged {
        let name = item.get("name").and_then(Value::as_str).unwrap_or("");
        if name.is_empty() || name_freq.get(name).copied().unwrap_or(0) > 1 {
            counts.ambiguous = counts.ambiguous.saturating_add(1);
        } else {
            after_dups.push((item, name));
        }
    }

    // 2. Schema/description validation on the exposed name; 3. name-sort + 256 cap;
    // 4. base registry collisions on the exposed model-facing name.
    let mut candidates: Vec<Candidate> = Vec::new();
    for (item, raw_name) in after_dups {
        let model_name = if project {
            format!("ws-{raw_name}")
        } else {
            raw_name.to_owned()
        };
        match build_tool_definition(item, &model_name) {
            Some((definition, tool_digest)) => {
                let description = item
                    .get("description")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|text| !text.is_empty())
                    .unwrap_or("")
                    .to_owned();
                candidates.push(Candidate {
                    name: model_name,
                    raw_name: raw_name.to_owned(),
                    description,
                    definition,
                    tool_digest,
                });
            }
            None => {
                counts.invalid_schema = counts.invalid_schema.saturating_add(1);
            }
        }
    }

    candidates.sort_by(|left, right| left.name.cmp(&right.name));
    if candidates.len() > MAX_PUBLISHED_TOOLS {
        let excess = candidates.len() - MAX_PUBLISHED_TOOLS;
        candidates.truncate(MAX_PUBLISHED_TOOLS);
        counts.filter_budget = counts.filter_budget.saturating_add(excess as u64);
    }

    candidates.retain(|candidate| {
        if tool_registry.is_reserved(&candidate.name) || tool_registry.is_registered(&candidate.name)
        {
            counts.collision = counts.collision.saturating_add(1);
            false
        } else {
            true
        }
    });

    (counts, candidates)
}

fn build_tool_definition(item: &Value, name: &str) -> Option<(ToolDefinition, [u8; 32])> {
    if name.is_empty() || name == rcode_protocol::DYNAMIC_TOOL_BRIDGE_NAME {
        return None;
    }
    let schema = item.get("inputSchema")?;
    if !schema.is_object() {
        return None;
    }
    let serialized = serde_json::to_vec(schema).ok()?;
    if serialized.len() > MAX_SCHEMA_BYTES {
        return None;
    }
    let root = schema.as_object()?;
    if root.get("type").and_then(Value::as_str) != Some("object") {
        return None;
    }
    let properties = root.get("properties")?.as_object()?;
    for forbidden in [rcode_protocol::TOOL_DESCRIPTION_ARGUMENT, rcode_protocol::BACKGROUND_TASK_ARGUMENT] {
        if properties.contains_key(forbidden) {
            return None;
        }
    }

    let required_names: HashSet<&str> = match root.get("required") {
        None => HashSet::new(),
        Some(Value::Array(values)) => values.iter().map(Value::as_str).collect::<Option<HashSet<_>>>()?,
        Some(_) => return None,
    };

    let mut prop_entries: Vec<(&String, &Map<String, Value>)> = Vec::with_capacity(properties.len());
    for (prop_name, prop_value) in properties {
        let prop_obj = prop_value.as_object()?;
        if forbidden_param(prop_name) {
            return None;
        }
        prop_entries.push((prop_name, prop_obj));
    }
    prop_entries.sort_by(|left, right| left.0.cmp(right.0));

    let mut parameters = Vec::with_capacity(prop_entries.len());
    for (prop_name, prop_obj) in prop_entries {
        let type_str = prop_obj.get("type")?.as_str()?;
        let param_type = match type_str {
            "string" => ParamType::String,
            "integer" => ParamType::Integer,
            "number" => ParamType::Number,
            "boolean" => ParamType::Boolean,
            "array" => ParamType::Array,
            "object" => ParamType::Object,
            _ => return None,
        };
        let prop_description = prop_obj
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        parameters.push(ParameterSpec {
            name: prop_name.clone(),
            description: prop_description,
            param_type,
            required: required_names.contains(prop_name.as_str()),
            default: prop_obj.get("default").cloned(),
        });
    }

    let description = item
        .get("description")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .unwrap_or("")
        .to_owned();
    let definition = ToolDefinition {
        name: name.to_owned(),
        description,
        parameters,
        raw_json_schema: Some(schema.clone()),
    };
    definition.validate().ok()?;
    let tool_digest = canonical_value_digest(schema);
    Some((definition, tool_digest))
}

fn forbidden_param(name: &str) -> bool {
    name == rcode_protocol::TOOL_DESCRIPTION_ARGUMENT
        || name == rcode_protocol::BACKGROUND_TASK_ARGUMENT
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{Tool, WorkspacePolicy};
    use serde_json::json;

    fn valid_tool_item(name: &str) -> Value {
        json!({
            "name": name,
            "description": "  sample tool  ",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "search text"}
                },
                "required": ["query"]
            }
        })
    }

    #[test]
    fn w08_model_facing_alias_maps_raw_name_without_server_id_limit() {
        let registry = ToolRegistry::new();
        let long_raw = format!("x_{}", "a".repeat(120));
        let (counts, candidates) = filter_candidates(
            "ws-srv",
            vec![valid_tool_item("alpha"), valid_tool_item(&long_raw)],
            &registry,
            true,
        );
        assert_eq!(counts, OmissionCounts::default());
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[0].name, "ws-alpha");
        assert_eq!(candidates[0].raw_name, "alpha");
        assert_eq!(candidates[0].definition.name, "ws-alpha");
        let long_candidate = candidates.iter().find(|c| c.raw_name == long_raw).unwrap();
        assert_eq!(long_candidate.name, format!("ws-{long_raw}"));
        assert!(long_candidate.definition.name.len() > 64);
    }

    #[test]
    fn canonical_digest_sorts_object_keys_recursively() {
        let left = json!({"b": 1, "a": {"z": [3, 2, 1], "y": "x"}});
        let right = json!({"a": {"y": "x", "z": [3, 2, 1]}, "b": 1});
        assert_eq!(canonical_value_digest(&left), canonical_value_digest(&right));
        let different = json!({"a": {"y": "x", "z": [1, 2, 3]}, "b": 1});
        assert_ne!(canonical_value_digest(&left), canonical_value_digest(&different));
        let map_a = left.as_object().unwrap();
        let map_b = right.as_object().unwrap();
        assert_eq!(canonical_map_digest(map_a), canonical_map_digest(map_b));
    }

    #[test]
    fn filter_candidates_omits_duplicates_invalid_and_caps_growth() {
        let registry = ToolRegistry::new();
        let staged = vec![
            valid_tool_item("dup"),
            valid_tool_item("dup"),
            json!({"name": "no_props", "inputSchema": {"type": "object"}}),
            json!({
                "name": "reserved_prop",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "description": {"type": "string"},
                        "bgtask": {"type": "object"}
                    }
                }
            }),
            json!({
                "name": "weird_type",
                "inputSchema": {
                    "type": "object",
                    "properties": {"x": {"type": "null"}}
                }
            }),
            valid_tool_item("ok"),
        ];
        let (counts, candidates) = filter_candidates("srv", staged, &registry, false);
        assert_eq!(counts.ambiguous, 2);
        assert_eq!(counts.invalid_schema, 3);
        assert_eq!(counts.collision, 0);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].name, "ok");
        assert_eq!(candidates[0].description, "sample tool");
        assert_eq!(candidates[0].definition.parameters.len(), 1);
        assert_eq!(candidates[0].definition.parameters[0].name, "query");
        assert!(candidates[0].definition.parameters[0].required);
        assert_eq!(
            candidates[0].definition.raw_json_schema.as_ref().unwrap()["type"],
            "object"
        );
    }

    #[test]
    fn filter_candidates_caps_256_and_omits_base_registry_names() {
        let registry = ToolRegistry::new();
        let reservation = registry.reserve("reserved_name").unwrap();
        let mut staged: Vec<Value> = (0..MAX_PUBLISHED_TOOLS + 2)
            .map(|index| valid_tool_item(&format!("tool_{index:03}")))
            .collect();
        staged.push(valid_tool_item("reserved_name"));
        let (counts, candidates) = filter_candidates("srv", staged, &registry, false);
        // Name-sort + 256 cap runs before base-registry collision removal (MCP-API-03 step order),
        // so 259 -> cap 256 (3 filter_budget) -> remove 1 reserved -> 255 published.
        assert_eq!(candidates.len(), MAX_PUBLISHED_TOOLS - 1);
        assert!(candidates.iter().all(|c| c.name != "reserved_name"));
        assert_eq!(counts.collision, 1);
        assert_eq!(counts.filter_budget, 3);
        let _ = reservation;
    }

    #[test]
    fn evidence_and_cursor_tables_are_bounded_fifo() {
        let mut evidence = EvidenceTable::default();
        for index in 0..(MAX_EVIDENCE + 5) {
            let version = VirtualFileVersion(format!("v{index}"));
            evidence.record(
                version,
                SelectionEvidence {
                    server_id: "s".into(),
                    tool_name: "t".into(),
                    ref_id: "r".into(),
                    schema_uri: "mcp://schemas/r".into(),
                    binding_identity_digest: "d".into(),
                    config_generation: 1,
                    declaration_version: index as u64,
                    reference: "mcp://tools/r".into(),
                    canonical_request_path: "tools/r".into(),
                    detail_max_chars: Some(1024),
                    excerpt_nonempty: true,
                    workspace: None,
                },
            );
        }
        assert_eq!(evidence.entries.len(), MAX_EVIDENCE);
        assert!(evidence.get(&VirtualFileVersion("v0".into())).is_none());
        assert!(evidence.get(&VirtualFileVersion("v4".into())).is_none());
        assert!(evidence.get(&VirtualFileVersion("v5".into())).is_some());
        assert_eq!(evidence.order.len(), MAX_EVIDENCE);

        let mut cursors = CursorTable::default();
        for index in 0..(MAX_INDEX_CURSORS + 3) {
            cursors.insert(
                format!("c{index}"),
                CursorRecord {
                    publication_seq: vec![("s".into(), index as u64)],
                    eligible_order_digest: [0; 32],
                    next_offset: index,
                },
            );
        }
        assert_eq!(cursors.entries.len(), MAX_INDEX_CURSORS);
        assert!(cursors.get("c0").is_none());
        assert!(cursors.get("c2").is_none());
        assert!(cursors.get("c3").is_some());
        assert_eq!(cursors.get("c3").unwrap().next_offset, 3);
    }

    #[test]
    fn registry_registered_tool_collision_is_omitted() {
        struct DummyTool(ToolDefinition);
        #[async_trait::async_trait]
        impl Tool for DummyTool {
            fn definition(&self) -> ToolDefinition {
                self.0.clone()
            }
            async fn execute(
                &self,
                _scope: &Scope,
                _workspace_policy: &WorkspacePolicy,
                _args: Map<String, Value>,
            ) -> CoreResult<String> {
                Ok(String::new())
            }
        }
        let registry = ToolRegistry::new();
        let definition = ToolDefinition {
            name: "base_tool".into(),
            description: String::new(),
            parameters: Vec::new(),
            raw_json_schema: None,
        };
        registry
            .register(Arc::new(DummyTool(definition)))
            .unwrap();
        let (counts, candidates) =
            filter_candidates("srv", vec![valid_tool_item("base_tool"), valid_tool_item("free")], &registry, false);
        assert_eq!(counts.collision, 1);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].name, "free");
    }
    // ---- Real loopback reload/overlap harness ----

    use crate::config::{
        McpConfig, McpProtocolVersion, McpServerConfig, McpServerId, McpServerTransport,
        ToolPolicy,
    };
    use crate::transport::{CancellationToken, HttpConfig, McpConnection, Revision, TransportConfig};
    use rcode_protocol::DeferredToolMode;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    struct ServerListGate {
        seen: Option<tokio::sync::oneshot::Sender<()>>,
        release: tokio::sync::oneshot::Receiver<()>,
    }

    struct TestState {
        tools: Vec<Value>,
        list_requests: usize,
        list_gate: Option<ServerListGate>,
    }

    struct TestServer {
        state: Arc<Mutex<TestState>>,
        task: tokio::task::JoinHandle<()>,
        port: u16,
    }

    impl TestServer {
        async fn start(tools: Vec<Value>, list_gate: Option<ServerListGate>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
            let port = listener.local_addr().expect("local addr").port();
            let state = Arc::new(Mutex::new(TestState {
                tools,
                list_requests: 0,
                list_gate,
            }));
            let accept_state = Arc::clone(&state);
            let task = tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    let conn_state = Arc::clone(&accept_state);
                    tokio::spawn(async move {
                        let Some(body) = read_http_body(&mut stream).await else {
                            return;
                        };
                        let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                        let id = body.get("id").cloned().unwrap_or(Value::Null);
                        let method = body.get("method").and_then(Value::as_str).unwrap_or("");
                        let response = match method {
                            "tools/list" => {
                                let (tools, gate) = {
                                    let mut guard =
                                        conn_state.lock().unwrap_or_else(|e| e.into_inner());
                                    guard.list_requests += 1;
                                    (guard.tools.clone(), guard.list_gate.take())
                                };
                                if let Some(gate) = gate {
                                    let ServerListGate { seen, release } = gate;
                                    if let Some(seen) = seen {
                                        let _ = seen.send(());
                                    }
                                    let _ = release.await;
                                }
                                json!({"jsonrpc":"2.0","id":id,"result":{"tools":tools}})
                            }
                            _ => json!({"jsonrpc":"2.0","id":id,"result":{}}),
                        };
                        write_http_json(&mut stream, &response).await;
                    });
                }
            });
            Self { state, task, port }
        }

        fn list_requests(&self) -> usize {
            self.state.lock().unwrap_or_else(|e| e.into_inner()).list_requests
        }

        async fn shutdown(self) {
            self.task.abort();
            let _ = self.task.await;
        }
    }

    async fn read_http_body(stream: &mut TcpStream) -> Option<Vec<u8>> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let head_end = pos + 4;
                let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
                let mut len = 0usize;
                for line in head.lines().skip(1) {
                    if let Some((key, value)) = line.split_once(':') {
                        if key.trim().eq_ignore_ascii_case("content-length") {
                            len = value.trim().parse::<usize>().ok()?;
                        }
                    }
                }
                let mut body = buf[head_end..].to_vec();
                while body.len() < len {
                    let n = stream.read(&mut tmp).await.ok()?;
                    if n == 0 {
                        break;
                    }
                    body.extend_from_slice(&tmp[..n]);
                }
                body.truncate(len);
                return Some(body);
            }
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
            if buf.len() > 65_536 {
                return None;
            }
        }
    }

    async fn write_http_json(stream: &mut TcpStream, response: &Value) {
        let text = serde_json::to_string(response).unwrap_or_else(|_| "{}".to_owned());
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            text.len()
        );
        let _ = stream.write_all(head.as_bytes()).await;
        let _ = stream.write_all(text.as_bytes()).await;
        let _ = stream.shutdown().await;
    }

    fn test_http_server_config(port: u16, timeout_ms: u64) -> McpServerConfig {
        McpServerConfig {
            transport: McpServerTransport::StreamableHttp {
                url: format!("http://127.0.0.1:{port}/mcp"),
                headers: BTreeMap::new(),
                auth: None,
            },
            tool_policy: ToolPolicy::Allow,
            tool_mode: None,
            timeout_ms,
            protocol_version: McpProtocolVersion::default(),
            instructions: crate::config::InstructionMode::Disabled,
            custom_instructions: None,
        }
    }

    fn test_config(servers: &[(&str, u16)]) -> McpConfig {
        let mut config = McpConfig::default();
        for (id, port) in servers {
            config.servers.insert(
                McpServerId::parse(id).unwrap(),
                test_http_server_config(*port, 5_000),
            );
        }
        config
    }

    fn test_harness(config: McpConfig) -> (Arc<McpShared>, Arc<Discovery>, DeferredToolSet) {
        let scope = Scope::new_root(serde_json::Map::new());
        let deferred = DeferredToolSet::new();
        let shared = Arc::new(McpShared::new(config, 1));
        let discovery = Discovery::new(
            Arc::clone(&shared),
            deferred.clone(),
            Arc::new(ToolRegistry::new()),
            scope,
        );
        (shared, discovery, deferred)
    }

    async fn connect_only(
        shared: &Arc<McpShared>,
        server_id: &str,
        port: u16,
        timeout_ms: u64,
    ) -> Arc<McpConnection> {
        let digest = shared
            .server_identity_digest(server_id)
            .expect("configured server digest");
        shared.confirm_local_enable(server_id, &digest);
        let generation = shared.config_generation();
        let attempt_id = shared.next_attempt_id();
        let conn = McpConnection::connect(
            TransportConfig::Http(HttpConfig {
                url: format!("http://127.0.0.1:{port}/mcp"),
                headers: BTreeMap::new(),
                auth: None,
                timeout_ms,
            }),
            Revision::R2026,
            generation,
            attempt_id,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("connect loopback MCP test server");
        assert!(shared.install_live_connection(
            server_id,
            generation,
            attempt_id,
            Arc::clone(&conn),
            CancellationToken::new(),
        ));
        conn
    }

    async fn connect_and_publish(
        shared: &Arc<McpShared>,
        discovery: &Arc<Discovery>,
        server_id: &str,
        port: u16,
    ) -> Arc<McpConnection> {
        let conn = connect_only(shared, server_id, port, 5_000).await;
        let digest = shared.server_identity_digest(server_id).unwrap();
        let published = discovery
            .discover_and_publish(
                server_id,
                &digest,
                shared.config_generation(),
                conn.attempt_id(),
                conn.as_ref(),
                CancellationToken::new(),
            )
            .await
            .expect("publish discovery batch");
        assert!(published, "server {server_id} should publish");
        conn
    }

    #[tokio::test]
    async fn mode_only_reload_preserves_refs_declarations_and_unrelated_connections() {
        let server1 = TestServer::start(vec![valid_tool_item("alpha")], None).await;
        let server2 = TestServer::start(vec![valid_tool_item("beta")], None).await;
        let config = test_config(&[("s1", server1.port), ("s2", server2.port)]);
        let (shared, discovery, deferred) = test_harness(config.clone());

        let conn1 = connect_and_publish(&shared, &discovery, "s1", server1.port).await;
        let conn2 = connect_and_publish(&shared, &discovery, "s2", server2.port).await;
        let (ctx1_before, entry1_before) = discovery.find_server_tool("s1", "alpha").unwrap();
        let (ctx2_before, entry2_before) = discovery.find_server_tool("s2", "beta").unwrap();
        let attempt1 = shared.current_connection("s1").unwrap().1;
        let attempt2 = shared.current_connection("s2").unwrap().1;
        assert_eq!(server1.list_requests(), 1);
        assert_eq!(server2.list_requests(), 1);

        // Mode-only global edit: bump call stamps, keep refs/declarations/connections.
        let generation_before = shared.config_generation();
        let mut mode = config.clone();
        mode.tool_mode = DeferredToolMode::Native;
        mode.always_show_schema = true;
        assert!(shared.apply_config(mode.clone()));
        let generation_after = shared.config_generation();
        assert_eq!(generation_after, generation_before.wrapping_add(1));
        assert_eq!(server1.list_requests(), 1);
        assert_eq!(server2.list_requests(), 1);

        for (id, name, old_ctx, old_entry, old_attempt, old_conn) in [
            ("s1", "alpha", &ctx1_before, &entry1_before, attempt1, &conn1),
            ("s2", "beta", &ctx2_before, &entry2_before, attempt2, &conn2),
        ] {
            let (ctx, entry) = discovery.find_server_tool(id, name).unwrap();
            assert_eq!(entry.reference, old_entry.reference);
            assert_eq!(entry.declaration.version(), old_entry.declaration.version());
            assert_eq!(ctx.config_generation, generation_after);
            assert_ne!(old_ctx.config_generation, generation_after);
            assert!(discovery.live_context_valid(&ctx));
            let (gen, attempt, conn) = shared.current_connection(id).unwrap();
            assert_eq!(attempt, old_attempt);
            assert!(Arc::ptr_eq(&conn, old_conn));
            assert_eq!(gen, generation_after);
        }

        // Reconnect-only edit (timeout) on s1: keep enable, clear map but reuse retained
        // declaration/ref on republish; s2 stays connected with the same refs.
        let old_ref_s1 = entry1_before.reference.clone();
        let old_version_s1 = entry1_before.declaration.version();
        let mut timeout = mode.clone();
        timeout.servers.get_mut(&McpServerId::parse("s1").unwrap()).unwrap().timeout_ms = 6_000;
        assert!(shared.apply_config(timeout.clone()));
        assert!(shared.is_server_enabled("s1"));
        assert!(discovery.find_server_tool("s1", "alpha").is_none());
        assert!(shared.current_connection("s1").is_none());
        let (ctx2_timeout, entry2_timeout) = discovery.find_server_tool("s2", "beta").unwrap();
        assert_eq!(entry2_timeout.reference, entry2_before.reference);
        assert_eq!(entry2_timeout.declaration.version(), entry2_before.declaration.version());
        assert_eq!(ctx2_timeout.config_generation, shared.config_generation());
        let (_, attempt2_after, conn2_after) = shared.current_connection("s2").unwrap();
        assert_eq!(attempt2_after, attempt2);
        assert!(Arc::ptr_eq(&conn2_after, &conn2));

        let conn1_new = connect_and_publish(&shared, &discovery, "s1", server1.port).await;
        assert!(!Arc::ptr_eq(&conn1, &conn1_new));
        let (ctx1_new, entry1_new) = discovery.find_server_tool("s1", "alpha").unwrap();
        assert_eq!(entry1_new.reference, old_ref_s1);
        assert_eq!(entry1_new.declaration.version(), old_version_s1);
        assert_eq!(ctx1_new.attempt_id, conn1_new.attempt_id());
        assert_eq!(deferred.get("alpha").unwrap().version(), old_version_s1);

        // Sensitive reset edit on s1: fail closed (off + map/retained dropped) while s2 stays
        // enabled and connected with unchanged refs/declarations.
        let mut reset = timeout;
        if let McpServerTransport::StreamableHttp { url, .. } =
            &mut reset.servers.get_mut(&McpServerId::parse("s1").unwrap()).unwrap().transport
        {
            *url = "http://127.0.0.1:9/mcp".into();
        }
        assert!(shared.apply_config(reset));
        assert!(!shared.is_server_enabled("s1"));
        assert!(discovery.find_server_tool("s1", "alpha").is_none());
        {
            let state = lock_sync(&discovery.state);
            assert!(state.maps.get("s1").is_none());
            assert!(state.retained.get("s1").is_none());
            assert!(state.maps.get("s2").is_some());
        }
        let (ctx2_final, entry2_final) = discovery.find_server_tool("s2", "beta").unwrap();
        assert_eq!(entry2_final.reference, entry2_before.reference);
        assert_eq!(entry2_final.declaration.version(), entry2_before.declaration.version());
        assert_eq!(ctx2_final.config_generation, shared.config_generation());
        let (_, attempt2_final, conn2_final) = shared.current_connection("s2").unwrap();
        assert_eq!(attempt2_final, attempt2);
        assert!(Arc::ptr_eq(&conn2_final, &conn2));
        assert!(deferred.get("beta").is_some());

        conn1_new.close().await;
        conn2.close().await;
        server1.shutdown().await;
        server2.shutdown().await;
    }

    #[tokio::test]
    async fn overlapping_discovery_lifetimes_omit_name_symmetrically_on_real_path() {
        let server1 = TestServer::start(
            vec![valid_tool_item("shared"), valid_tool_item("alpha")],
            None,
        )
        .await;
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let server2 = TestServer::start(
            vec![valid_tool_item("shared"), valid_tool_item("beta")],
            Some(ServerListGate { seen: Some(seen_tx), release: release_rx }),
        )
        .await;
        let config = test_config(&[("s1", server1.port), ("s2", server2.port)]);
        let (shared, discovery, deferred) = test_harness(config);

        let conn1 = connect_only(&shared, "s1", server1.port, 5_000).await;
        let conn2 = connect_only(&shared, "s2", server2.port, 5_000).await;
        let digest1 = shared.server_identity_digest("s1").unwrap();
        let digest2 = shared.server_identity_digest("s2").unwrap();
        let generation = shared.config_generation();

        // Start s2 discovery first; it registers its discovery run before list I/O and then
        // blocks inside the real tools/list exchange (bounded by the test timeout below).
        let task2 = {
            let discovery = Arc::clone(&discovery);
            let conn = Arc::clone(&conn2);
            tokio::spawn(async move {
                discovery
                    .discover_and_publish(
                        "s2",
                        &digest2,
                        generation,
                        conn.attempt_id(),
                        conn.as_ref(),
                        CancellationToken::new(),
                    )
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(5), seen_rx)
            .await
            .expect("s2 reached tools/list within bound")
            .expect("s2 list seen");

        // s1 starts while s2's discovery run is active, stages and commits immediately.
        let published1 = discovery
            .discover_and_publish(
                "s1",
                &digest1,
                generation,
                conn1.attempt_id(),
                conn1.as_ref(),
                CancellationToken::new(),
            )
            .await
            .expect("s1 discovery");
        assert!(published1);
        assert!(discovery.find_server_tool("s1", "shared").is_some());

        // Release s2's list response: s2's overlapping lifetime reconciles the contested name
        // out of both claimants, not just out of s2.
        let _ = release_tx.send(());
        let published2 = tokio::time::timeout(Duration::from_secs(5), task2)
            .await
            .expect("s2 discovery bounded")
            .expect("s2 task join")
            .expect("s2 discovery");
        assert!(published2);

        {
            let state = lock_sync(&discovery.state);
            let map1 = state.maps.get("s1").expect("s1 map");
            let map2 = state.maps.get("s2").expect("s2 map");
            assert!(map1.tools.contains_key("alpha"));
            assert!(map2.tools.contains_key("beta"));
            assert!(!map1.tools.contains_key("shared"));
            assert!(!map2.tools.contains_key("shared"));
            assert!(map1.counts.collision >= 1);
            assert!(map2.counts.collision >= 1);
            assert!(!state.retained["s1"].contains_key("shared"));
        }
        assert!(deferred.get("shared").is_none());
        assert!(deferred.get("alpha").is_some());
        assert!(deferred.get("beta").is_some());

        conn1.close().await;
        conn2.close().await;
        server1.shutdown().await;
        server2.shutdown().await;
    }

    #[tokio::test]
    async fn overlapping_discovery_never_evicts_preexisting_foreign_owner() {
        let server1 = TestServer::start(
            vec![valid_tool_item("shared"), valid_tool_item("alpha")],
            None,
        )
        .await;
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let server2 = TestServer::start(
            vec![valid_tool_item("shared"), valid_tool_item("beta")],
            Some(ServerListGate { seen: Some(seen_tx), release: release_rx }),
        )
        .await;
        let server3 = TestServer::start(
            vec![valid_tool_item("shared"), valid_tool_item("foreign_unique")],
            None,
        )
        .await;
        let config = test_config(&[
            ("s1", server1.port),
            ("s2", server2.port),
            ("s3", server3.port),
        ]);
        let (shared, discovery, deferred) = test_harness(config);

        // s3 completes a full discovery before the overlapping runs start: pre-existing owner.
        let conn3 = connect_and_publish(&shared, &discovery, "s3", server3.port).await;
        let (_, entry3_before) = discovery.find_server_tool("s3", "shared").unwrap();
        let attempt3 = shared.current_connection("s3").unwrap().1;

        let conn1 = connect_only(&shared, "s1", server1.port, 5_000).await;
        let conn2 = connect_only(&shared, "s2", server2.port, 5_000).await;
        let digest1 = shared.server_identity_digest("s1").unwrap();
        let digest2 = shared.server_identity_digest("s2").unwrap();
        let generation = shared.config_generation();

        let task2 = {
            let discovery = Arc::clone(&discovery);
            let conn = Arc::clone(&conn2);
            tokio::spawn(async move {
                discovery
                    .discover_and_publish(
                        "s2",
                        &digest2,
                        generation,
                        conn.attempt_id(),
                        conn.as_ref(),
                        CancellationToken::new(),
                    )
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(5), seen_rx)
            .await
            .expect("s2 reached tools/list within bound")
            .expect("s2 list seen");

        let published1 = discovery
            .discover_and_publish(
                "s1",
                &digest1,
                generation,
                conn1.attempt_id(),
                conn1.as_ref(),
                CancellationToken::new(),
            )
            .await
            .expect("s1 discovery");
        assert!(published1);
        assert!(discovery.find_server_tool("s1", "shared").is_none());
        assert!(discovery.find_server_tool("s1", "alpha").is_some());

        let _ = release_tx.send(());
        let published2 = tokio::time::timeout(Duration::from_secs(5), task2)
            .await
            .expect("s2 discovery bounded")
            .expect("s2 task join")
            .expect("s2 discovery");
        assert!(published2);
        assert!(discovery.find_server_tool("s2", "shared").is_none());
        assert!(discovery.find_server_tool("s2", "beta").is_some());

        let (_, entry3_after) = discovery.find_server_tool("s3", "shared").unwrap();
        assert_eq!(entry3_after.reference, entry3_before.reference);
        assert_eq!(entry3_after.declaration.version(), entry3_before.declaration.version());
        let (_, attempt3_after, conn3_after) = shared.current_connection("s3").unwrap();
        assert_eq!(attempt3_after, attempt3);
        assert!(Arc::ptr_eq(&conn3_after, &conn3));
        let foreign_root = deferred.get("shared").expect("pre-existing owner retains root");
        assert_eq!(foreign_root.version(), entry3_before.declaration.version());

        conn1.close().await;
        conn2.close().await;
        conn3.close().await;
        server1.shutdown().await;
        server2.shutdown().await;
        server3.shutdown().await;
    }

    #[tokio::test]
    async fn retained_disconnected_name_yields_to_current_foreign_owner() {
        let server1 = TestServer::start(
            vec![valid_tool_item("shared"), valid_tool_item("alpha")],
            None,
        )
        .await;
        let server2 = TestServer::start(
            vec![valid_tool_item("shared"), valid_tool_item("beta")],
            None,
        )
        .await;
        let config = test_config(&[("s1", server1.port), ("s2", server2.port)]);
        let (shared, discovery, deferred) = test_harness(config);

        let old_conn1 = connect_and_publish(&shared, &discovery, "s1", server1.port).await;
        assert!(discovery.find_server_tool("s1", "shared").is_some());
        let _ = shared.take_live_connection("s1");
        discovery.clear_server("s1");
        assert!(discovery.find_server_tool("s1", "shared").is_none());
        {
            let state = lock_sync(&discovery.state);
            assert!(state.retained["s1"].contains_key("shared"));
        }

        // Foreign server acquires "shared" while s1 is disconnected.
        let conn2 = connect_and_publish(&shared, &discovery, "s2", server2.port).await;
        let (_, shared2_before) = discovery.find_server_tool("s2", "shared").unwrap();

        // Reconnecting s1 still has "shared" in retained identity, but must omit it instead of
        // rejecting the whole batch because s2 currently owns it.
        let conn1 = connect_only(&shared, "s1", server1.port, 5_000).await;
        let digest1 = shared.server_identity_digest("s1").unwrap();
        let published = discovery
            .discover_and_publish(
                "s1",
                &digest1,
                shared.config_generation(),
                conn1.attempt_id(),
                conn1.as_ref(),
                CancellationToken::new(),
            )
            .await
            .expect("s1 republish succeeds");
        assert!(published);
        assert!(discovery.find_server_tool("s1", "shared").is_none());
        assert!(discovery.find_server_tool("s1", "alpha").is_some());
        assert_eq!(discovery.find_server_tool("s1", "alpha").unwrap().0.attempt_id, conn1.attempt_id());

        let (_, shared2_after) = discovery.find_server_tool("s2", "shared").unwrap();
        assert_eq!(shared2_after.reference, shared2_before.reference);
        assert_eq!(shared2_after.declaration.version(), shared2_before.declaration.version());
        let foreign_root = deferred.get("shared").expect("foreign owner retains root");
        assert_eq!(foreign_root.version(), shared2_before.declaration.version());
        {
            let state = lock_sync(&discovery.state);
            assert!(!state.retained["s1"].contains_key("shared"));
            assert!(state.retained["s1"].contains_key("alpha"));
        }

        old_conn1.close().await;
        conn1.close().await;
        conn2.close().await;
        server1.shutdown().await;
        server2.shutdown().await;
    }

    #[test]
    fn releasing_first_staged_claim_keeps_overlap_conflict_evidence() {
        let (_, discovery, _) = test_harness(McpConfig::default());
        let claim_a =
            discovery.register_staged_claim("a", HashSet::from(["shared".to_owned()]));
        let claim_b =
            discovery.register_staged_claim("b", HashSet::from(["shared".to_owned()]));
        {
            let state = lock_sync(&discovery.state);
            assert!(state.staged_claims[&claim_a].contested.contains("shared"));
            assert!(state.staged_claims[&claim_b].contested.contains("shared"));
        }
        discovery.release_staged_claim(claim_a);
        {
            let state = lock_sync(&discovery.state);
            assert!(!state.staged_claims.contains_key(&claim_a));
            assert!(state.staged_claims[&claim_b].contested.contains("shared"));
        }
        discovery.release_staged_claim(claim_b);
        assert!(lock_sync(&discovery.state).staged_claims.is_empty());
    }

    #[tokio::test]
    async fn staged_claim_overlap_omits_contested_name_deterministically() {
        let server = TestServer::start(
            vec![valid_tool_item("shared"), valid_tool_item("alpha")],
            None,
        )
        .await;
        let config = test_config(&[("s1", server.port)]);
        let (shared, discovery, deferred) = test_harness(config);
        let conn = connect_only(&shared, "s1", server.port, 5_000).await;
        let digest = shared.server_identity_digest("s1").unwrap();

        // Simulate a concurrently staged batch holding a claim on the same name before swap.
        let other_claim = discovery.register_staged_claim(
            "other",
            HashSet::from(["shared".to_owned()]),
        );
        let published = discovery
            .discover_and_publish(
                "s1",
                &digest,
                shared.config_generation(),
                conn.attempt_id(),
                conn.as_ref(),
                CancellationToken::new(),
            )
            .await
            .expect("publish");
        assert!(published);
        {
            let state = lock_sync(&discovery.state);
            let map = state.maps.get("s1").expect("s1 map");
            assert!(map.tools.contains_key("alpha"));
            assert!(!map.tools.contains_key("shared"));
            assert_eq!(map.counts.collision, 1);
            let other = state.staged_claims.get(&other_claim).expect("other claim still staged");
            assert!(other.contested.contains("shared"));
        }
        assert!(deferred.get("shared").is_none());
        assert!(deferred.get("alpha").is_some());

        conn.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn mid_list_mode_reload_rejects_stale_generation_and_restages_on_live_connection() {
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let server = TestServer::start(
            vec![valid_tool_item("alpha")],
            Some(ServerListGate { seen: Some(seen_tx), release: release_rx }),
        )
        .await;
        let config = test_config(&[("s1", server.port)]);
        let (shared, discovery, deferred) = test_harness(config.clone());
        let conn = connect_only(&shared, "s1", server.port, 5_000).await;
        let digest = shared.server_identity_digest("s1").unwrap();
        let generation_before = shared.config_generation();

        let task = {
            let discovery = Arc::clone(&discovery);
            let digest = digest.clone();
            let conn = Arc::clone(&conn);
            tokio::spawn(async move {
                discovery
                    .discover_and_publish(
                        "s1",
                        &digest,
                        generation_before,
                        conn.attempt_id(),
                        conn.as_ref(),
                        CancellationToken::new(),
                    )
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(5), seen_rx)
            .await
            .expect("first list seen")
            .expect("gate sender open");

        // Mode/policy-only edit while tools/list is in flight restamps the live slot.
        let mut mode = config.clone();
        mode.always_show_schema = true;
        mode.tool_mode = DeferredToolMode::Native;
        assert!(shared.apply_config(mode));
        let generation_after = shared.config_generation();
        assert_ne!(generation_after, generation_before);
        assert!(!discovery.batch_current(
            "s1",
            &digest,
            generation_before,
            conn.attempt_id(),
            conn.as_ref(),
        ));

        let _ = release_tx.send(());
        let published = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("discovery bounded")
            .expect("task joined")
            .expect("discovery result");
        assert!(published, "batch restages at current generation and publishes");
        assert_eq!(server.list_requests(), 2, "one restaged tools/list after reload");
        let (ctx, _) = discovery.find_server_tool("s1", "alpha").expect("published map");
        assert_eq!(ctx.config_generation, generation_after);
        assert!(discovery.live_context_valid(&ctx));
        assert!(deferred.get("alpha").is_some());

        conn.close().await;
        server.shutdown().await;
    }

    #[tokio::test]
    async fn mid_list_reconnect_reload_rejects_stale_batch_without_publishing() {
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let server = TestServer::start(
            vec![valid_tool_item("alpha")],
            Some(ServerListGate { seen: Some(seen_tx), release: release_rx }),
        )
        .await;
        let config = test_config(&[("s1", server.port)]);
        let (shared, discovery, deferred) = test_harness(config.clone());
        let conn = connect_only(&shared, "s1", server.port, 5_000).await;
        let digest = shared.server_identity_digest("s1").unwrap();
        let generation_before = shared.config_generation();

        let task = {
            let discovery = Arc::clone(&discovery);
            let digest = digest.clone();
            let conn = Arc::clone(&conn);
            tokio::spawn(async move {
                discovery
                    .discover_and_publish(
                        "s1",
                        &digest,
                        generation_before,
                        conn.attempt_id(),
                        conn.as_ref(),
                        CancellationToken::new(),
                    )
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(5), seen_rx)
            .await
            .expect("first list seen")
            .expect("gate sender open");

        // Reconnect-class edit drops the old live connection slot: batch must NOT restage.
        let mut reconnect = config.clone();
        reconnect.servers.get_mut(&McpServerId::parse("s1").unwrap()).unwrap().timeout_ms = 7_000;
        assert!(shared.apply_config(reconnect));
        let _ = release_tx.send(());
        let published = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("discovery bounded")
            .expect("task joined")
            .expect("discovery result");
        assert!(!published);
        assert!(discovery.find_server_tool("s1", "alpha").is_none());
        assert!(deferred.get("alpha").is_none());
        assert_eq!(server.list_requests(), 1);

        conn.close().await;
        server.shutdown().await;
    }

}
