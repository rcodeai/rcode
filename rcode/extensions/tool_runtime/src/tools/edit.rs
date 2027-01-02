//! Configurable `edit` tool, per-agent snapshot state, and hashline `read` rendering/credit.

mod apply;
mod disk_unit;
mod display;
mod mixed;
mod route;
mod source;
mod virtual_edit;
mod virtual_source;

use super::render::{bounded_diff_fence, compact_path};
use self::display::{DisplayFile, DisplayHunk, DisplayLine, decode_extra};
use crate::config::{self, EditMode as ConfigEditMode};
use crate::executor::DESCRIPTION_ARGUMENT;
use crate::policy;
use crate::tools::{fenced_literal_markdown, parameter, take_edit_mode_argument, CALL_ID_ARGUMENT};
use crate::{EditModeSampler, ToolFlagSampler};
use async_trait::async_trait;
use super::fs::selection::ReadSelection;
use super::fs::{EditInstructionSource, FileApprovalPreviewSource};
use omp_edit::modes;
use omp_edit::modes::hashline::format::format_numbered_line;
use omp_edit::modes::hashline::input::{
    Patch as HashlinePatch, SplitOptions as HashlineSplitOptions,
};
use omp_edit::path_policy::PathPolicy;
use omp_edit::store::{EditStore, file_hash, seen_lines_from_body};
use omp_edit::text::{normalize_to_lf, strip_bom};
use omp_edit::{
    ArgSnapshot, ArgStream, EditMode as OmpEditMode, FileOpIntent, Inspection, Location,
};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    keys, validate_tool_description, AgentContextState, ParamType, Tool, ToolCallRequest,
    ToolCallResult, ToolDefinition, ToolPresentationHandle, ToolPresentationHints,
    ToolResultDisplay, ToolResultSegment, VirtualFileInstanceId, VirtualFileVersion, WorkspacePolicy,
    TOOL_DESCRIPTION_ARGUMENT,
};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU16;
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

const EDIT_DISPLAY_ID: &str = "rcode.edit";
const MAX_AUTHORIZE_ROUNDS: usize = 16;

/// One virtual hop in a pinned forwarding chain, in request order.
///
/// The initial hop is the original requested virtual target; every forwarded virtual hop follows
/// in order, including the final local provider. `prefix` is ASCII-normalized (lowercase) and
/// `suffix` is the exact opaque suffix.
///
/// Spec: TOOL-API-06, PROTO-API-04, PROTO-ACC-25
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct RouteHopIdentity {
    pub(crate) instance: VirtualFileInstanceId,
    pub(crate) prefix: String,
    pub(crate) suffix: String,
}

/// Final destination identity bound into a route credit key.
///
/// Virtual destinations bind the final `VirtualFileVersion`; disk destinations bind the
/// canonical checked absolute path and checked preimage identity token.
///
/// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum CreditDestination {
    Virtual { version: VirtualFileVersion },
    Disk { path: std::path::PathBuf, preimage: Vec<u8> },
}

/// Full route-bound credit identity for hashline tags and read/write/edit credit.
///
/// Re-registration or alias/direct chains produce distinct identities even when final
/// destination paths and versions coincide.
///
/// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, PROTO-ACC-25
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct CreditRouteIdentity {
    pub(crate) hops: Vec<RouteHopIdentity>,
    pub(crate) destination: CreditDestination,
}

/// Internal location-map key; `None` versions/identities represent a missing preimage that is
/// never granted credit.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum CreditLocationKey {
    Virtual {
        hops: Vec<RouteHopIdentity>,
        version: Option<VirtualFileVersion>,
    },
    Disk {
        hops: Vec<RouteHopIdentity>,
        path: std::path::PathBuf,
        preimage: Option<Vec<u8>>,
    },
}

fn credit_location_key(route: &CreditRouteIdentity) -> CreditLocationKey {
    match &route.destination {
        CreditDestination::Virtual { version } => CreditLocationKey::Virtual {
            hops: route.hops.clone(),
            version: Some(version.clone()),
        },
        CreditDestination::Disk { path, preimage } => CreditLocationKey::Disk {
            hops: route.hops.clone(),
            path: path.clone(),
            preimage: Some(preimage.clone()),
        },
    }
}

fn omp_mode(mode: ConfigEditMode) -> OmpEditMode {
    match mode {
        ConfigEditMode::Replace => OmpEditMode::Replace,
        ConfigEditMode::Patch => OmpEditMode::Patch,
        ConfigEditMode::ApplyPatch => OmpEditMode::ApplyPatch,
        ConfigEditMode::Hashline => OmpEditMode::Hashline,
        ConfigEditMode::Sloppy => OmpEditMode::Sloppy,
    }
}

/// Per-session, per-agent edit snapshots, clipboard state, and pending read-credit records.
///
/// Edit mode is resolved per invocation and never stored here, so agent-local snapshots and
/// clipboard state survive contextual mode changes.
pub(crate) struct EditState {
    default_mode: Arc<EditModeSampler>,
    tool_flags: Arc<ToolFlagSampler>,
    workspace_owner: std::sync::RwLock<Option<crate::bindings::OwnerBindings>>,
    stores: Mutex<HashMap<(String, String), Arc<EditStore>>>,
    settle_locks: Mutex<HashMap<(String, String), Arc<tokio::sync::Mutex<()>>>>,
    /// Pending hashline read credit keyed by the presentation execution ID, which is unique per
    /// invocation even when model call IDs overlap.
    pending_reads: Mutex<HashMap<(String, String), HashMap<String, PendingRead>>>,
    route_locations: Mutex<HashMap<(String, String, CreditLocationKey), Location>>,
    virtual_pending_reads: Mutex<HashMap<(String, String), HashMap<String, PendingRead>>>,
    virtual_pending_edits: Mutex<HashMap<(String, String), HashMap<String, Vec<PendingEdit>>>>,
}

struct PendingRead {
    location: Location,
    text: String,
    rendered: String,
    hint: Option<String>,
    complete_rows: Vec<(u32, String)>,
}

struct PendingEdit {
    path: String,
    location: Location,
    tag: String,
    rendered: String,
}

fn agent_key(scope: &Scope) -> (String, String) {
    match scope.get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT) {
        Ok(Some(context)) => (context.session_id.0, context.agent_id.0),
        _ => (String::new(), String::new()),
    }
}

impl EditState {
    pub(crate) fn new(default_mode: Arc<EditModeSampler>, tool_flags: Arc<ToolFlagSampler>) -> Self {
        Self {
            default_mode,
            tool_flags,
            workspace_owner: std::sync::RwLock::new(None),
            stores: Mutex::new(HashMap::new()),
            settle_locks: Mutex::new(HashMap::new()),
            pending_reads: Mutex::new(HashMap::new()),
            route_locations: Mutex::new(HashMap::new()),
            virtual_pending_edits: Mutex::new(HashMap::new()),
            virtual_pending_reads: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn set_workspace_owner(&self, owner: crate::bindings::OwnerBindings) {
        *self
            .workspace_owner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(owner);
    }

    /// Per-invocation default read character budget for direct non-executor invocations.
    pub(crate) fn default_read_chars(&self, scope: &Scope) -> usize {
        self.workspace_owner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .and_then(|owner| config::load_workspace_next_use(scope, owner))
            .map_or_else(
                || self.tool_flags.current_default_read_chars(),
                |configuration| configuration.default_read_chars,
            )
    }

    /// Current owner-default mode for unscoped definitions or direct invocations.
    pub(crate) fn default_edit_mode(&self) -> ConfigEditMode {
        self.default_mode.sample()
    }

    /// Resolves one invocation's mode, preferring an explicit pinned mode, then the contextual
    /// session/default resolution.
    pub(crate) fn resolve_mode(
        &self,
        scope: &Scope,
        pinned: Option<ConfigEditMode>,
    ) -> ConfigEditMode {
        pinned.unwrap_or_else(|| config::effective_edit_mode(scope, self.default_edit_mode()))
    }

    async fn lock_settlement(&self, scope: &Scope) -> tokio::sync::OwnedMutexGuard<()> {
        let key = agent_key(scope);
        let lock = {
            let mut locks = self
                .settle_locks
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            Arc::clone(
                locks
                    .entry(key)
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        lock.lock_owned().await
    }

    fn store_for(&self, scope: &Scope) -> Arc<EditStore> {
        let key = agent_key(scope);
        self.stores
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(key)
            .or_insert_with(|| Arc::new(EditStore::new()))
            .clone()
    }

    fn route_location(&self, scope: &Scope, key: CreditLocationKey) -> Location {
        let (session, agent) = agent_key(scope);
        let key = (session, agent, key);
        let mut locations = self
            .route_locations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let next = locations.len();
        locations
            .entry(key)
            .or_insert_with(|| Location::Virtual(next.to_string()))
            .clone()
    }

    /// Returns the isolated `Location` for a full route-bound credit identity.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05
    pub(crate) fn credit_location(&self, scope: &Scope, route: &CreditRouteIdentity) -> Location {
        self.route_location(scope, credit_location_key(route))
    }

    /// Maps a virtual preimage/edit location to its route-bound `Location`. A missing preimage
    /// (`None` version) receives a distinct location that never settles credit.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04
    pub(crate) fn virtual_route_location(
        &self,
        scope: &Scope,
        hops: &[RouteHopIdentity],
        version: Option<VirtualFileVersion>,
    ) -> Location {
        self.route_location(
            scope,
            CreditLocationKey::Virtual {
                hops: hops.to_vec(),
                version,
            },
        )
    }

    /// Maps a forwarded disk destination to its route-bound `Location`.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05
    pub(crate) fn disk_route_location(
        &self,
        scope: &Scope,
        hops: &[RouteHopIdentity],
        path: &Path,
        preimage: Option<&[u8]>,
    ) -> Location {
        self.route_location(
            scope,
            CreditLocationKey::Disk {
                hops: hops.to_vec(),
                path: path.to_path_buf(),
                preimage: preimage.map(<[u8]>::to_vec),
            },
        )
    }

    /// Renders a routed read (virtual or forwarded disk final destination) in hashline mode.
    /// Credit binds to the full ordered chain plus final destination version/identity. `display_path`
    /// is always the original requested target, never a forwarded destination. Numbering stays
    /// absolute for the selected source range and only complete selected lines confer credit.
    ///
    /// Spec: TOOL-API-06, TOOL-API-04, PROTO-API-04, PROTO-ACC-25
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn render_routed_read(
        &self,
        scope: &Scope,
        route: &CreditRouteIdentity,
        display_path: &str,
        text: String,
        credit_id: &str,
        mode: ConfigEditMode,
        selection: &ReadSelection,
        default_read_chars: usize,
        cap: usize,
    ) -> (String, Option<String>, bool) {
        if !matches!(mode, ConfigEditMode::Hashline) {
            return (text, None, false);
        }
        let location = self.credit_location(scope, route);
        let rendered = render_hashline_read(display_path, &text, selection, default_read_chars, cap);
        if credit_id.is_empty() {
            let complete: Vec<u32> = rendered.complete_rows.iter().map(|(line, _)| *line).collect();
            credit_read(&self.store_for(scope), &location, &rendered.normalized, &complete);
        } else {
            self.virtual_pending_reads
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(agent_key(scope))
                .or_default()
                .insert(
                    credit_id.to_owned(),
                    PendingRead {
                        location,
                        text: rendered.normalized,
                        rendered: rendered.combined,
                        hint: rendered.hint.clone(),
                        complete_rows: rendered.complete_rows,
                    },
                );
        }
        (rendered.body, rendered.hint, rendered.clipped)
    }

    /// Routed read credit for a virtual final destination using the pinned chain's original
    /// display path.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-ACC-25
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn render_routed_virtual_read(
        &self,
        scope: &Scope,
        chain: &crate::virtual_access::RouteChain,
        version: VirtualFileVersion,
        text: String,
        credit_id: &str,
        mode: ConfigEditMode,
        selection: &ReadSelection,
        default_read_chars: usize,
        cap: usize,
    ) -> (String, Option<String>, bool) {
        let route = route::virtual_credit(chain, version);
        self.render_routed_read(
            scope,
            &route,
            chain.display_path(),
            text,
            credit_id,
            mode,
            selection,
            default_read_chars,
            cap,
        )
    }

    /// Routed read credit for a disk final destination reached through a virtual chain, bound to
    /// the checked canonical path and checked preimage identity token.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-ACC-25
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn render_routed_disk_read(
        &self,
        scope: &Scope,
        chain: &crate::virtual_access::RouteChain,
        path: &Path,
        preimage: &[u8],
        text: String,
        credit_id: &str,
        mode: ConfigEditMode,
        selection: &ReadSelection,
        default_read_chars: usize,
        cap: usize,
    ) -> (String, Option<String>, bool) {
        let route = route::disk_credit(chain, path.to_path_buf(), preimage.to_vec());
        self.render_routed_read(
            scope,
            &route,
            chain.display_path(),
            text,
            credit_id,
            mode,
            selection,
            default_read_chars,
            cap,
        )
    }

    pub(crate) fn settle_virtual_read_call(
        &self,
        scope: &Scope,
        execution_id: &str,
        output: &str,
        truncated: bool,
        mode: ConfigEditMode,
    ) {
        let pending = self.virtual_pending_reads.lock().unwrap_or_else(PoisonError::into_inner)
            .get_mut(&agent_key(scope)).and_then(|pending| pending.remove(execution_id));
        let Some(pending) = pending else { return; };
        if !matches!(mode, ConfigEditMode::Hashline) { return; }
        let Some(complete) = creditable_pending_output(&pending, output, truncated) else {
            return;
        };
        let credited = credited_rows(&pending, complete);
        credit_read(&self.store_for(scope), &pending.location, &pending.text, &credited);
    }

    fn pending_virtual_edit(&self, scope: &Scope, execution_id: &str, path: &str, location: Location, tag: String, rendered: String) {
        self.virtual_pending_edits.lock().unwrap_or_else(PoisonError::into_inner)
            .entry(agent_key(scope)).or_default().entry(execution_id.to_owned()).or_default()
            .push(PendingEdit { path: path.to_owned(), location, tag, rendered });
    }


    pub(crate) fn settle_virtual_edit_call(
        &self,
        scope: &Scope,
        execution_id: &str,
        outputs: &[(String, Option<String>, bool)],
        mode: ConfigEditMode,
    ) {
        let pending = self.virtual_pending_edits.lock().unwrap_or_else(PoisonError::into_inner)
            .get_mut(&agent_key(scope)).and_then(|pending| pending.remove(execution_id));
        let Some(pending) = pending else { return; };
        if !matches!(mode, ConfigEditMode::Hashline) { return; }
        let store = self.store_for(scope);
        for (path, output, truncated) in outputs {
            let Some(output) = output else { continue; };
            let entries: Vec<_> = pending.iter().filter(|entry| &entry.path == path).collect();
            let original = entries.iter().map(|entry| entry.rendered.as_str()).collect::<Vec<_>>().join("\n\n");
            let Some(complete) = complete_edit_output(&original, output, *truncated) else { continue; };
            let mut offset = 0;
            for entry in entries {
                if offset >= complete.len() { break; }
                let end = (offset + entry.rendered.len()).min(complete.len());
                let seen = seen_lines_from_body(&complete[offset..end]);
                if !seen.is_empty() { store.record_seen_lines(&entry.location, &entry.tag, &seen); }
                offset += entry.rendered.len() + 2;
            }
        }
    }

    /// Renders a read result in hashline mode; `path` is the authorized absolute actual target.
    ///
    /// Spec: TOOL-API-04
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn render_read(
        &self,
        scope: &Scope,
        policy: &WorkspacePolicy,
        path: &Path,
        text: String,
        selection: &ReadSelection,
        mode: ConfigEditMode,
        default_read_chars: usize,
    ) -> (String, bool) {
        self.render_read_call(scope, policy, path, text, "", selection, mode, default_read_chars)
    }

    /// Execution-scoped hashline rendering whose seen-line credit is settled by the executor after
    /// the final bounded hook-accepted result. `credit_id` is the presentation execution ID, not
    /// the reusable protocol call ID. Numbering stays absolute for the selected source range and
    /// only complete selected lines confer credit. Returns the bounded output and whether default
    /// or hard-cap clipping occurred.
    ///
    /// Spec: TOOL-API-04
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn render_read_call(
        &self,
        scope: &Scope,
        policy: &WorkspacePolicy,
        path: &Path,
        text: String,
        credit_id: &str,
        selection: &ReadSelection,
        mode: ConfigEditMode,
        default_read_chars: usize,
    ) -> (String, bool) {
        if !matches!(mode, ConfigEditMode::Hashline) {
            return (text, false);
        }
        let display_path = read_display_path(policy, path);
        let rendered = render_hashline_read(
            &display_path,
            &text,
            selection,
            default_read_chars,
            policy.max_output_chars,
        );
        let location = Location::Disk(path.to_path_buf());
        if credit_id.is_empty() {
            // Direct execution has no executor hooks or bounds to wait for; rendered is already
            // hard-bounded and complete_rows contains only complete delivered rows.
            let complete: Vec<u32> = rendered.complete_rows.iter().map(|(line, _)| *line).collect();
            let store = self.store_for(scope);
            credit_read(&store, &location, &rendered.normalized, &complete);
            return (rendered.combined, rendered.clipped);
        }
        let pending = PendingRead {
            location,
            text: rendered.normalized,
            rendered: rendered.combined.clone(),
            hint: rendered.hint,
            complete_rows: rendered.complete_rows,
        };
        let key = agent_key(scope);
        self.pending_reads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(key)
            .or_default()
            .insert(credit_id.to_string(), pending);
        (rendered.combined, rendered.clipped)
    }

    /// Credits complete hashline rows present in the final bounded, hook-accepted read result.
    /// A replacement for the same execution discards earlier pending credit; no matching pending
    /// read or a rewritten result records nothing.
    pub(crate) fn settle_read_call(
        &self,
        scope: &Scope,
        credit_id: &str,
        output: &str,
        truncated: bool,
        mode: ConfigEditMode,
    ) {
        if credit_id.is_empty() {
            return;
        }
        let key = agent_key(scope);
        let pending = self
            .pending_reads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&key)
            .and_then(|pending| pending.remove(credit_id));
        let Some(pending) = pending else {
            return;
        };
        if !matches!(mode, ConfigEditMode::Hashline) {
            return;
        }
        let Some(complete) = creditable_pending_output(&pending, output, truncated) else {
            // Hook-rewritten or otherwise replaced output discards pending credit.
            return;
        };
        let credited = credited_rows(&pending, complete);
        let store = self.store_for(scope);
        credit_read(&store, &pending.location, &pending.text, &credited);
    }

    /// Discards pending read credit for a failed, rewritten, cancelled, or abandoned call.
    pub(crate) fn discard_read_call(&self, scope: &Scope, credit_id: &str) {
        if credit_id.is_empty() {
            return;
        }
        let key = agent_key(scope);
        if let Some(pending) = self
            .pending_reads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&key)
        {
            pending.remove(credit_id);
        }
        if let Some(pending) = self.virtual_pending_reads.lock()
            .unwrap_or_else(PoisonError::into_inner).get_mut(&key)
        {
            pending.remove(credit_id);
        }
        if let Some(pending) = self.virtual_pending_edits.lock()
            .unwrap_or_else(PoisonError::into_inner).get_mut(&key)
        {
            pending.remove(credit_id);
        }
    }
}

/// Renders a selected hashline read: full normalized preimage tag, absolute 1-based source line
/// numbers (including partial rows), and the exact rendered rows of complete selected source
/// lines eligible for credit.
struct HashlineRender {
    /// Header and whole rendered rows without the trailing omission hint, bounded with the hint.
    body: String,
    /// Default-omission hint when it fits alongside body within the hard cap.
    hint: Option<String>,
    /// `body` plus `hint`, bounded to the hard cap in Unicode scalars.
    combined: String,
    normalized: String,
    /// Complete selected rows that were wholly appended into `body`.
    complete_rows: Vec<(u32, String)>,
    /// True when default omission or hard-cap bounding omitted source content.
    clipped: bool,
}

#[allow(clippy::too_many_arguments)]
fn render_hashline_read(
    display_path: &str,
    text: &str,
    selection: &ReadSelection,
    default_read_chars: usize,
    cap: usize,
) -> HashlineRender {
    let (_, body) = strip_bom(text);
    let normalized = normalize_to_lf(body).into_owned();
    let tag = file_hash(&normalized);
    let selected = selection.select(body, default_read_chars);
    let header = format!("[{display_path}#{tag}]");
    let header_chars = header.chars().count();
    let hint_chars = selected.hint.as_ref().map_or(0, |hint| hint.chars().count());
    let hint_fits = hint_chars > 0 && header_chars.saturating_add(hint_chars) <= cap;
    let rows_budget = if hint_fits {
        cap - header_chars - hint_chars
    } else {
        cap.saturating_sub(header_chars)
    };
    let mut out_body = header;
    let mut rows_chars = 0usize;
    let mut rows_hard_clipped = false;
    let mut complete_rows = Vec::new();
    for line in &selected.lines {
        let row = format_numbered_line(line.number, &line.text);
        let row_chars = row.chars().count().saturating_add(1);
        if rows_chars.saturating_add(row_chars) > rows_budget {
            rows_hard_clipped = true;
            break;
        }
        out_body.push('\n');
        out_body.push_str(&row);
        rows_chars += row_chars;
        if line.complete {
            complete_rows.push((line.number, row));
        }
    }
    let mut body_hard_clipped = rows_hard_clipped || (selected.hint.is_some() && !hint_fits);
    if out_body.chars().count() > cap {
        let boundary = crate::char_prefix(&out_body, cap).len();
        out_body.truncate(boundary);
        body_hard_clipped = true;
        let visible: HashSet<&str> = out_body.split('\n').collect();
        complete_rows.retain(|(_, row)| visible.contains(row.as_str()));
    }
    let hint = if hint_fits { selected.hint } else { None };
    let mut combined = out_body.clone();
    if let Some(hint) = &hint {
        combined.push_str(hint);
    }
    HashlineRender {
        body: out_body,
        hint,
        combined,
        normalized,
        complete_rows,
        clipped: selected.default_clipped || body_hard_clipped,
    }
}

/// Returns `output` as safe credit evidence only when it is the full rendered text, a bounded
/// UTF-8 prefix of it, or a shortened prefix body paired with the exact trusted omission hint.
/// Hook-rewritten bodies never qualify.
fn creditable_pending_output<'a>(
    pending: &PendingRead,
    output: &'a str,
    truncated: bool,
) -> Option<&'a str> {
    if output == pending.rendered {
        return Some(output);
    }
    if !truncated {
        return None;
    }
    if pending.rendered.starts_with(output) {
        return Some(output);
    }
    if let Some(hint) = pending.hint.as_deref() {
        if let Some(output_body) = output.strip_suffix(hint) {
            let expected_body = pending.rendered.strip_suffix(hint).unwrap_or(&pending.rendered);
            if expected_body.starts_with(output_body) {
                return Some(output);
            }
        }
    }
    None
}

/// Credits only complete selected source lines whose full rendered hashline row still appears
/// verbatim in the final bounded, hook-accepted body. Omitted rows, partial rows cut by char
/// bounds/default caps, and rows clipped or rewritten by bounds/hooks confer nothing.
fn credited_rows(pending: &PendingRead, complete: &str) -> Vec<u32> {
    let visible: HashSet<&str> = complete.split('\n').collect();
    let mut credited: Vec<u32> = pending
        .complete_rows
        .iter()
        .filter(|(_, row)| visible.contains(row.as_str()))
        .map(|(line, _)| *line)
        .collect();
    credited.sort_unstable();
    credited.dedup();
    credited
}

fn complete_edit_output<'a>(original: &str, output: &'a str, truncated: bool) -> Option<&'a str> {
    if output == original { Some(output) }
    else if truncated && original.starts_with(output) {
        Some(output.rfind('\n').map_or("", |index| &output[..=index]))
    } else { None }
}

fn record_bounded_edit(store: &EditStore, location: &Location, before: &str, after: &str) -> String {
    let tag = store.record_bounded_edit(location, before, after);
    tag
}

#[cfg(test)]
mod selection_credit_tests {
    use super::{credited_rows, inspection_target, render_hashline_read, PendingRead};
    use crate::tools::fs::selection::ReadSelection;
    use omp_edit::store::file_hash;
    use omp_edit::{FileOpIntent, Inspection, Location};
    use serde_json::json;
    use std::path::PathBuf;

    #[test]
    fn hashline_selected_range_uses_absolute_numbers_and_full_preimage_tag() {
        let text = "one\ntwo\nthree\nfour\n";
        let tag = file_hash(text);
        let selection =
            ReadSelection::parse(&json!({ "start_line": 2, "end_line": 3 })).unwrap();
        let rendered = render_hashline_read("a.txt", text, &selection, 8_000, 20_000);
        assert_eq!(rendered.normalized, text);
        assert_eq!(rendered.combined, format!("[a.txt#{tag}]\n2:two\n3:three"));
        assert!(!rendered.clipped);
        assert_eq!(
            rendered.complete_rows,
            vec![
                (2, "2:two".to_string()),
                (3, "3:three".to_string()),
            ]
        );
    }

    #[test]
    fn hashline_partial_lines_render_absolute_numbers_without_credit() {
        let text = "one\ntwo\nthree\n";
        let tag = file_hash(text);
        let selection = ReadSelection::parse(&json!({
            "start_line": 2,
            "end_line": 3,
            "start_char": 2,
            "end_char": 5
        }))
        .unwrap();
        let rendered = render_hashline_read("a.txt", text, &selection, 8_000, 20_000);
        assert_eq!(rendered.normalized, text);
        assert_eq!(rendered.combined, format!("[a.txt#{tag}]\n2:wo\n3:t"));
        assert!(rendered.complete_rows.is_empty());
    }

    #[test]
    fn hashline_default_cap_keeps_full_tag_and_withholds_partial_line_credit() {
        let text = "a".repeat(8001);
        let tag = file_hash(&text);
        let selection = ReadSelection::parse(&json!({})).unwrap();
        let rendered = render_hashline_read("a.txt", &text, &selection, 8_000, 20_000);
        assert_eq!(rendered.normalized, text);
        assert!(rendered.combined.starts_with(&format!("[a.txt#{tag}]\n1:")));
        assert!(rendered.combined.contains("[omitted content: file has 1 lines and 8001 characters"));
        assert!(rendered.complete_rows.is_empty());
        assert!(rendered.clipped);
    }

    #[test]
    fn hashline_hard_cap_applies_at_zero_default_and_credits_only_delivered_rows() {
        let text = (0..40)
            .map(|index| format!("row-{index:02}-{}", "x".repeat(20)))
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let selection = ReadSelection::parse(&json!({})).unwrap();
        let rendered = render_hashline_read("a.txt", &text, &selection, 0, 300);
        assert_eq!(rendered.hint, None, "no default hint when default cap is 0");
        assert!(rendered.clipped);
        assert!(rendered.combined.chars().count() <= 300);
        assert_eq!(rendered.combined, rendered.body);
        for (_, row) in &rendered.complete_rows {
            assert!(rendered.body.split('\n').any(|line| line == row));
        }
        assert!(rendered.complete_rows.len() < 40);
        assert!(!rendered.combined.contains("row-39-"));

        let with_default = render_hashline_read("a.txt", &text, &selection, 600, 500);
        assert!(with_default.hint.is_some(), "omission hint reserved at hard cap");
        assert_eq!(
            with_default.combined,
            format!("{}{}", with_default.body, with_default.hint.as_deref().unwrap())
        );
        assert!(with_default.combined.chars().count() <= 500);
        assert!(with_default.clipped);
        for (_, row) in &with_default.complete_rows {
            assert!(with_default.body.split('\n').any(|line| line == row));
        }
    }

    #[test]
    fn credited_rows_require_whole_visible_complete_rows() {
        let pending = PendingRead {
            location: Location::Disk(PathBuf::from("/credit")),
            text: "a\nb\npartial\n".to_string(),
            rendered: "[a#TAG]\n1:a\n2:b\n3:part".to_string(),
            hint: None,
            complete_rows: vec![
                (1, "1:a".to_string()),
                (2, "2:b".to_string()),
            ],
        };
        assert_eq!(
            credited_rows(&pending, &pending.rendered),
            vec![1, 2]
        );
        assert_eq!(
            credited_rows(&pending, "[a#TAG]\n1:a\n2:p"),
            vec![1]
        );
        assert_eq!(
            credited_rows(&pending, "[a#TAG]\n1:a"),
            vec![1]
        );
    }

    #[test]
    fn edit_target_projects_requested_path_not_title() {
        let args = json!({ "path": "src/a.rs" });
        let target = super::edit_target(
            crate::config::EditMode::Replace,
            args.as_object().unwrap(),
        );
        assert_eq!(target.as_deref(), Some("src/a.rs"));
    }

    #[test]
    fn inspection_target_keeps_move_and_multi_target_count() {
        let inspection = Inspection {
            paths: vec!["src/from.rs".to_string(), "src/other.rs".to_string()],
            entries: Vec::new(),
            file_ops: vec![FileOpIntent::Move {
                from: "src/from.rs".to_string(),
                to: "dst/to.rs".to_string(),
            }],
        };
        let target = inspection_target(&inspection).expect("target");
        assert!(target.contains("src/from.rs → dst/to.rs"), "{target}");
        assert!(target.ends_with(" +1"), "{target}");
    }
}

#[cfg(test)]
mod credit_tests {
    use super::record_bounded_edit;
    use omp_edit::{store::EditStore, Location};
    use std::path::PathBuf;

    #[test]
    fn bounded_edit_without_inherited_rows_stays_restricted() {
        let store = EditStore::new();
        let location = Location::Disk(PathBuf::from("/credit-test"));
        store.record(&location, "before\n", Some(&[1]));
        let tag = record_bounded_edit(&store, &location, "before\n", "after\n");
        let snapshot = store.by_hash(&location, &tag).unwrap();
        let seen = snapshot.seen_lines.unwrap();
        assert!(seen.is_empty());
        assert!(snapshot.restricted_empty);
    }

    #[test]
    fn bounded_edit_keeps_inherited_rows() {
        let store = EditStore::new();
        let location = Location::Disk(PathBuf::from("/credit-test"));
        store.record(&location, "kept\nbefore\n", Some(&[1]));
        let tag = record_bounded_edit(&store, &location, "kept\nbefore\n", "kept\nafter\n");
        assert!(store.by_hash(&location, &tag).unwrap().seen_lines.unwrap().contains(&1));
    }
}

#[cfg(test)]
mod virtual_presentation_tests {
    use super::render_edit_display;
    use rcode_protocol::ToolCallResult;
    use serde_json::{json, Map, Value};

    #[test]
    fn virtual_envelope_failure_omits_raw_json_and_keeps_confirmed_diff() {
        let extra = json!({
            "virtual": true,
            "files": [{
                "path": "mem://a",
                "operation": "update",
                "hunks": [{
                    "old_start": 1,
                    "old_lines": 1,
                    "new_start": 1,
                    "new_lines": 1,
                    "lines": [
                        {"kind": "removed", "text": "old"},
                        {"kind": "added", "text": "new"}
                    ]
                }]
            }]
        });
        let result = ToolCallResult {
            call_id: "c".into(),
            name: "edit".into(),
            output: "{\"status\":\"partial\",\"results\":[{\"path\":\"mem://a\",\"status\":\"success\",\"output\":\"ok\",\"error\":null,\"truncated\":false},{\"path\":\"mem://b\",\"status\":\"failure\",\"output\":null,\"error\":\"denied\",\"truncated\":false}]}".into(),
            is_error: true,
            truncated: false,
            images: Vec::new(),
        };
        let markdown = render_edit_display(&result, Some(extra.as_object().unwrap()), false)
            .expect("partial virtual edit renders confirmed diff");
        assert!(markdown.contains("mem://a"));
        assert!(markdown.contains("-old"));
        assert!(markdown.contains("+new"));
        assert!(!markdown.contains("\"results\""));
        assert!(!markdown.contains("denied"));
    }

    #[test]
    fn disk_failure_keeps_plain_error_even_when_output_is_envelope_shaped() {
        let mut extra = Map::new();
        extra.insert("virtual".into(), Value::Bool(false));
        let result = ToolCallResult {
            call_id: "c".into(),
            name: "edit".into(),
            output: "{\"status\":\"failure\",\"results\":[{\"path\":\"mem://a\",\"status\":\"failure\",\"output\":null,\"error\":\"denied\",\"truncated\":false}]}".into(),
            is_error: true,
            truncated: false,
            images: Vec::new(),
        };
        let markdown = render_edit_display(&result, Some(&extra), false)
            .expect("disk failure retains fenced error body");
        assert!(markdown.contains("\"results\""));
    }
}

fn credit_read(store: &EditStore, location: &Location, text: &str, lines: &[u32]) {
    if lines.is_empty() {
        // Line 0 is never an anchor and keeps the version's seen set restrictive.
        store.record(location, text, Some(&[0]));
        return;
    }
    let tag = store.record(location, text, Some(&[0]));
    store.record_seen_lines(location, &tag, lines);
}

fn read_display_path(policy: &WorkspacePolicy, path: &Path) -> String {
    let base = policy
        .base_directory
        .clone()
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
    let root = if policy.workspace_root.is_absolute() {
        policy.workspace_root.clone()
    } else {
        base.join(&policy.workspace_root)
    };
    let mut candidates = vec![root.clone()];
    if let Ok(canonical) = std::fs::canonicalize(&root) {
        if canonical != root {
            candidates.push(canonical);
        }
    }
    for candidate in candidates {
        if let Ok(relative) = path.strip_prefix(&candidate) {
            if !relative.as_os_str().is_empty() {
                return relative.to_string_lossy().replace('\\', "/");
            }
        }
    }
    path.to_string_lossy().into_owned()
}

/// Built-in configurable edit tool.
///
/// Spec: TOOL-API-04
pub(crate) struct EditTool {
    state: Arc<EditState>,
}

impl EditTool {
    pub(crate) fn new(state: Arc<EditState>) -> Self {
        Self { state }
    }

    /// Derives the edit mode admitted by a definition sampled from this tool.
    ///
    /// Every edit mode has a distinct precomputed exact definition; matching the sampled
    /// definition against those cached definitions pins the mode without reconstructing schemas,
    /// matching descriptions heuristically, doing a second registry lookup, or forking the
    /// caller scope.
    pub(crate) fn mode_for_definition(definition: &ToolDefinition) -> Option<ConfigEditMode> {
        EDIT_DEFINITIONS
            .all()
            .into_iter()
            .find_map(|(cached, mode)| (cached == definition).then_some(mode))
    }

    /// Supplies the compact requested target for the invocation-pinned mode, matching the mode
    /// used by definition sampling, argument validation, and execution. The intent title remains
    /// separate so any invocation description is preserved.
    ///
    /// Spec: TOOL-API-04, PROTO-API-13
    pub(crate) fn presentation_with_mode(
        &self,
        mode: ConfigEditMode,
        call: &ToolCallRequest,
    ) -> ToolPresentationHints {
        ToolPresentationHints {
            target: edit_target(mode, &call.arguments),
            ..ToolPresentationHints::default()
        }
    }

    async fn execute_edit(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: Option<&ToolPresentationHandle>,
    ) -> CoreResult<String> {
        let mut arguments = arguments;
        let pinned_mode = take_edit_mode_argument(&mut arguments)?;
        let call_id = match arguments.remove(CALL_ID_ARGUMENT) {
            Some(Value::String(value)) => value,
            Some(_) => {
                return Err(policy::tool_error(
                    "parameter '__rcode_call_id' must be a string",
                ));
            }
            None => String::new(),
        };
        let internal_description = arguments.remove(DESCRIPTION_ARGUMENT);
        let plain_description = arguments.remove(TOOL_DESCRIPTION_ARGUMENT);
        let description = validate_tool_description(
            internal_description.as_ref().or(plain_description.as_ref()),
            false,
        )?
        .map(str::to_string);
        let mode = omp_mode(self.state.resolve_mode(scope, pinned_mode));
        let snapshot = build_snapshot(mode, &arguments)?;
        if !snapshot.complete {
            return Err(policy::tool_error("Edit arguments were incomplete"));
        }
        let preview = edit_preview_source(mode, &snapshot, &arguments);
        let engine = modes::engine_for(mode, true, 0.95, mode == OmpEditMode::Hashline, 0);
        let inspection = engine.inspect(&snapshot);
        let base = match &workspace_policy.base_directory {
            Some(base) => base.clone(),
            None => std::env::current_dir().map_err(|error| {
                policy::tool_error(format!("workspace policy violation: cannot capture the working directory: {error}"))
            })?,
        };
        let cwd = if workspace_policy.workspace_root.is_absolute() {
            workspace_policy.workspace_root.clone()
        } else {
            base.join(&workspace_policy.workspace_root)
        };
        let planning_policy = PathPolicy {
            cwd: cwd.clone(), home_dir: cwd.clone(), url_schemes: Vec::new(),
            url_alias_schemes: Vec::new(), plan_writable_roots: vec![cwd],
            plan_active: false, block_auto_generated: false,
        };
        let plan = engine.plan(&snapshot, &planning_policy);
        let dispatch_virtual = match &plan {
            Ok(units) => mixed::plan_contains_virtual(units),
            Err(_) => mixed::contains_virtual(&inspection),
        };
        if dispatch_virtual {
            return mixed::execute(
                &self.state, scope, workspace_policy, mode, &snapshot, plan, &planning_policy, &inspection,
                &call_id, description.as_deref(), preview, presentation,
            ).await;
        }
        let planned_inspection = plan.as_ref().ok().map(|units| {
            let mut inspection = omp_edit::Inspection::default();
            for unit in units {
                inspection.paths.push(unit.path.clone());
                for destination in &unit.destinations {
                    inspection.file_ops.push(omp_edit::FileOpIntent::Move {
                        from: unit.path.clone(),
                        to: destination.clone(),
                    });
                }
            }
            inspection
        });
        let path_policy = path_policy_for(workspace_policy).await?;
        let store = self.state.store_for(scope);
        let mut auth = source::AuthorizedSet::load_initial(
            scope,
            workspace_policy,
            path_policy,
            &call_id,
            description.as_deref(),
            preview,
            planned_inspection.as_ref().unwrap_or(&inspection),
            None,
        )
        .await?;

        // Probe against a forked store so authorization retries cannot consume live reveals,
        // clipboard registers, or no-op counters.
        let mut rounds = 0;
        loop {
            if rounds >= MAX_AUTHORIZE_ROUNDS {
                return Err(policy::tool_error(
                    "edit target authorization did not converge",
                ));
            }
            rounds += 1;
            if mode == OmpEditMode::Hashline {
                verify_hashline_provenance(
                    &auth,
                    &store,
                    snapshot.input.as_deref().unwrap_or_default(),
                )?;
            }
            let probe_store = store.fork();
            let (outcome, pending) = {
                let mut files = auth.source();
                let outcome = engine.stage(&snapshot, &mut files, &probe_store);
                (outcome, files.take_pending())
            };
            if !pending.is_empty() {
                let progressed = auth
                    .authorize_pending(scope, workspace_policy, pending, &call_id, preview, None)
                    .await?;
                if !progressed {
                    return Err(policy::tool_error(
                        "edit target authorization did not converge",
                    ));
                }
                continue;
            }
            if let Ok(staged) = &outcome {
                let missing = auth.missing_staged_targets(staged);
                if !missing.is_empty() {
                    let progressed = auth
                        .authorize_pending(scope, workspace_policy, missing, &call_id, preview, None)
                        .await?;
                    if progressed {
                        continue;
                    }
                    return Err(policy::tool_error(
                        "edit target authorization did not converge",
                    ));
                }
            }
            break;
        }

        // Final staging runs against the live store so hashline reveal/no-op/clipboard semantics
        // and sloppy partial-failure accounting are preserved for the actual commit. The
        // per-agent settlement lock spans final staging through commit settlement so parallel
        // edits cannot snapshot stale clipboard registers; approval waits happen after releasing
        // the lock and before re-entering it.
        let mut final_rounds = 0;
        loop {
            if final_rounds >= MAX_AUTHORIZE_ROUNDS {
                return Err(policy::tool_error(
                    "edit target authorization did not converge",
                ));
            }
            final_rounds += 1;
            let settle_guard = self.state.lock_settlement(scope).await;
            if mode == OmpEditMode::Hashline {
                verify_hashline_provenance(
                    &auth,
                    &store,
                    snapshot.input.as_deref().unwrap_or_default(),
                )?;
            }
            let (outcome, pending) = {
                let mut files = auth.source();
                let outcome = engine.stage(&snapshot, &mut files, &store);
                (outcome, files.take_pending())
            };
            if !pending.is_empty() {
                drop(settle_guard);
                let progressed = auth
                    .authorize_pending(scope, workspace_policy, pending, &call_id, preview, None)
                    .await?;
                if !progressed {
                    return Err(policy::tool_error(
                        "edit target authorization did not converge",
                    ));
                }
                continue;
            }
            match outcome {
                Ok(staged) => {
                    let missing = auth.missing_staged_targets(&staged);
                    if !missing.is_empty() {
                        drop(settle_guard);
                        let progressed = auth
                            .authorize_pending(scope, workspace_policy, missing, &call_id, preview, None)
                            .await?;
                        if progressed {
                            continue;
                        }
                        return Err(policy::tool_error(
                            "edit target authorization did not converge",
                        ));
                    }
                    let mut committed_targets = Vec::new();
                    for file in &staged {
                        let locations = std::iter::once(&file.location)
                            .chain(file.move_to.iter().map(|target| &target.location));
                        for location in locations {
                            let Location::Disk(path) = location else {
                                continue;
                            };
                            if let Some(target) = auth.lookup(path) {
                                committed_targets.push(target.resolved_path.clone());
                            }
                        }
                    }
                    let result = apply::commit_and_format(&auth, staged, store, presentation).await;
                    drop(settle_guard);
                    if result.is_ok() {
                        for path in committed_targets {
                            crate::tools::record_visited_path(path);
                        }
                    }
                    return result;
                }
                Err(error) => {
                    drop(settle_guard);
                    return Err(policy::tool_error(error.to_string()));
                }
            }
        }
    }
}

/// Rejects hashline tags that have no provenance in this agent's snapshot store.
///
/// The engine intentionally treats a tag that happens to match current content as a recovery
/// path after restarts or eviction. rcode's contract requires every hashline tag to come from
/// a read or write already recorded for the calling agent, so unseen/stale tags that match the
/// current file must not bypass the seen-line guard.
fn verify_hashline_provenance(
    auth: &source::AuthorizedSet,
    store: &EditStore,
    input: &str,
) -> CoreResult<()> {
    let Ok(patch) = HashlinePatch::parse(
        input,
        &HashlineSplitOptions {
            cwd: Some(&auth.path_policy.cwd),
            path: None,
        },
    ) else {
        return Ok(());
    };
    for section in &patch.sections {
        let Some(tag) = section.file_hash.as_deref() else {
            continue;
        };
        if tag.is_empty() {
            continue;
        }
        let Some(location) = auth.existing_location(&section.path) else {
            continue;
        };
        if store.has_hash(&location, tag) {
            continue;
        }
        let mut message = format!(
            "Edit rejected for {}: hash #{} is not from this session.",
            section.path, tag
        );
        let mut origins: Vec<String> = store
            .paths_with_hash(tag)
            .into_iter()
            .filter(|origin| origin != &location)
            .map(|origin| origin.display().into_owned())
            .collect();
        origins.sort();
        origins.dedup();
        for origin in origins {
            message.push_str(&format!(
                "\nHash #{tag} was issued in this session for {origin}."
            ));
        }
        return Err(policy::tool_error(message));
    }
    Ok(())
}

async fn path_policy_for(workspace_policy: &WorkspacePolicy) -> CoreResult<PathPolicy> {
    let boundaries = policy::resolve_boundaries(workspace_policy).await?;
    let home_dir = policy::process_home_dir()
        .unwrap_or_else(|| boundaries.workspace_root.clone());
    Ok(PathPolicy {
        cwd: boundaries.workspace_root.clone(),
        home_dir,
        url_schemes: Vec::new(),
        url_alias_schemes: Vec::new(),
        // rcode has no plan mode; this root also scopes hashline tag path recovery to the
        // effective workspace before policy re-authorization.
        plan_writable_roots: vec![boundaries.workspace_root.clone()],
        plan_active: false,
        block_auto_generated: false,
    })
}

fn edit_preview_source<'a>(
    mode: OmpEditMode,
    snapshot: &'a ArgSnapshot,
    arguments: &'a Map<String, Value>,
) -> FileApprovalPreviewSource<'a> {
    let changes = match mode {
        OmpEditMode::Replace | OmpEditMode::Patch => {
            EditInstructionSource::Structured(arguments)
        }
        OmpEditMode::ApplyPatch | OmpEditMode::Hashline | OmpEditMode::Sloppy => {
            EditInstructionSource::Text(snapshot.input.as_deref().unwrap_or_default())
        }
    };
    FileApprovalPreviewSource::Edit {
        mode: mode.as_str(),
        changes,
    }
}

fn build_snapshot(mode: OmpEditMode, arguments: &Map<String, Value>) -> CoreResult<ArgSnapshot> {
    match mode {
        OmpEditMode::Replace | OmpEditMode::Patch => {
            let text = serde_json::to_string(arguments)
                .map_err(|error| policy::tool_error(format!("invalid edit arguments: {error}")))?;
            let mut stream = ArgStream::new(false);
            stream.push(&text);
            stream.finish();
            Ok(stream.snapshot())
        }
        OmpEditMode::ApplyPatch | OmpEditMode::Hashline | OmpEditMode::Sloppy => {
            let input = if let Some(value) = arguments.get("input") {
                value.as_str().ok_or_else(|| {
                    policy::tool_error("parameter 'input' must be a string")
                })?
                .to_owned()
            } else if let Some(value) = arguments.get("_input") {
                value.as_str().ok_or_else(|| {
                    policy::tool_error("parameter '_input' must be a string")
                })?
                .to_owned()
            } else {
                return Err(policy::tool_error("missing required parameter 'input'"));
            };
            let mut stream = ArgStream::new(true);
            stream.push(&input);
            stream.finish();
            Ok(stream.snapshot())
        }
    }
}

enum EditTarget {
    File(String),
    Move { from: String, to: String },
}

fn edit_target(mode: ConfigEditMode, arguments: &Map<String, Value>) -> Option<String> {
    let mode = omp_mode(mode);
    let snapshot = build_snapshot(mode, arguments).ok()?;
    let engine = modes::engine_for(mode, true, 0.95, mode == OmpEditMode::Hashline, 0);
    let inspection = engine.inspect(&snapshot);
    inspection_target(&inspection)
}

fn inspection_target(inspection: &Inspection) -> Option<String> {
    let targets = canonical_edit_targets(inspection);
    let first = targets.first()?;
    let label = match first {
        EditTarget::File(path) => compact_path(path),
        EditTarget::Move { from, to } => {
            format!("{} → {}", compact_path(from), compact_path(to))
        }
    };
    if targets.len() > 1 {
        Some(format!("{label} +{}", targets.len() - 1))
    } else {
        Some(label)
    }
}

/// Groups inspection targets into canonical operations in request order: ordinary targets keep
/// their first position, a move becomes one `from → destination` unit, and duplicate paths or
/// moves are dropped without hiding a distinct target.
fn canonical_edit_targets(inspection: &Inspection) -> Vec<EditTarget> {
    let mut pending_moves: Vec<(String, String)> = inspection
        .file_ops
        .iter()
        .filter_map(|intent| match intent {
            FileOpIntent::Move { from, to } if !from.is_empty() && !to.is_empty() => {
                Some((from.clone(), to.clone()))
            }
            _ => None,
        })
        .collect();
    let mut targets = Vec::new();
    let mut seen_paths: HashSet<String> = HashSet::new();
    let mut seen_moves: HashSet<(String, String)> = HashSet::new();

    for path in &inspection.paths {
        if path.is_empty() || seen_paths.contains(path) {
            continue;
        }
        if let Some(index) = pending_moves
            .iter()
            .position(|(from, _)| from == path)
        {
            let (from, to) = pending_moves.remove(index);
            if !seen_moves.insert((from.clone(), to.clone())) {
                continue;
            }
            seen_paths.insert(from.clone());
            seen_paths.insert(to.clone());
            targets.push(EditTarget::Move { from, to });
        } else {
            seen_paths.insert(path.clone());
            targets.push(EditTarget::File(path.clone()));
        }
    }

    for intent in &inspection.file_ops {
        match intent {
            FileOpIntent::Delete { path } => {
                if !path.is_empty() && seen_paths.insert(path.clone()) {
                    targets.push(EditTarget::File(path.clone()));
                }
            }
            FileOpIntent::Move { from, to } => {
                if from.is_empty() || to.is_empty() || seen_moves.contains(&(from.clone(), to.clone())) {
                    continue;
                }
                if !seen_paths.contains(from) && !seen_paths.contains(to) {
                    seen_moves.insert((from.clone(), to.clone()));
                    seen_paths.insert(from.clone());
                    seen_paths.insert(to.clone());
                    targets.push(EditTarget::Move {
                        from: from.clone(),
                        to: to.clone(),
                    });
                } else if seen_paths.contains(from) && !seen_paths.contains(to) {
                    if let Some(index) = targets
                        .iter()
                        .position(|target| matches!(target, EditTarget::File(path) if path == from))
                    {
                        seen_moves.insert((from.clone(), to.clone()));
                        seen_paths.insert(to.clone());
                        targets[index] = EditTarget::Move {
                            from: from.clone(),
                            to: to.clone(),
                        };
                    }
                }
            }
        }
    }
    targets
}

#[async_trait]
impl Tool for EditTool {
    fn definition(&self) -> ToolDefinition {
        definition_for(omp_mode(self.state.default_edit_mode()))
    }

    fn definition_scoped(&self, scope: &Scope) -> ToolDefinition {
        definition_for(omp_mode(self.state.resolve_mode(scope, None)))
    }

    fn display_id(&self) -> Option<&str> {
        Some(EDIT_DISPLAY_ID)
    }

    fn output_is_error(&self, output: &str) -> bool {
        crate::virtual_output::is_error(output)
    }

    fn output_truncated(&self, output: &str) -> bool {
        crate::virtual_output::is_truncated(output)
    }

    fn preserve_output(&self, output: &str) -> bool {
        crate::virtual_output::is_envelope(output)
    }

    /// Supplies the compact requested target for the original requested target; the executor
    /// keeps any invocation description in the title for bound filesystem providers. Unscoped
    /// callers use the current owner default; the executor calls
    /// [`Self::presentation_with_mode`] with the invocation-pinned mode.
    ///
    /// Spec: TOOL-API-04, PROTO-API-13
    fn presentation(&self, call: &ToolCallRequest) -> ToolPresentationHints {
        self.presentation_with_mode(self.state.default_edit_mode(), call)
    }

    /// Presents accepted confirmed changes through the shared diff fence, keeping warnings,
    /// rejections, and partial failure diagnostics separate. A missing or malformed observation
    /// renders no frame.
    ///
    /// Spec: TOOL-API-04, PROTO-API-13
    fn render_result(
        &self,
        _call: &ToolCallRequest,
        result: &ToolCallResult,
        extra: Option<&Map<String, Value>>,
        hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        let failure_reason = result
            .is_error
            .then(|| crate::virtual_output::virtual_failure_reason(&result.output, extra))
            .flatten();
        let markdown = render_edit_display(result, extra, hook_rewritten);
        if markdown.is_none() && failure_reason.is_none() {
            return None;
        }
        let segments = markdown
            .into_iter()
            .map(|markdown| ToolResultSegment {
                text: markdown,
                format: rcode_protocol::TextFormat::Markdown,
                max_lines: NonZeroU16::new(8),
            })
            .collect();
        Some(ToolResultDisplay {
            segments,
            header_suffix: None,
            failure_reason,
        })
    }

    async fn execute(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.execute_edit(scope, workspace_policy, arguments, None)
            .await
    }

    async fn execute_presented(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<String> {
        self.execute_edit(scope, workspace_policy, arguments, Some(&presentation))
            .await
    }
}

fn render_edit_display(
    result: &ToolCallResult,
    extra: Option<&Map<String, Value>>,
    hook_rewritten: bool,
) -> Option<String> {
    let observation = decode_extra(extra?)?;
    let virtual_envelope =
        observation.virtual_dispatch && crate::virtual_output::is_envelope(&result.output);
    let mut tail_sections: Vec<String> = Vec::new();
    if !observation.warnings.is_empty() {
        tail_sections.push(fenced_literal_markdown(&format!(
            "Warnings:\n{}",
            observation.warnings.join("\n")
        ))?);
    }
    if !observation.rejections.is_empty() {
        tail_sections.push(fenced_literal_markdown(&format!(
            "Rejections:\n{}",
            observation.rejections.join("\n")
        ))?);
    }
    if observation.truncated {
        tail_sections.push("[truncated]".to_string());
    }
    if result.is_error && !result.output.is_empty() && !virtual_envelope {
        tail_sections.push(fenced_literal_markdown(&result.output)?);
    }
    let tail_chars: usize = tail_sections.iter().map(|section| section.chars().count()).sum();
    let mut sections: Vec<String> = Vec::new();
    if let Some(diff) = render_display_files(&observation.files, hook_rewritten, result.is_error) {
        let reserved = if tail_sections.is_empty() {
            0
        } else {
            tail_chars + 2
        };
        let budget = rcode_protocol::TOOL_PRESENTATION_RESULT_MARKDOWN_MAX_CHARS
            .saturating_sub(reserved);
        sections.push(bounded_diff_fence(&diff, budget));
    }
    sections.extend(tail_sections);
    (!sections.is_empty()).then(|| sections.join("\n\n"))
}

/// Renders confirmed per-file semantic hunks. A single-file single-hunk success omits the path
/// header and range rows; multi-file results, hook-rewritten requests, and partial failures
/// identify each file once with both move endpoints, while body-less files keep their identity.
fn render_display_files(
    files: &[DisplayFile],
    hook_rewritten: bool,
    is_error: bool,
) -> Option<String> {
    if files.is_empty() {
        return None;
    }
    let show_headers = files.len() > 1 || hook_rewritten || is_error;
    let mut rendered = Vec::with_capacity(files.len());
    for file in files {
        let body = render_hunks(&file.hunks);
        let show_path = show_headers || body.is_empty();
        let mut section = String::new();
        if show_path {
            section.push_str(&file.path);
            if let Some(move_to) = file.move_to.as_deref() {
                section.push_str(" → ");
                section.push_str(move_to);
            }
            if !body.is_empty() {
                section.push('\n');
            }
        }
        section.push_str(&body);
        if !section.is_empty() {
            rendered.push(section);
        }
    }
    (!rendered.is_empty()).then(|| rendered.join("\n\n"))
}

fn render_hunks(hunks: &[DisplayHunk]) -> String {
    if hunks.is_empty() {
        return String::new();
    }
    let multiple = hunks.len() > 1;
    let mut body = String::new();
    for hunk in hunks {
        let mut rows = String::new();
        for line in &hunk.lines {
            if !rows.is_empty() {
                rows.push('\n');
            }
            match line {
                DisplayLine::Context { text } => {
                    rows.push(' ');
                    rows.push_str(text);
                }
                DisplayLine::Removed { text } => {
                    rows.push('-');
                    rows.push_str(text);
                }
                DisplayLine::Added { text } => {
                    rows.push('+');
                    rows.push_str(text);
                }
                DisplayLine::Eof => rows.push_str("\\ No newline at end of file"),
            }
        }
        if rows.is_empty() && !multiple {
            continue;
        }
        if !body.is_empty() {
            body.push('\n');
        }
        if multiple {
            body.push_str(&format!(
                "@@ -{},{} +{},{} @@",
                hunk.old_start, hunk.old_lines, hunk.new_start, hunk.new_lines
            ));
            if !rows.is_empty() {
                body.push('\n');
            }
        }
        body.push_str(&rows);
    }
    body
}

fn build_definition_for(mode: OmpEditMode) -> ToolDefinition {
    let description = omp_edit::description(mode).to_string();
    match mode {
        OmpEditMode::Replace => {
            let parameters = vec![
                parameter(
                    "path",
                    "Path of the file to edit",
                    ParamType::String,
                    true,
                    None,
                ),
                parameter(
                    "old_string",
                    "Text to find and replace",
                    ParamType::String,
                    false,
                    None,
                ),
                parameter(
                    "new_string",
                    "Replacement text",
                    ParamType::String,
                    false,
                    None,
                ),
                parameter(
                    "replace_all",
                    "Replace every occurrence of old_string",
                    ParamType::Boolean,
                    false,
                    Some(Value::Bool(false)),
                ),
                parameter(
                    "edits",
                    "Ordered list of {old_string, new_string, replace_all?} entries",
                    ParamType::Array,
                    false,
                    None,
                ),
            ];
            let raw_json_schema = json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "old_string": { "type": "string" },
                    "new_string": { "type": "string" },
                    "replace_all": { "type": "boolean", "default": false },
                    "edits": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "old_string": { "type": "string" },
                                "new_string": { "type": "string" },
                                "replace_all": { "type": "boolean" }
                            },
                            "additionalProperties": false
                        }
                    }
                },
                "required": ["path"],
                "additionalProperties": false
            });
            ToolDefinition {
                name: "edit".to_string(),
                description,
                parameters,
                raw_json_schema: Some(raw_json_schema),
            }
        }
        OmpEditMode::Patch => {
            let parameters = vec![
                parameter(
                    "path",
                    "Path of the file to patch",
                    ParamType::String,
                    true,
                    None,
                ),
                parameter(
                    "edits",
                    "Ordered list of {op, rename?, diff?} patch entries",
                    ParamType::Array,
                    true,
                    None,
                ),
            ];
            let raw_json_schema = json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "edits": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "op": { "type": "string" },
                                "rename": { "type": "string" },
                                "diff": { "type": "string" }
                            },
                            "additionalProperties": false
                        }
                    }
                },
                "required": ["path", "edits"],
                "additionalProperties": false
            });
            ToolDefinition {
                name: "edit".to_string(),
                description,
                parameters,
                raw_json_schema: Some(raw_json_schema),
            }
        }
        OmpEditMode::ApplyPatch | OmpEditMode::Hashline | OmpEditMode::Sloppy => {
            let parameters = vec![
                parameter(
                    "input",
                    "Edit payload in the selected mode's documented grammar",
                    ParamType::String,
                    false,
                    None,
                ),
                parameter(
                    "_input",
                    "Alias for input; ignored when input is present",
                    ParamType::String,
                    false,
                    None,
                ),
            ];
            let raw_json_schema = json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {
                    "input": { "type": "string" },
                    "_input": { "type": "string" }
                },
                "anyOf": [
                    { "required": ["input"] },
                    { "required": ["_input"] }
                ],
                "additionalProperties": false
            });
            ToolDefinition {
                name: "edit".to_string(),
                description,
                parameters,
                raw_json_schema: Some(raw_json_schema),
            }
        }
    }
}

/// Immutable precomputed definitions shared by scoped discovery and mode derivation.
struct EditDefinitionCache {
    replace: ToolDefinition,
    patch: ToolDefinition,
    apply_patch: ToolDefinition,
    hashline: ToolDefinition,
    sloppy: ToolDefinition,
}

impl EditDefinitionCache {
    fn new() -> Self {
        Self {
            replace: build_definition_for(OmpEditMode::Replace),
            patch: build_definition_for(OmpEditMode::Patch),
            apply_patch: build_definition_for(OmpEditMode::ApplyPatch),
            hashline: build_definition_for(OmpEditMode::Hashline),
            sloppy: build_definition_for(OmpEditMode::Sloppy),
        }
    }

    fn for_mode(&self, mode: OmpEditMode) -> &ToolDefinition {
        match mode {
            OmpEditMode::Replace => &self.replace,
            OmpEditMode::Patch => &self.patch,
            OmpEditMode::ApplyPatch => &self.apply_patch,
            OmpEditMode::Hashline => &self.hashline,
            OmpEditMode::Sloppy => &self.sloppy,
        }
    }

    fn all(&self) -> [(&ToolDefinition, ConfigEditMode); 5] {
        [
            (&self.replace, ConfigEditMode::Replace),
            (&self.patch, ConfigEditMode::Patch),
            (&self.apply_patch, ConfigEditMode::ApplyPatch),
            (&self.hashline, ConfigEditMode::Hashline),
            (&self.sloppy, ConfigEditMode::Sloppy),
        ]
    }
}

static EDIT_DEFINITIONS: LazyLock<EditDefinitionCache> =
    LazyLock::new(EditDefinitionCache::new);

fn definition_for(mode: OmpEditMode) -> ToolDefinition {
    EDIT_DEFINITIONS.for_mode(mode).clone()
}
