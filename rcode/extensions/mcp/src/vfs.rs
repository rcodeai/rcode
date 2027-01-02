//! Read-only `mcp://` virtual file provider and selection authority (`MCP-API-04`).

use crate::discovery::{
    fresh_hex_id, CursorRecord, Discovery, MapContext, PublishedTool, SelectionEvidence,
    MAX_DESCRIPTION_SCALARS,
};
use crate::error::fixed_error;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, AgentContextState, DeferredToolSelectionAuthority, FileAction, FileOperation,
    NativeToolSelections, ToolOverlay, TurnState, VirtualFileCommit, VirtualFileCommitResult,
    VirtualFileProvider, VirtualFileRequest, VirtualFileRoute, VirtualFileSnapshot,
    VirtualFileVersion,
};
use serde::Serialize;
use serde_json::Value;
use std::sync::{Arc, Weak};

/// Fixed mode-neutral generic hint for compact detail snapshots (`MCP-API-04`).
pub(crate) const DETAIL_GENERIC_HINT: &str = "Selected for this live session. Runtime supplies invocation schema and instructions or waiting status at model dispatch; read schema_ref (mcp://schemas/<ref>) for explicit full schema inspection without selecting.";

enum VfsRoute<'a> {
    Index,
    IndexCursor(&'a str),
    Tool(&'a str),
    Schema(&'a str),
}

fn valid_ref_id(value: &str) -> bool {
    value.len() == 32 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn parse_route(path: &str) -> Option<VfsRoute<'_>> {
    if path.is_empty()
        || path.contains('%')
        || path.contains('\\')
        || path.chars().any(|ch| ch.is_control())
    {
        return None;
    }
    let segments: Vec<&str> = path.split('/').collect();
    if segments.iter().any(|segment| segment.is_empty() || *segment == "." || *segment == "..") {
        return None;
    }
    match segments.as_slice() {
        ["index"] => Some(VfsRoute::Index),
        ["index", cursor] => {
            if !cursor.is_empty()
                && cursor.len() <= 128
                && cursor.bytes().all(|byte| byte.is_ascii_hexdigit())
            {
                Some(VfsRoute::IndexCursor(cursor))
            } else {
                None
            }
        }
        ["tools", ref_id] if valid_ref_id(ref_id) => Some(VfsRoute::Tool(ref_id)),
        ["schemas", ref_id] if valid_ref_id(ref_id) => Some(VfsRoute::Schema(ref_id)),
        _ => None,
    }
}

/// Exact `tools/<nonempty ref>` single-segment suffix check for detail read budgets.
fn is_detail_budget_path(path: &str) -> bool {
    if path.contains('%') || path.contains('\\') {
        return false;
    }
    let Some(rest) = path.strip_prefix("tools/") else {
        return false;
    };
    !rest.is_empty()
        && !rest.contains('/')
        && rest != "."
        && rest != ".."
        && !rest.chars().any(|ch| ch.is_control())
}

fn validate_vfs_caller(scope: &Scope, request: &VirtualFileRequest) -> CoreResult<(AgentContextState, TurnState)> {
    let agent = scope
        .get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT)?
        .ok_or_else(|| CoreError::StateKeyMissing("agent.context".to_owned()))?;
    let turn = scope
        .get_inherited::<TurnState>(&keys::TURN_STATE)?
        .ok_or_else(|| CoreError::StateKeyMissing("turn.state".to_owned()))?;
    if agent != request.agent || turn != request.turn {
        return Err(CoreError::StateKeyMissing("agent.context".to_owned()));
    }
    Ok((agent, turn))
}

fn allowlist_and_overlay_pass(
    scope: &Scope,
    agent: &AgentContextState,
    tool_name: &str,
) -> CoreResult<bool> {
    if let Some(allowlist) = &agent.allowed_tools {
        if !allowlist.iter().any(|entry| entry.as_str() == tool_name) {
            return Ok(false);
        }
    }
    let overlay = ToolOverlay::merge_inherited(scope)?;
    Ok(!overlay.is_hidden(tool_name))
}

fn fits_detail_with_schema(text_with_schema: &str, detail_max_chars: Option<usize>) -> bool {
    match detail_max_chars {
        None => true,
        Some(budget) => text_with_schema.chars().count() <= budget,
    }
}

/// Renders compact fixed-order detail JSON without ever character-slicing inner JSON.
pub(crate) fn render_compact_detail(
    tool_name: &str,
    schema: Option<&Value>,
    truncated: bool,
    schema_uri: &str,
    hint: &str,
) -> String {
    let mut out = String::new();
    out.push_str("{\"name\":");
    out.push_str(&serde_json::to_string(tool_name).unwrap_or_else(|_| "\"\"".to_owned()));
    if let Some(schema_value) = schema {
        if let Ok(encoded) = serde_json::to_string(schema_value) {
            out.push_str(",\"schema\":");
            out.push_str(&encoded);
        }
    }
    out.push_str(",\"truncated\":");
    out.push_str(if truncated { "true" } else { "false" });
    out.push_str(",\"schema_ref\":");
    out.push_str(&serde_json::to_string(schema_uri).unwrap_or_else(|_| "\"\"".to_owned()));
    out.push_str(",\"hint\":");
    out.push_str(&serde_json::to_string(hint).unwrap_or_else(|_| "\"\"".to_owned()));
    out.push('}');
    out
}

fn render_full_schema(context_server: &str, entry: &PublishedTool) -> String {
    let include_description = entry.description.chars().count() <= MAX_DESCRIPTION_SCALARS;
    let mut out = String::new();
    out.push_str("{\"server\":");
    out.push_str(&serde_json::to_string(context_server).unwrap_or_else(|_| "\"\"".to_owned()));
    out.push_str(",\"name\":");
    out.push_str(&serde_json::to_string(&entry.tool_name).unwrap_or_else(|_| "\"\"".to_owned()));
    if include_description {
        out.push_str(",\"description\":");
        out.push_str(&serde_json::to_string(&entry.description).unwrap_or_else(|_| "\"\"".to_owned()));
    }
    out.push_str(",\"schema\":");
    let schema_value = entry
        .declaration
        .definition()
        .raw_json_schema
        .clone()
        .unwrap_or(Value::Null);
    if let Ok(encoded) = serde_json::to_string(&schema_value) {
        out.push_str(&encoded);
    }
    out.push('}');
    out
}

#[derive(Serialize)]
struct IndexItemJson<'a> {
    server: &'a str,
    name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<&'a str>,
    #[serde(rename = "ref")]
    ref_uri: &'a str,
}

#[derive(Serialize)]
struct IndexOmittedJson {
    ambiguous: u64,
    invalid_schema: u64,
    collision: u64,
    filter_budget: u64,
    page_budget: u64,
}

#[derive(Serialize)]
struct IndexPageJson<'a> {
    items: Vec<IndexItemJson<'a>>,
    next: Option<&'a str>,
    omitted: IndexOmittedJson,
}

#[derive(Serialize)]
struct ContinuationOmittedJson {
    page_budget: u64,
}

#[derive(Serialize)]
struct ContinuationPageJson<'a> {
    items: Vec<IndexItemJson<'a>>,
    next: Option<&'a str>,
    omitted: ContinuationOmittedJson,
}

/// Fixed-length stand-in matching a real 32-hex cursor token's serialized scalar length.
const RESERVED_NEXT_TOKEN: &str = "00000000000000000000000000000000";

fn render_index_page(
    entries: &[PublishedTool],
    next: Option<&str>,
    global_counts: Option<crate::discovery::OmissionCounts>,
    page_budget: u64,
) -> String {
    let items: Vec<IndexItemJson<'_>> = entries
        .iter()
        .map(|entry| IndexItemJson {
            server: &entry.server_id,
            name: &entry.tool_name,
            description: if entry.description.chars().count() <= MAX_DESCRIPTION_SCALARS {
                Some(entry.description.as_str())
            } else {
                None
            },
            ref_uri: &entry.reference,
        })
        .collect();
    match global_counts {
        Some(counts) => serde_json::to_string(&IndexPageJson {
            items,
            next,
            omitted: IndexOmittedJson {
                ambiguous: counts.ambiguous,
                invalid_schema: counts.invalid_schema,
                collision: counts.collision,
                filter_budget: counts.filter_budget,
                page_budget,
            },
        }),
        None => serde_json::to_string(&ContinuationPageJson {
            items,
            next,
            omitted: ContinuationOmittedJson { page_budget },
        }),
    }
    .unwrap_or_else(|_| "{\"items\":[],\"next\":null}".to_owned())
}

/// Shared VFS provider + selection authority backed by one `Discovery` evidence table.
pub struct McpVirtualFiles {
    discovery: Weak<Discovery>,
    shared: Arc<crate::state::McpShared>,
}

impl McpVirtualFiles {
    pub(crate) fn new(
        discovery: Weak<Discovery>,
        shared: Arc<crate::state::McpShared>,
    ) -> Self {
        Self { discovery, shared }
    }

    fn detail_read(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
        ref_id: &str,
        agent: &AgentContextState,
        discovery: &Arc<Discovery>,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        let Some((context, entry)) = discovery.find_by_ref_for_scope(scope, ref_id) else {
            return Ok(None);
        };
        if entry.tool_name.is_empty() || !self.is_live_entry(scope, &context, &entry, ref_id) {
            return Ok(None);
        }
        if !allowlist_and_overlay_pass(scope, agent, &entry.tool_name)? {
            return Ok(None);
        }
        let schema_value = entry.declaration.definition().raw_json_schema.as_ref();
        let schema_uri = entry.schema_ref_uri();
        let text = if discovery.shared.always_show_schema() {
            let candidate = render_compact_detail(
                &entry.tool_name,
                schema_value,
                false,
                &schema_uri,
                DETAIL_GENERIC_HINT,
            );
            if fits_detail_with_schema(&candidate, request.detail_max_chars) {
                candidate
            } else {
                render_compact_detail(
                    &entry.tool_name,
                    None,
                    true,
                    &schema_uri,
                    DETAIL_GENERIC_HINT,
                )
            }
        } else {
            render_compact_detail(
                &entry.tool_name,
                None,
                false,
                &schema_uri,
                DETAIL_GENERIC_HINT,
            )
        };
        let excerpt_nonempty = !text.trim().is_empty();
        let version = VirtualFileVersion(format!("mcp-{}", fresh_hex_id()));
        discovery.record_evidence(
            version.clone(),
            SelectionEvidence {
                server_id: context.server_id.clone(),
                tool_name: entry.tool_name.clone(),
                ref_id: entry.ref_id.clone(),
                schema_uri,
                binding_identity_digest: context.binding_identity_digest.clone(),
                config_generation: context.config_generation,
                declaration_version: entry.declaration.version(),
                reference: entry.reference.clone(),
                canonical_request_path: request.path.clone(),
                detail_max_chars: request.detail_max_chars,
                excerpt_nonempty,
                workspace: context.workspace.clone(),
            },
        );
        Ok(Some(VirtualFileSnapshot {
            text,
            version,
            feedback: None,
        }))
    }

    /// Paginates ONE coherent caller-eligible snapshot (`MCP-API-04`, `MCP-ACC-06`).
    fn read_index(
        &self,
        discovery: &Arc<Discovery>,
        scope: &Scope,
        agent: &AgentContextState,
        cursor: Option<&str>,
    ) -> CoreResult<VirtualFileSnapshot> {
        let overlay = ToolOverlay::merge_inherited(scope)?;
        let caller_allows = |tool_name: &str| -> bool {
            if let Some(allowlist) = &agent.allowed_tools {
                if !allowlist.iter().any(|entry| entry.as_str() == tool_name) {
                    return false;
                }
            }
            !overlay.is_hidden(tool_name)
        };
        let snapshot = discovery.index_snapshot(scope, cursor, &caller_allows)?;
        let is_page_one = cursor.is_none();
        let items = &snapshot.items;
        let page_size = snapshot.page_size;
        let max_chars = snapshot.max_chars;
        let start = snapshot.offset.min(items.len());
        let window_end = start.saturating_add(page_size).min(items.len());
        let global_counts = if is_page_one { Some(snapshot.counts) } else { None };

        let mut packed: Vec<PublishedTool> = Vec::new();
        let mut consumed_end = start;
        let mut page_budget: u64 = 0;
        let mut index = start;
        while index < window_end {
            let candidate = &items[index];
            let next_reservation = if index + 1 < items.len() {
                Some(RESERVED_NEXT_TOKEN)
            } else {
                None
            };
            // Fresh-page singleton envelope (`page_budget: 0`): a candidate that fails even a
            // fresh continuation singleton is genuinely oversized (never character-sliced).
            let cont_singleton =
                render_index_page(std::slice::from_ref(candidate), next_reservation, None, 0);
            if cont_singleton.chars().count() > max_chars {
                // Before consuming a skip, verify the FULL page with the incremented
                // `page_budget` (e.g. 9 -> 10 decimal digit growth) still fits `max_chars`.
                // Otherwise stop without consuming; the next fresh cursor page charges/skips
                // it against a fresh envelope, charging it exactly once with zero overflow.
                let after_skip_budget = page_budget.saturating_add(1);
                let after_skip_next = if index + 1 < items.len() {
                    Some(RESERVED_NEXT_TOKEN)
                } else {
                    None
                };
                let after_skip_text = render_index_page(
                    &packed,
                    after_skip_next,
                    global_counts,
                    after_skip_budget,
                );
                if after_skip_text.chars().count() > max_chars {
                    break;
                }
                page_budget = after_skip_budget;
                index += 1;
                consumed_end = index;
                continue;
            }
            if !is_page_one {
                // Cursor page: already uses the continuation omitted shape. Carried items are
                // never consumed and fit the fresh continuation singleton envelope above.
                packed.push(candidate.clone());
                let full = render_index_page(&packed, next_reservation, None, page_budget);
                if full.chars().count() <= max_chars {
                    index += 1;
                    consumed_end = index;
                    continue;
                }
                packed.pop();
                break;
            }
            // Page 1: singleton judged against fresh page-1 global-omitted envelope; when it
            // fits continuation only, perform the single bounded page-1 envelope transition
            // carrying the item unconsumed at `consumed_end` (== `index`).
            let p1_singleton = render_index_page(
                std::slice::from_ref(candidate),
                next_reservation,
                global_counts,
                0,
            );
            if p1_singleton.chars().count() > max_chars {
                break;
            }
            packed.push(candidate.clone());
            let full = render_index_page(&packed, next_reservation, global_counts, page_budget);
            if full.chars().count() <= max_chars {
                index += 1;
                consumed_end = index;
            } else {
                packed.pop();
                break;
            }
        }

        let next_offset = consumed_end;
        let next_token = if next_offset < items.len() {
            Some(fresh_hex_id())
        } else {
            None
        };
        let text = render_index_page(&packed, next_token.as_deref(), global_counts, page_budget);
        if let Some(token) = next_token {
            discovery.insert_cursor(
                token,
                CursorRecord {
                    publication_seq: snapshot.publication_seq.clone(),
                    eligible_order_digest: snapshot.eligible_order_digest,
                    next_offset,
                },
            );
        }
        Ok(VirtualFileSnapshot {
            text,
            version: VirtualFileVersion(format!("mcp-{}", fresh_hex_id())),
            feedback: None,
        })
    }

    fn is_live_entry(&self, scope: &Scope, context: &MapContext, entry: &PublishedTool, ref_id: &str) -> bool {
        let Some(discovery) = self.discovery.upgrade() else {
            return false;
        };
        let policy_ok = match &context.workspace {
            Some(pin) => self
                .shared
                .workspace_server_tool_policy(&pin.canonical_cwd, &context.server_id)
                .is_some_and(|policy| policy != crate::config::ToolPolicy::Deny),
            None => self
                .shared
                .server_tool_policy(&context.server_id)
                .is_some_and(|policy| policy != crate::config::ToolPolicy::Deny),
        };
        discovery.live_entry_for_scope(scope, context, entry)
            && discovery
                .live_tool_for_scope(scope, &entry.tool_name)
                .is_some_and(|live| {
                    live.context.server_id == context.server_id
                        && live.entry.ref_id == ref_id
                        && live.entry.declaration.version() == entry.declaration.version()
                })
            && policy_ok
    }
}

#[async_trait::async_trait]
impl VirtualFileProvider for McpVirtualFiles {
    fn detail_read_budget_chars(&self, request: &VirtualFileRequest) -> Option<usize> {
        if is_detail_budget_path(&request.path) {
            Some(self.shared.max_detail_chars())
        } else {
            None
        }
    }

    async fn read(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        if request.intent != FileOperation::Read {
            return Err(fixed_error());
        }
        let (agent, _turn) = validate_vfs_caller(scope, request)?;
        let route = parse_route(&request.path).ok_or_else(fixed_error)?;
        let Some(discovery) = self.discovery.upgrade() else {
            return Ok(None);
        };
        match route {
            VfsRoute::Index => self.read_index(&discovery, scope, &agent, None).map(Some),
            VfsRoute::IndexCursor(cursor) => {
                self.read_index(&discovery, scope, &agent, Some(cursor)).map(Some)
            }
            VfsRoute::Tool(ref_id) => self.detail_read(scope, request, ref_id, &agent, &discovery),
            VfsRoute::Schema(ref_id) => {
                let Some((context, entry)) = discovery.find_by_ref_for_scope(scope, ref_id) else {
                    return Ok(None);
                };
                if !self.is_live_entry(scope, &context, &entry, ref_id) {
                    return Ok(None);
                }
                if !allowlist_and_overlay_pass(scope, &agent, &entry.tool_name)? {
                    return Ok(None);
                }
                // Complete nonselecting snapshot: detail_max_chars ignored, never evidence-recorded.
                let text = render_full_schema(&context.server_id, &entry);
                Ok(Some(VirtualFileSnapshot {
                    text,
                    version: VirtualFileVersion(format!("mcp-{}", fresh_hex_id())),
                    feedback: None,
                }))
            }
        }
    }

    async fn commit(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
        _commit: VirtualFileCommit,
    ) -> CoreResult<VirtualFileCommitResult> {
        let _ = validate_vfs_caller(scope, request)?;
        Err(fixed_error())
    }

    async fn default_action(&self, request: &VirtualFileRequest) -> FileAction {
        if request.intent == FileOperation::Read && parse_route(&request.path).is_some() {
            FileAction::Allow
        } else {
            FileAction::Deny
        }
    }

    async fn route(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
    ) -> CoreResult<VirtualFileRoute> {
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let _ = validate_vfs_caller(scope, request)?;
        if request.intent != FileOperation::Read {
            return Err(fixed_error());
        }
        if parse_route(&request.path).is_none() {
            return Err(fixed_error());
        }
        Ok(VirtualFileRoute::Local)
    }
}

impl DeferredToolSelectionAuthority for McpVirtualFiles {
    fn confirm_detail_read(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
        version: &VirtualFileVersion,
    ) -> CoreResult<bool> {
        let discovery = match self.discovery.upgrade() {
            Some(value) => value,
            None => return Ok(false),
        };

        // 1. Scope AGENT_CONTEXT/TURN_STATE match request, session/agent consistent, Read of tools/<ref>.
        let Some(scope_agent) = scope.get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT)? else {
            return Ok(false);
        };
        let Some(scope_turn) = scope.get_inherited::<TurnState>(&keys::TURN_STATE)? else {
            return Ok(false);
        };
        if scope_agent != request.agent
            || scope_turn != request.turn
            || request.agent.session_id != request.turn.session_id
            || request.agent.agent_id != request.turn.agent_id
            || request.intent != FileOperation::Read
        {
            return Ok(false);
        }
        let Some(VfsRoute::Tool(path_ref_id)) = parse_route(&request.path) else {
            return Ok(false);
        };

        // 2. Version evidence match at exact path and detail_max_chars with nonempty excerpt.
        let Some(evidence) = discovery.evidence_clone(version) else {
            return Ok(false);
        };
        if evidence.canonical_request_path != request.path
            || evidence.detail_max_chars != request.detail_max_chars
            || !evidence.excerpt_nonempty
            || evidence.ref_id.as_str() != path_ref_id
        {
            return Ok(false);
        }

        // 3. Live published map entry still matches evidence and scoped Live passes.
        let Some((context, entry)) = discovery.find_server_tool_for_scope(
            scope,
            &evidence.server_id,
            &evidence.tool_name,
        ) else {
            return Ok(false);
        };
        let workspace_pin_matches = match (&context.workspace, &evidence.workspace) {
            (None, None) => true,
            (Some(current), Some(expected)) => {
                crate::discovery::pin_matches(Some(expected), current)
            }
            _ => false,
        };
        if context.binding_identity_digest != evidence.binding_identity_digest
            || context.config_generation != evidence.config_generation
            || entry.declaration.version() != evidence.declaration_version
            || entry.reference != evidence.reference
            || !workspace_pin_matches
            || !discovery.live_context_valid_for_scope(scope, &context)
            || !self.is_live_entry(scope, &context, &entry, &evidence.ref_id)
            || !allowlist_and_overlay_pass(scope, &scope_agent, &entry.tool_name).unwrap_or(false)
        {
            return Ok(false);
        }
        let Some(root_declaration) = discovery.deferred.get_for_scope(scope, &evidence.tool_name)
        else {
            return Ok(false);
        };
        if root_declaration.version() != evidence.declaration_version {
            return Ok(false);
        }

        // 4. Inherited NativeToolSelections bound to same session.
        let Some(selections) = scope.get_inherited::<NativeToolSelections>(&keys::NATIVE_TOOL_SELECTIONS)?
        else {
            return Ok(false);
        };
        if selections.session_id() != &request.agent.session_id
            || selections.session_id() != &request.turn.session_id
        {
            return Ok(false);
        }

        match selections.select(&root_declaration, Some(evidence.schema_uri)) {
            Ok(()) => Ok(true),
            Err(err @ CoreError::LimitExceeded { .. }) => Err(err),
            Err(_) => Ok(false),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_shapes_and_detail_budget_paths() {
        let ref_id = "0123456789abcdef0123456789abcdef";
        assert!(matches!(parse_route("index"), Some(VfsRoute::Index)));
        assert!(matches!(parse_route(&format!("tools/{ref_id}")), Some(VfsRoute::Tool(_))));
        assert!(matches!(parse_route(&format!("schemas/{ref_id}")), Some(VfsRoute::Schema(_))));
        assert!(parse_route(&format!("tools/{ref_id}/extra")).is_none());
        assert!(parse_route(&format!("tools/{ref_id}%20")).is_none());
        assert!(parse_route("tools/..\\x").is_none());
        assert!(parse_route("tools/short").is_none());

        assert!(is_detail_budget_path(&format!("tools/{ref_id}")));
        assert!(is_detail_budget_path("tools/nonempty"));
        assert!(!is_detail_budget_path("tools/"));
        assert!(!is_detail_budget_path(&format!("schemas/{ref_id}")));
        assert!(!is_detail_budget_path("index"));
    }

    #[test]
    fn compact_detail_whole_schema_fit_and_omit() {
        let schema = serde_json::json!({"type":"object","properties":{"a":{"type":"string"}}});
        let without = render_compact_detail("tool_x", None, false, "mcp://schemas/r", DETAIL_GENERIC_HINT);
        let parsed: Value = serde_json::from_str(&without).unwrap();
        assert_eq!(parsed["name"], "tool_x");
        assert_eq!(parsed["truncated"], false);
        assert!(parsed.get("schema").is_none());
        assert!(without.starts_with("{\"name\":\"tool_x\",\"truncated\":false"));

        let with = render_compact_detail("tool_x", Some(&schema), false, "mcp://schemas/r", DETAIL_GENERIC_HINT);
        assert!(with.starts_with("{\"name\":\"tool_x\",\"schema\":{"));
        let with_len = with.chars().count();
        assert!(fits_detail_with_schema(&with, Some(with_len)));
        assert!(!fits_detail_with_schema(&with, Some(with_len - 1)));

        let omitted = render_compact_detail("tool_x", None, true, "mcp://schemas/r", DETAIL_GENERIC_HINT);
        assert!(omitted.contains("\"truncated\":true"));
        assert!(!omitted.contains("\"schema\":{"));
    }

    mod index_tests {
        use super::*;
        use crate::config::{McpConfig, McpProtocolVersion, McpServerConfig, McpServerId, McpServerTransport, ToolPolicy};
        use crate::discovery::OmissionCounts;
        use rcode_protocol::{AgentId, ContextMode, DeferredToolSet, SessionId, ToolRegistry, TurnId};
        use serde_json::{json, Value};

        struct VfsHarness {
            discovery: Arc<Discovery>,
            provider: McpVirtualFiles,
            scope: Scope,
            agent: AgentContextState,
            turn: TurnState,
        }

        fn seed_counts() -> OmissionCounts {
            OmissionCounts {
                ambiguous: 3,
                invalid_schema: 4,
                collision: 5,
                filter_budget: 6,
            }
        }

        fn make_harness(
            page_size: usize,
            max_chars: usize,
            specs: &[(&str, &str)],
        ) -> VfsHarness {
            let mut config = McpConfig::default();
            config.index_page_size = page_size;
            config.index_max_chars = max_chars;
            config.servers.insert(
                McpServerId::parse("s1").unwrap(),
                McpServerConfig {
                    transport: McpServerTransport::StreamableHttp {
                        url: "http://127.0.0.1:9/mcp".into(),
                        headers: BTreeMap::new(),
                        auth: None,
                    },
                    tool_policy: ToolPolicy::Allow,
                    tool_mode: None,
                    timeout_ms: 1_000,
                    protocol_version: McpProtocolVersion::default(),
                },
            );
            let shared = Arc::new(crate::state::McpShared::new(config, 1));
            let digest = shared.server_identity_digest("s1").unwrap();
            shared.confirm_local_enable("s1", &digest);

            let scope = Scope::new_root(serde_json::Map::new());
            let agent = AgentContextState {
                session_id: SessionId("sess-vfs".into()),
                agent_id: AgentId("agent-vfs".into()),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                allowed_tools: None,
                role: None,
            };
            let turn = TurnState {
                session_id: agent.session_id.clone(),
                agent_id: agent.agent_id.clone(),
                turn_id: TurnId("turn-vfs".into()),
                iteration: 0,
                provider: String::new(),
                model: String::new(),
                started_at_ms: 0,
            };
            scope.set_local(&keys::AGENT_CONTEXT, agent.clone());
            scope.set_local(&keys::TURN_STATE, turn.clone());

            let discovery = Discovery::new(
                Arc::clone(&shared),
                DeferredToolSet::new(),
                Arc::new(ToolRegistry::new()),
                scope.clone(),
            );
            discovery.seed_test_publication("s1", specs, seed_counts());
            let provider = McpVirtualFiles::new(Arc::downgrade(&discovery), Arc::clone(&shared));
            VfsHarness { discovery, provider, scope, agent, turn }
        }

        impl VfsHarness {
            fn request_for(&self, agent: &AgentContextState, path: &str) -> VirtualFileRequest {
                VirtualFileRequest {
                    agent: agent.clone(),
                    turn: self.turn.clone(),
                    intent: FileOperation::Read,
                    path: path.to_owned(),
                    detail_max_chars: None,
                }
            }

            async fn read_ok(&self, agent: &AgentContextState, path: &str) -> Value {
                let snap = self
                    .provider
                    .read(&self.scope, &self.request_for(agent, path))
                    .await
                    .expect("index read ok")
                    .expect("index snapshot present");
                serde_json::from_str(&snap.text).expect("valid page json")
            }
        }

        use std::collections::BTreeMap;

        #[tokio::test]
        async fn index_filters_caller_allowlist_and_overlay_before_pagination_without_touching_omitted() {
            let h = make_harness(
                10,
                16_000,
                &[("a", "alpha desc"), ("b", "SECRET_DESC_B"), ("c", "gamma desc")],
            );
            let full = h.read_ok(&h.agent, "index").await;
            let full_names: Vec<&str> = full["items"].as_array().unwrap().iter().map(|i| i["name"].as_str().unwrap()).collect();
            assert_eq!(full_names, vec!["a", "b", "c"]);
            assert_eq!(full["next"], Value::Null);
            assert_eq!(full["omitted"]["ambiguous"], 3);
            assert_eq!(full["omitted"]["invalid_schema"], 4);
            assert_eq!(full["omitted"]["collision"], 5);
            assert_eq!(full["omitted"]["filter_budget"], 6);
            assert_eq!(full["omitted"]["page_budget"], 0);
            for item in full["items"].as_array().unwrap() {
                assert!(item.get("schema").is_none());
            }

            let mut narrowed = h.agent.clone();
            narrowed.allowed_tools = Some(vec!["a".into(), "c".into()]);
            h.scope.set_local(&keys::AGENT_CONTEXT, narrowed.clone());
            let mut overlay = ToolOverlay::new();
            overlay.hide("c");
            h.scope.set_local(&keys::TOOL_OVERLAY, overlay);

            let snap = h
                .provider
                .read(&h.scope, &h.request_for(&narrowed, "index"))
                .await
                .unwrap()
                .unwrap();
            assert!(!snap.text.contains("SECRET_DESC_B"));
            assert!(!snap.text.contains("gamma desc"));
            let filtered: Value = serde_json::from_str(&snap.text).unwrap();
            assert_eq!(filtered["items"].as_array().unwrap().len(), 1);
            assert_eq!(filtered["items"][0]["name"], "a");
            assert_eq!(filtered["omitted"]["ambiguous"], 3);
            assert_eq!(filtered["omitted"]["page_budget"], 0);
        }

        #[tokio::test]
        async fn cursor_rejects_eligibility_digest_or_publication_change_and_omits_globals() {
            let h = make_harness(1, 16_000, &[("a", "alpha"), ("b", "beta"), ("c", "gamma")]);
            let p1 = h.read_ok(&h.agent, "index").await;
            assert_eq!(p1["items"][0]["name"], "a");
            let token = p1["next"].as_str().unwrap().to_owned();

            let p2 = h.read_ok(&h.agent, &format!("index/{token}")).await;
            assert_eq!(p2["items"][0]["name"], "b");
            assert_eq!(p2["omitted"], json!({"page_budget": 0}));
            assert_eq!(p2["omitted"].as_object().unwrap().len(), 1);

            // Eligibility-order change (overlay hide) with identical publication_seq -> FixedError.
            let mut overlay = ToolOverlay::new();
            overlay.hide("b");
            h.scope.set_local(&keys::TOOL_OVERLAY, overlay);
            let err = h
                .provider
                .read(&h.scope, &h.request_for(&h.agent, &format!("index/{token}")))
                .await;
            assert!(err.is_err(), "eligibility digest mismatch must fail closed");

            // Restoring the exact eligible order makes the unchanged-publication cursor valid again.
            h.scope.set_local(&keys::TOOL_OVERLAY, ToolOverlay::new());
            let ok_again = h
                .provider
                .read(&h.scope, &h.request_for(&h.agent, &format!("index/{token}")))
                .await;
            assert!(ok_again.is_ok());

            // Publication sequence change at same eligible entries -> FixedError.
            h.discovery.seed_test_publication("s1", &[("a", "alpha"), ("b", "beta"), ("c", "gamma")], seed_counts());
            let stale_pub = h
                .provider
                .read(&h.scope, &h.request_for(&h.agent, &format!("index/{token}")))
                .await;
            assert!(stale_pub.is_err(), "publication_seq mismatch must fail closed");
            let unknown = h
                .provider
                .read(&h.scope, &h.request_for(&h.agent, &format!("index/{}", "0".repeat(32))))
                .await;
            assert!(unknown.is_err());

            // Never selects.
            let v = h.provider.read(&h.scope, &h.request_for(&h.agent, "index")).await.unwrap().unwrap().version;
            assert!(!h.provider.confirm_detail_read(&h.scope, &h.request_for(&h.agent, "index"), &v).unwrap());
        }

        #[tokio::test]
        async fn oversized_singleton_charged_once_and_carried_item_recovered() {
            // Use an oversized tool NAME (>256-char descriptions are omitted from index items).
            let long_name = format!("big_{}", "x".repeat(500));
            let probe = make_harness(10, 16_000, &[("a", "same"), (long_name.as_str(), "small"), ("c", "same")]);
            let counts = seed_counts();
            let pa = probe.discovery.find_server_tool("s1", "a").unwrap().1;
            let pbig = probe.discovery.find_server_tool("s1", long_name.as_str()).unwrap().1;
            // Budget fits one singleton (with page-1 envelope and token reservation) but not two.
            let budget = render_index_page(std::slice::from_ref(&pa), Some(RESERVED_NEXT_TOKEN), Some(counts), 0).chars().count();
            let two = render_index_page(
                &[pa.clone(), probe.discovery.find_server_tool("s1", "c").unwrap().1],
                None,
                Some(counts),
                1,
            );
            assert!(two.chars().count() > budget);
            assert!(
                render_index_page(std::slice::from_ref(&pbig), Some(RESERVED_NEXT_TOKEN), None, 0)
                    .chars()
                    .count()
                    > budget,
                "oversized item must exceed the continuation singleton envelope"
            );

            let h = make_harness(10, budget, &[("a", "same"), (long_name.as_str(), "small"), ("c", "same")]);
            let p1_snap = h.provider.read(&h.scope, &h.request_for(&h.agent, "index")).await.unwrap().unwrap();
            assert!(p1_snap.text.chars().count() <= budget);
            let p1: Value = serde_json::from_str(&p1_snap.text).unwrap();
            assert_eq!(p1["items"].as_array().unwrap().len(), 1);
            assert_eq!(p1["items"][0]["name"], "a");
            assert_eq!(p1["omitted"]["page_budget"], 1, "oversized singleton charged on skipping page");
            let token = p1["next"].as_str().expect("continuation after consumed prefix").to_owned();

            let p2_snap = h.provider.read(&h.scope, &h.request_for(&h.agent, &format!("index/{token}"))).await.unwrap().unwrap();
            assert!(p2_snap.text.chars().count() <= budget);
            let p2: Value = serde_json::from_str(&p2_snap.text).unwrap();
            assert_eq!(p2["items"].as_array().unwrap().len(), 1);
            assert_eq!(p2["items"][0]["name"], "c", "carried item emitted on continuation, never skipped");
            assert_eq!(p2["omitted"], json!({"page_budget": 0}), "oversized item never charged twice");
            assert_eq!(p2["next"], Value::Null);
        }

        #[tokio::test]
        async fn page_one_envelope_transition_carries_item_unconsumed_then_emits_it() {
            let probe = make_harness(10, 16_000, &[("alpha", "same")]);
            let entry = probe.discovery.find_server_tool("s1", "alpha").unwrap().1;
            let cont_len = render_index_page(std::slice::from_ref(&entry), None, None, 0).chars().count();
            let p1_len = render_index_page(std::slice::from_ref(&entry), None, Some(seed_counts()), 0).chars().count();
            assert!(cont_len < p1_len, "continuation singleton must be smaller than page-1 envelope");
            drop(probe);

            let h = make_harness(10, cont_len, &[("alpha", "same")]);
            let s1 = h.provider.read(&h.scope, &h.request_for(&h.agent, "index")).await.unwrap().unwrap();
            assert!(s1.text.chars().count() <= cont_len);
            let page1: Value = serde_json::from_str(&s1.text).unwrap();
            assert_eq!(page1["items"].as_array().unwrap().len(), 0, "page-1 emits empty items without charging");
            assert_eq!(page1["omitted"]["page_budget"], 0);
            let token = page1["next"].as_str().expect("continuation cursor on envelope transition").to_owned();

            let s2 = h.provider.read(&h.scope, &h.request_for(&h.agent, &format!("index/{token}"))).await.unwrap().unwrap();
            assert!(s2.text.chars().count() <= cont_len);
            let page2: Value = serde_json::from_str(&s2.text).unwrap();
            assert_eq!(page2["items"].as_array().unwrap().len(), 1);
            assert_eq!(page2["items"][0]["name"], "alpha");
            assert_eq!(page2["omitted"], json!({"page_budget": 0}));
            assert_eq!(page2["next"], Value::Null);
        }

        #[tokio::test]
        async fn page_budget_nine_to_ten_growth_never_overflows_or_double_charges() {
            let mut names: Vec<String> = vec!["a".to_owned()];
            for i in 0..10 {
                names.push(format!("m_{i:02}_{}", "x".repeat(400)));
            }
            names.push("zz_tail".to_owned());
            let specs_owned: Vec<(String, &str)> =
                names.iter().cloned().map(|n| (n, "same")).collect();
            let specs: Vec<(&str, &str)> = specs_owned.iter().map(|(n, d)| (n.as_str(), *d)).collect();

            let probe = make_harness(64, 16_000, &specs);
            let pa = probe.discovery.find_server_tool("s1", "a").unwrap().1;
            // Exact page-1 serialized length with one packed item, 32-char next token, and
            // page_budget 9 (same digit width as 0); page_budget 10 adds one scalar.
            let budget = render_index_page(
                std::slice::from_ref(&pa),
                Some(RESERVED_NEXT_TOKEN),
                Some(seed_counts()),
                9,
            )
            .chars()
            .count();
            drop(probe);

            let h = make_harness(64, budget, &specs);
            let mut next_cursor: Option<String> = None;
            let mut page_count = 0usize;
            let mut total_skips = 0u64;
            let mut emitted_names: Vec<String> = Vec::new();
            loop {
                page_count += 1;
                assert!(page_count <= 6, "pagination must terminate without stuck loops");
                let path = match &next_cursor {
                    None => "index".to_owned(),
                    Some(token) => format!("index/{token}"),
                };
                let snap = h.provider.read(&h.scope, &h.request_for(&h.agent, &path)).await.unwrap().unwrap();
                assert!(snap.text.chars().count() <= budget, "page never exceeds index_max_chars");
                let page: Value = serde_json::from_str(&snap.text).unwrap();
                if page_count == 1 {
                    // Ninth skip fits; tenth would grow page_budget 9 -> 10 and must be deferred.
                    assert_eq!(page["omitted"]["page_budget"], 9);
                    assert_eq!(page["items"].as_array().unwrap().len(), 1);
                } else {
                    assert_eq!(page["omitted"].as_object().unwrap().len(), 1);
                }
                total_skips += page["omitted"]["page_budget"].as_u64().unwrap();
                for item in page["items"].as_array().unwrap() {
                    emitted_names.push(item["name"].as_str().unwrap().to_owned());
                }
                match page["next"].as_str() {
                    Some(token) => next_cursor = Some(token.to_owned()),
                    None => break,
                }
            }
            assert_eq!(total_skips, 10, "each oversized item charged exactly once across pages");
            assert_eq!(emitted_names, vec!["a".to_owned(), "zz_tail".to_owned()]);
        }
    }
}

#[cfg(test)]
mod w08_workspace_tests {
    use super::*;
    use crate::config::{
        McpConfig, McpProtocolVersion, McpServerConfig, McpServerId, McpServerTransport, ToolPolicy,
    };
    use crate::discovery::{Discovery, OmissionCounts, WorkspaceToolPin};
    use crate::state::{McpShared, WorkspaceServerEntry};
    use rcode_config_contract::{
        ConfigScope, ConfigSourceLayer, SourcedConfigRead, SourcedConfigReadInput,
        WorkspaceProjectionSource, WorkspaceProjectionSubscription, WorkspaceRevisionFuture,
    };
    use rcode_core::ConfigSnapshot;
    use rcode_protocol::{
        AgentId, ContextMode, DeferredToolSelectionAuthority, DeferredToolSet, NativeToolSelections,
        SessionId, SessionMeta, ToolRegistry, TurnId, VirtualFileProvider,
    };
    use rcode_workspace_trust_contract::{
        WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustSnapshot,
        PERMISSION_CONFIG_SHARED_MCP,
    };
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Path, PathBuf};
    use std::sync::Mutex as StdMutex;

    struct TestGate {
        state: StdMutex<(u64, BTreeSet<String>)>,
    }

    impl WorkspaceTrustGate for TestGate {
        fn snapshot(&self, _w: &Path) -> WorkspaceTrustSnapshot {
            let (generation, permissions) = self.state.lock().unwrap().clone();
            WorkspaceTrustSnapshot {
                generation,
                permission_version: 1,
                permissions,
                revocation_generations: BTreeMap::new(),
                revocations_known: true,
            }
        }

        fn load<'a>(&'a self, w: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
            let snapshot = self.snapshot(w);
            Box::pin(async move { Ok(snapshot) })
        }
    }

    struct TestSource {
        published: StdMutex<(u64, Option<Arc<SourcedConfigRead>>)>,
    }

    impl WorkspaceProjectionSource for TestSource {
        fn read(&self) -> Option<Arc<SourcedConfigRead>> {
            self.published.lock().unwrap().1.clone()
        }

        fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
            let guard = self.published.lock().unwrap();
            (guard.0, guard.1.clone())
        }

        fn current_revision(&self) -> u64 {
            self.published.lock().unwrap().0
        }

        fn changed(&self) -> WorkspaceRevisionFuture<'_> {
            let revision = self.current_revision();
            Box::pin(std::future::ready(revision))
        }

        fn release_lease(&self) {}
    }

    fn http_server_cfg() -> McpServerConfig {
        McpServerConfig {
            transport: McpServerTransport::StreamableHttp {
                url: "http://127.0.0.1:9/mcp".into(),
                headers: BTreeMap::new(),
                auth: None,
            },
            tool_policy: ToolPolicy::Allow,
            tool_mode: None,
            timeout_ms: 1_000,
            protocol_version: McpProtocolVersion::default(),
        }
    }

    fn global_mcp_config() -> McpConfig {
        let mut config = McpConfig::default();
        config
            .servers
            .insert(McpServerId::parse("g1").unwrap(), http_server_cfg());
        config
    }

    fn sourced_read(
        cwd: &Path,
        snapshot: Arc<ConfigSnapshot>,
        project_shared: Option<Arc<ConfigSnapshot>>,
        trust_generation: u64,
        fallback: bool,
    ) -> Arc<SourcedConfigRead> {
        Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
            scope: ConfigScope::Workspace { canonical_cwd: cwd.to_path_buf() },
            snapshot,
            global_layer: None,
            project_shared,
            project_local: None,
            aggregate_source: rcode_config_contract::Disclosure::Withheld,
            field_sources: Vec::new(),
            trust_generation: Some(trust_generation),
            global_fallback: fallback,
        }))
    }

    fn admit_project(
        shared: &Arc<McpShared>,
        cwd: &Path,
        local_id: &str,
    ) -> (WorkspaceToolPin, String, Arc<TestSource>) {
        let layer_snap = ConfigSnapshot::detached(serde_json::Map::new(), 1, 1);
        let pin = WorkspaceToolPin {
            canonical_cwd: cwd.to_path_buf(),
            layer: ConfigSourceLayer::ProjectShared,
            pinned_revision: 1,
            pinned_layer: layer_snap.clone(),
            pinned_trust_generation: 7,
        };
        let read = sourced_read(cwd, layer_snap, Some(pin.pinned_layer.clone()), 7, false);
        let source = Arc::new(TestSource { published: StdMutex::new((1, Some(read))) });
        let cursor = Arc::new(StdMutex::new(WorkspaceProjectionSubscription::from_source(
            source.clone(),
        )));
        shared.register_workspace_cursor(cwd, cursor);
        let effective_id = format!("ws-{local_id}");
        let digest = format!("digest-{local_id}-{}", cwd.to_string_lossy());
        shared.apply_workspace_servers(
            cwd,
            BTreeMap::from([(
                effective_id.clone(),
                WorkspaceServerEntry {
                    local_id: local_id.to_owned(),
                    config: http_server_cfg(),
                    identity_digest: digest.clone(),
                    pin: pin.clone(),
                },
            )]),
        );
        let epoch = shared.workspace_server_fence_epoch(cwd, &effective_id);
        assert!(shared.confirm_workspace_local_enable_if_current(
            cwd,
            &effective_id,
            &digest,
            epoch,
        ));
        (pin, effective_id, source)
    }

    fn session_scope(
        cwd: &Path,
        suffix: &str,
    ) -> (Scope, AgentContextState, TurnState, NativeToolSelections) {
        let scope = Scope::new_root(serde_json::Map::new());
        let session_id = SessionId(format!("sess-{suffix}"));
        let agent_id = AgentId(format!("agent-{suffix}"));
        let agent = AgentContextState {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        };
        let turn = TurnState {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: TurnId(format!("turn-{suffix}")),
            iteration: 0,
            provider: String::new(),
            model: String::new(),
            started_at_ms: 0,
        };
        let meta = SessionMeta {
            session_id,
            title: None,
            directory: Some(cwd.to_path_buf()),
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let selections = NativeToolSelections::new(agent.session_id.clone());
        scope.set_local(&keys::SESSION_META, meta);
        scope.set_local(&keys::AGENT_CONTEXT, agent.clone());
        scope.set_local(&keys::TURN_STATE, turn.clone());
        scope.set_local(&keys::NATIVE_TOOL_SELECTIONS, selections.clone());
        (scope, agent, turn, selections)
    }

    fn request(agent: &AgentContextState, turn: &TurnState, path: &str) -> VirtualFileRequest {
        VirtualFileRequest {
            agent: agent.clone(),
            turn: turn.clone(),
            intent: FileOperation::Read,
            path: path.to_owned(),
            detail_max_chars: None,
        }
    }

    #[tokio::test]
    async fn w08_lost_hint_fallback_and_release_immediately_withdraw_vfs_live_and_selection() {
        let shared = Arc::new(McpShared::new(McpConfig::default(), 1));
        let gate = Arc::new(TestGate {
            state: StdMutex::new((
                7,
                BTreeSet::from([PERMISSION_CONFIG_SHARED_MCP.to_owned()]),
            )),
        });
        shared.set_trust_gate(Some(gate.clone()));
        let cwd = PathBuf::from("/w08/lost-hint-a");
        let (pin, server_id, source) = admit_project(&shared, &cwd, "sa");
        let discovery = Discovery::new(
            Arc::clone(&shared),
            DeferredToolSet::new(),
            Arc::new(ToolRegistry::new()),
            Scope::new_root(serde_json::Map::new()),
        );
        discovery.seed_test_workspace_publication(&cwd, &server_id, &pin, &[("keep", "keep desc")]);
        let (scope, agent, turn, selections) = session_scope(&cwd, "lh-a");
        let provider = McpVirtualFiles::new(Arc::downgrade(&discovery), Arc::clone(&shared));

        let index = provider.read(&scope, &request(&agent, &turn, "index")).await.unwrap().unwrap();
        assert!(index.text.contains("ws-keep"));
        let (_, entry) = discovery.find_server_tool_for_scope(&scope, &server_id, "ws-keep").unwrap();
        let detail_path = format!("tools/{}", entry.ref_id);
        let detail_req = request(&agent, &turn, &detail_path);
        let detail = provider.read(&scope, &detail_req).await.unwrap().unwrap();
        assert!(provider.confirm_detail_read(&scope, &detail_req, &detail.version).unwrap());
        assert!(selections.snapshot().get("ws-keep").is_some());
        let revision_before = selections.snapshot().revision();

        // Dropped-hint revocation: source switches to global fallback at new trust generation
        // without ANY MCP notification, clear_server or reconcile call.
        gate.state.lock().unwrap().0 = 8;
        let fallback_layer = ConfigSnapshot::detached(serde_json::Map::new(), 2, 2);
        *source.published.lock().unwrap() = (
            2,
            Some(sourced_read(&cwd, fallback_layer, None, 8, true)),
        );

        assert!(discovery.live_tool_for_scope(&scope, "ws-keep").is_none());
        let after_index = provider.read(&scope, &request(&agent, &turn, "index")).await.unwrap().unwrap();
        assert!(!after_index.text.contains("ws-keep"));
        assert!(provider.read(&scope, &detail_req).await.unwrap().is_none());
        let schema_req = request(&agent, &turn, &entry.schema_ref_uri().trim_start_matches("mcp://"));
        assert!(provider.read(&scope, &schema_req).await.unwrap().is_none());
        assert!(!provider.confirm_detail_read(&scope, &detail_req, &detail.version).unwrap());
        assert_eq!(selections.snapshot().revision(), revision_before);

        // Terminal lease release `(rev, None)` is equally immediate and never requires a hint.
        *source.published.lock().unwrap() = (3, None);
        assert!(discovery.live_tool_for_scope(&scope, "ws-keep").is_none());
        assert!(provider.read(&scope, &detail_req).await.unwrap().is_none());
        assert!(!provider.confirm_detail_read(&scope, &detail_req, &detail.version).unwrap());
        assert_eq!(selections.snapshot().revision(), revision_before);
    }

    #[tokio::test]
    async fn w08_global_priority_both_orders_and_cross_workspace_vfs_isolation() {
        let shared = Arc::new(McpShared::new(global_mcp_config(), 1));
        let digest = shared.server_identity_digest("g1").unwrap();
        shared.confirm_local_enable("g1", &digest);
        let gate = Arc::new(TestGate {
            state: StdMutex::new((
                7,
                BTreeSet::from([PERMISSION_CONFIG_SHARED_MCP.to_owned()]),
            )),
        });
        shared.set_trust_gate(Some(gate));
        let cwd_a = PathBuf::from("/w08/prio-a");
        let cwd_b = PathBuf::from("/w08/prio-b");
        let (pin_a, server_a, _src_a) = admit_project(&shared, &cwd_a, "sa");
        let (pin_b, server_b, _src_b) = admit_project(&shared, &cwd_b, "sb");
        let deferred = DeferredToolSet::new();
        let discovery = Discovery::new(
            Arc::clone(&shared),
            deferred.clone(),
            Arc::new(ToolRegistry::new()),
            Scope::new_root(serde_json::Map::new()),
        );

        // Case 1: global first -> project ws-x pre-omitted.
        discovery.seed_test_publication("g1", &[("ws-x", "global x")], OmissionCounts::default());
        let (scope_a, agent_a, turn_a, _) = session_scope(&cwd_a, "pa");
        let (scope_b, agent_b, turn_b, _) = session_scope(&cwd_b, "pb");
        discovery.seed_test_workspace_publication(
            &cwd_a,
            &server_a,
            &pin_a,
            &[("x", "project x"), ("late", "late a"), ("keep", "keep a")],
        );
        assert!(discovery.find_server_tool_for_scope(&scope_a, &server_a, "ws-x").is_none());
        assert!(discovery.find_server_tool_for_scope(&scope_a, &server_a, "ws-late").is_some());

        // Workspace B publishes the identical `ws-late` alias concurrently without collision.
        discovery.seed_test_workspace_publication(
            &cwd_b,
            &server_b,
            &pin_b,
            &[("late", "late b"), ("b_keep", "keep b")],
        );
        let a_late_before = deferred.get_for_scope(&scope_a, "ws-late").unwrap();
        let b_late_before = deferred.get_for_scope(&scope_b, "ws-late").unwrap();
        assert_ne!(a_late_before.version(), b_late_before.version());
        assert_ne!(a_late_before.definition().description, b_late_before.definition().description);

        // Case 2: late global `ws-late` succeeds unblocked and cuts over ONLY conflicting aliases
        // in both workspaces while their distinct keep tools remain live.
        discovery.seed_test_publication(
            "g1",
            &[("ws-x", "global x"), ("ws-late", "global late")],
            OmissionCounts::default(),
        );
        let global_late_version = deferred.get("ws-late").unwrap().version();
        assert_eq!(deferred.get_for_scope(&scope_a, "ws-late").unwrap().version(), global_late_version);
        assert_eq!(deferred.get_for_scope(&scope_b, "ws-late").unwrap().version(), global_late_version);
        assert!(discovery.find_server_tool_for_scope(&scope_a, &server_a, "ws-late").is_none());
        assert!(discovery.find_server_tool_for_scope(&scope_b, &server_b, "ws-late").is_none());
        assert!(discovery.live_tool_for_scope(&scope_a, "ws-keep").is_some());
        assert!(discovery.live_tool_for_scope(&scope_b, "ws-b_keep").is_some());

        // Cross-workspace ref and index isolation; global metadata remains visible to both.
        let (_, keep_a) = discovery.find_server_tool_for_scope(&scope_a, &server_a, "ws-keep").unwrap();
        let provider = McpVirtualFiles::new(Arc::downgrade(&discovery), Arc::clone(&shared));
        let foreign_detail = request(&agent_b, &turn_b, &format!("tools/{}", keep_a.ref_id));
        assert!(provider.read(&scope_b, &foreign_detail).await.unwrap().is_none());
        let b_index = provider.read(&scope_b, &request(&agent_b, &turn_b, "index")).await.unwrap().unwrap();
        assert!(!b_index.text.contains("ws-keep"));
        assert!(b_index.text.contains("ws-b_keep"));
        assert!(b_index.text.contains("ws-late"));
        let a_index = provider.read(&scope_a, &request(&agent_a, &turn_a, "index")).await.unwrap().unwrap();
        assert!(a_index.text.contains("ws-keep"));
        assert!(!a_index.text.contains("ws-b_keep"));
    }
}
