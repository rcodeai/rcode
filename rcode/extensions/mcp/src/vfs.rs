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

#[derive(Serialize)]
struct InstructionsJson<'a> {
    source: &'a str,
    text: &'a str,
}

/// Appends the whole `"instructions"` object before the closing brace of an already-rendered JSON object.
fn append_instructions(base: &str, source: &str, text: &str) -> String {
    let mut out = String::with_capacity(base.len() + 64 + text.len());
    if let Some(head) = base.strip_suffix('}') {
        out.push_str(head);
    } else {
        out.push_str(base);
    }
    out.push_str(",\"instructions\":");
    if let Ok(encoded) = serde_json::to_string(&InstructionsJson { source, text }) {
        out.push_str(&encoded);
    } else {
        out.push_str("{\"source\":\"\",\"text\":\"\"}");
    }
    out.push('}');
    out
}

fn render_full_schema(
    context_server: &str,
    entry: &PublishedTool,
    instructions: Option<(&str, &str)>,
) -> String {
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
    match instructions {
        Some((source, text)) => append_instructions(&out, source, text),
        None => out,
    }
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

    /// Resolves instructions bound to the verified map context; `None` outer value refuses
    /// a stale read whose owner/generation/attempt/pin binding changed (`MCP-API-04`).
    fn bound_instructions(
        &self,
        context: &MapContext,
    ) -> Option<Option<(&'static str, String)>> {
        match self.shared.bound_instructions_for_context(context) {
            crate::state::BoundInstructions::Bound(value) => Some(value),
            crate::state::BoundInstructions::Mismatch => None,
        }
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
        let Some(effective) = self.bound_instructions(&context) else {
            return Ok(None);
        };
        let schema_value = entry.declaration.definition().raw_json_schema.as_ref();
        let schema_uri = entry.schema_ref_uri();
        // Existing schema decision runs first, independent of instructions.
        let base_text = if discovery.shared.always_show_schema() {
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
        // Append instructions whole only if they fit; never displace schema or flip truncated.
        let text = match effective {
            Some((source, value)) => {
                let with_instructions = append_instructions(&base_text, source, &value);
                if fits_detail_with_schema(&with_instructions, request.detail_max_chars) {
                    with_instructions
                } else {
                    base_text
                }
            }
            None => base_text,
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
                let Some(effective) = self.bound_instructions(&context) else {
                    return Ok(None);
                };
                let instructions = effective
                    .as_ref()
                    .map(|(source, text)| (*source, text.as_str()));
                let text = render_full_schema(&context.server_id, &entry, instructions);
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
                    instructions: crate::config::InstructionMode::Disabled,
                    custom_instructions: None,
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
            instructions: crate::config::InstructionMode::Disabled,
            custom_instructions: None,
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

#[cfg(test)]
mod mcp_instr_tests {
    use super::*;
    use crate::config::{InstructionMode, McpConfig, McpProtocolVersion, McpServerConfig, McpServerId, McpServerTransport, ToolPolicy};
    use crate::transport::{CancellationToken, HttpConfig, McpConnection, Revision, TransportConfig};
    use rcode_protocol::{AgentId, ContextMode, DeferredToolSet, NativeToolSelections, SessionId, ToolRegistry, TurnId};
    use serde_json::json;
    use std::collections::{BTreeMap, BTreeSet};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    struct LoopbackServer {
        port: u16,
        task: tokio::task::JoinHandle<()>,
    }

    impl LoopbackServer {
        async fn start(tool_name: &str, instructions: Option<&str>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
            let port = listener.local_addr().unwrap().port();
            let tool_name = tool_name.to_owned();
            let instructions = instructions.map(str::to_owned);
            let task = tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    let tool_name = tool_name.clone();
                    let instructions = instructions.clone();
                    tokio::spawn(async move {
                        handle_http(&mut stream, &tool_name, instructions.as_deref()).await;
                    });
                }
            });
            Self { port, task }
        }

        async fn shutdown(self) {
            self.task.abort();
            let _ = self.task.await;
        }
    }

    async fn read_http_request(stream: &mut TcpStream) -> Option<(String, Vec<u8>)> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
                let first = head.lines().next().unwrap_or("").to_owned();
                let mut len = 0usize;
                for line in head.lines().skip(1) {
                    if let Some((key, value)) = line.split_once(':') {
                        if key.trim().eq_ignore_ascii_case("content-length") {
                            len = value.trim().parse::<usize>().ok()?;
                        }
                    }
                }
                let mut body = buf[pos + 4..].to_vec();
                while body.len() < len {
                    let n = stream.read(&mut tmp).await.ok()?;
                    if n == 0 {
                        break;
                    }
                    body.extend_from_slice(&tmp[..n]);
                }
                body.truncate(len);
                return Some((first, body));
            }
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
    }

    async fn write_status(stream: &mut TcpStream, status: &str, extra_headers: &str, body: &str) {
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra_headers}Connection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(head.as_bytes()).await;
        if !body.is_empty() {
            let _ = stream.write_all(body.as_bytes()).await;
        }
        let _ = stream.shutdown().await;
    }

    async fn handle_http(stream: &mut TcpStream, tool_name: &str, instructions: Option<&str>) {
        let Some((first, raw)) = read_http_request(stream).await else {
            return;
        };
        if !first.starts_with("POST ") {
            write_status(stream, "405 Method Not Allowed", "", "").await;
            return;
        }
        let body: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);
        let method = body.get("method").and_then(Value::as_str).unwrap_or("");
        match method {
            "initialize" => {
                let mut result = json!({"protocolVersion":"2025-11-25","capabilities":{}});
                if let Some(text) = instructions {
                    result["instructions"] = json!(text);
                }
                let res = json!({"jsonrpc":"2.0","id":body["id"],"result":result});
                write_status(stream, "200 OK", "Mcp-Session-Id: sess-mcp-instr\r\n", &res.to_string()).await;
            }
            m if m.starts_with("notifications/") => {
                write_status(stream, "202 Accepted", "", "").await;
            }
            "tools/list" => {
                let res = json!({
                    "jsonrpc":"2.0",
                    "id":body["id"],
                    "result":{"tools":[{
                        "name":tool_name,
                        "description":"instr tool description",
                        "inputSchema":{"type":"object","properties":{"q":{"type":"string"}}}
                    }]}
                });
                write_status(stream, "200 OK", "", &res.to_string()).await;
            }
            _ => {
                let res = json!({"jsonrpc":"2.0","id":body["id"],"result":{}});
                write_status(stream, "200 OK", "", &res.to_string()).await;
            }
        }
    }

    fn server_cfg(port: u16, version: McpProtocolVersion) -> McpServerConfig {
        McpServerConfig {
            transport: McpServerTransport::StreamableHttp {
                url: format!("http://127.0.0.1:{port}/mcp"),
                headers: BTreeMap::new(),
                auth: None,
            },
            tool_policy: ToolPolicy::Allow,
            tool_mode: None,
            timeout_ms: 5_000,
            protocol_version: version,
            instructions: InstructionMode::Disabled,
            custom_instructions: None,
        }
    }

    struct Harness {
        shared: Arc<crate::state::McpShared>,
        discovery: Arc<Discovery>,
        provider: McpVirtualFiles,
        scope: Scope,
        agent: AgentContextState,
        turn: TurnState,
        selections: NativeToolSelections,
    }

    impl Harness {
        fn new(config: McpConfig) -> Self {
            let scope = Scope::new_root(serde_json::Map::new());
            let agent = AgentContextState {
                session_id: SessionId("sess-mcp-instr".into()),
                agent_id: AgentId("agent-mcp-instr".into()),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                allowed_tools: None,
                role: None,
            };
            let turn = TurnState {
                session_id: agent.session_id.clone(),
                agent_id: agent.agent_id.clone(),
                turn_id: TurnId("turn-mcp-instr".into()),
                iteration: 0,
                provider: String::new(),
                model: String::new(),
                started_at_ms: 0,
            };
            let selections = NativeToolSelections::new(agent.session_id.clone());
            scope.set_local(&keys::AGENT_CONTEXT, agent.clone());
            scope.set_local(&keys::TURN_STATE, turn.clone());
            scope.set_local(&keys::NATIVE_TOOL_SELECTIONS, selections.clone());
            let shared = Arc::new(crate::state::McpShared::new(config, 1));
            let discovery = Discovery::new(
                Arc::clone(&shared),
                DeferredToolSet::new(),
                Arc::new(ToolRegistry::new()),
                scope.clone(),
            );
            let provider = McpVirtualFiles::new(Arc::downgrade(&discovery), Arc::clone(&shared));
            Self { shared, discovery, provider, scope, agent, turn, selections }
        }

        fn req(&self, path: String, budget: Option<usize>) -> VirtualFileRequest {
            VirtualFileRequest {
                agent: self.agent.clone(),
                turn: self.turn.clone(),
                intent: FileOperation::Read,
                path,
                detail_max_chars: budget,
            }
        }

        async fn read_detail(&self, tool_name: &str, budget: Option<usize>) -> (VirtualFileSnapshot, Value) {
            let (_, entry) = self.discovery.find_server_tool_for_scope(&self.scope, "s1", tool_name).unwrap();
            let snap = self.provider.read(&self.scope, &self.req(format!("tools/{}", entry.ref_id), budget)).await.unwrap().unwrap();
            let value: Value = serde_json::from_str(&snap.text).unwrap();
            (snap, value)
        }

        async fn read_schema(&self, tool_name: &str, budget: Option<usize>) -> Value {
            let (_, entry) = self.discovery.find_server_tool_for_scope(&self.scope, "s1", tool_name).unwrap();
            let snap = self.provider.read(&self.scope, &self.req(format!("schemas/{}", entry.ref_id), budget)).await.unwrap().unwrap();
            serde_json::from_str(&snap.text).unwrap()
        }

        fn set_instructions(&self, server_id: &str, mode: InstructionMode, custom: Option<&str>) -> bool {
            let mut next = self.shared.config_snapshot().1.as_ref().clone();
            let entry = next.servers.get_mut(&McpServerId::parse(server_id).unwrap()).unwrap();
            entry.instructions = mode;
            entry.custom_instructions = custom.map(str::to_owned);
            self.shared.apply_config(next)
        }

        async fn connect_and_publish(&self, server_id: &str, port: u16, revision: Revision) -> Arc<McpConnection> {
            let digest = self.shared.server_identity_digest(server_id).unwrap();
            self.shared.confirm_local_enable(server_id, &digest);
            let generation = self.shared.config_generation();
            let attempt_id = self.shared.next_attempt_id();
            let conn = McpConnection::connect(
                TransportConfig::Http(HttpConfig {
                    url: format!("http://127.0.0.1:{port}/mcp"),
                    headers: BTreeMap::new(),
                    auth: None,
                    timeout_ms: 5_000,
                }),
                revision,
                generation,
                attempt_id,
                None,
                CancellationToken::new(),
            )
            .await
            .expect("connect loopback server");
            assert!(self.shared.install_live_connection(server_id, generation, attempt_id, conn.clone(), CancellationToken::new()));
            assert!(self.discovery.discover_and_publish(server_id, &digest, generation, attempt_id, conn.as_ref(), CancellationToken::new()).await.unwrap());
            conn
        }
    }

    #[tokio::test]
    async fn mcp_instr_modes_provenance_schema_first_fit_and_live_reload() {
        const SERVER_TEXT: &str = "SRV_TXT";
        const CUSTOM_TEXT: &str = "CUSTOM_CONFIGURED_INSTRUCTIONS";
        let server = LoopbackServer::start("alpha", Some(SERVER_TEXT)).await;
        let mut config = McpConfig::default();
        config.servers.insert(McpServerId::parse("s1").unwrap(), server_cfg(server.port, McpProtocolVersion::V2025_11_25));
        let h = Harness::new(config);
        let conn = h.connect_and_publish("s1", server.port, Revision::R2025).await;
        assert_eq!(conn.server_instructions(), Some(SERVER_TEXT));
        assert!(!format!("{conn:?}").contains(SERVER_TEXT));

        // Default disabled: neither detail nor schema exposes instructions; index stays body-free.
        let (_, disabled_detail) = h.read_detail("alpha", None).await;
        assert!(disabled_detail.get("instructions").is_none());
        assert!(h.read_schema("alpha", None).await.get("instructions").is_none());

        // Live switch to server mode: same connection (no reconnect), provenance source=server.
        assert!(h.set_instructions("s1", InstructionMode::Server, None));
        let (snap_server, detail_server) = h.read_detail("alpha", None).await;
        assert_eq!(detail_server["instructions"], json!({"source":"server","text":SERVER_TEXT}));
        assert_eq!(h.read_schema("alpha", None).await["instructions"], json!({"source":"server","text":SERVER_TEXT}));
        assert!(h.provider.confirm_detail_read(&h.scope, &h.req(format!("tools/{}", h.discovery.find_server_tool("s1", "alpha").unwrap().1.ref_id), None), &snap_server.version).unwrap());
        assert!(h.selections.snapshot().get("alpha").is_some());
        let index = h.provider.read(&h.scope, &h.req("index".to_owned(), None)).await.unwrap().unwrap();
        assert!(!index.text.contains(SERVER_TEXT));
        assert!(!index.text.contains("instructions"));

        // Schema decision first: schema fits alone, instructions only appended if whole object fits.
        assert!(h.shared.apply_config({
            let mut next = h.shared.config_snapshot().1.as_ref().clone();
            next.always_show_schema = true;
            next
        }));
        let (_, full) = h.read_detail("alpha", None).await;
        assert!(full.get("schema").is_some());
        assert_eq!(full["truncated"], false);
        let schema_uri = h.discovery.find_server_tool("s1", "alpha").unwrap().1.schema_ref_uri();
        let schema_ref = h.discovery.find_server_tool("s1", "alpha").unwrap().1.declaration.definition().raw_json_schema.clone();
        let base_with_schema = render_compact_detail("alpha", schema_ref.as_ref(), false, &schema_uri, DETAIL_GENERIC_HINT);
        let budget = base_with_schema.chars().count();
        let (_, tight) = h.read_detail("alpha", Some(budget)).await;
        assert!(tight.get("schema").is_some(), "instructions never displace schema");
        assert_eq!(tight["truncated"], false, "instructions never mark schema truncated");
        assert!(tight.get("instructions").is_none());
        // schemas/<ref> includes complete effective object regardless of compact omission.
        assert_eq!(h.read_schema("alpha", Some(budget)).await["instructions"], json!({"source":"server","text":SERVER_TEXT}));

        // Schema already omitted under tiny budget: instructions never flip truncated to false,
        // and fit whole when only the omitted-schema base + instructions budget is available.
        let omitted_base = render_compact_detail("alpha", None, true, &schema_uri, DETAIL_GENERIC_HINT);
        let omitted_with_instr_budget = append_instructions(&omitted_base, "server", SERVER_TEXT).chars().count();
        assert!(omitted_with_instr_budget < budget);
        let (_, tiny) = h.read_detail("alpha", Some(omitted_with_instr_budget)).await;
        assert!(tiny.get("schema").is_none());
        assert_eq!(tiny["truncated"], true);
        assert!(tiny.get("instructions").is_some());
        let (_, no_fit) = h.read_detail("alpha", Some(budget - 1)).await;
        assert_eq!(no_fit["truncated"], true);

        // Custom mode uses ONLY configured text, never handshake text; live text edit applies immediately.
        assert!(h.set_instructions("s1", InstructionMode::Custom, Some(CUSTOM_TEXT)));
        let (_, custom_detail) = h.read_detail("alpha", None).await;
        assert_eq!(custom_detail["instructions"], json!({"source":"custom","text":CUSTOM_TEXT}));
        assert_eq!(h.read_schema("alpha", None).await["instructions"], json!({"source":"custom","text":CUSTOM_TEXT}));
        assert!(h.set_instructions("s1", InstructionMode::Custom, Some("SECOND_CUSTOM")));
        let (_, custom2) = h.read_detail("alpha", None).await;
        assert_eq!(custom2["instructions"]["text"], "SECOND_CUSTOM");

        // Removing the current live connection never reuses stale handshake text in server mode.
        assert!(h.set_instructions("s1", InstructionMode::Server, None));
        let taken = h.shared.take_live_connection("s1");
        assert!(taken.is_some());
        let (_, after_disconnect) = h.read_detail("alpha", None).await;
        assert!(after_disconnect.get("instructions").is_none());

        drop(taken);
        drop(conn);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn mcp_instr_2026_and_missing_handshake_text_omit_server_source() {
        let server2025_missing = LoopbackServer::start("alpha", None).await;
        let server2026 = LoopbackServer::start("beta", None).await;
        let mut config = McpConfig::default();
        config.servers.insert(McpServerId::parse("s1").unwrap(), server_cfg(server2025_missing.port, McpProtocolVersion::V2025_11_25));
        config.servers.insert(McpServerId::parse("s2").unwrap(), server_cfg(server2026.port, McpProtocolVersion::default()));
        let h = Harness::new(config);

        let conn25 = h.connect_and_publish("s1", server2025_missing.port, Revision::R2025).await;
        assert_eq!(conn25.server_instructions(), None);
        assert!(h.set_instructions("s1", InstructionMode::Server, None));
        let (_, d25) = h.read_detail("alpha", None).await;
        assert!(d25.get("instructions").is_none(), "2025 missing text yields no server source");

        // 2026 connection never captures handshake text, even if a server would supply it.
        let conn26 = h.connect_and_publish("s2", server2026.port, Revision::R2026).await;
        assert_eq!(conn26.server_instructions(), None);
        assert!(h.set_instructions("s2", InstructionMode::Server, None));
        let (_, entry26) = h.discovery.find_server_tool("s2", "beta").unwrap();
        let snap26 = h.provider.read(&h.scope, &h.req(format!("tools/{}", entry26.ref_id), None)).await.unwrap().unwrap();
        let d26: Value = serde_json::from_str(&snap26.text).unwrap();
        assert!(d26.get("instructions").is_none(), "2026 has no handshake instructions");
        // Custom mode still works on 2026 and carries custom provenance.
        assert!(h.set_instructions("s2", InstructionMode::Custom, Some("C2026")));
        let snap26c = h.provider.read(&h.scope, &h.req(format!("tools/{}", entry26.ref_id), None)).await.unwrap().unwrap();
        let d26c: Value = serde_json::from_str(&snap26c.text).unwrap();
        assert_eq!(d26c["instructions"], json!({"source":"custom","text":"C2026"}));

        conn25.close().await;
        conn26.close().await;
        server2025_missing.shutdown().await;
        server2026.shutdown().await;
    }

    #[tokio::test]
    async fn mcp_instr_closed_or_cancelled_slot_never_leaks_server_text() {
        const SECRET: &str = "SLOT_ONLY_HANDSHAKE_SECRET";
        let server = LoopbackServer::start("alpha", Some(SECRET)).await;
        let mut config = McpConfig::default();
        config.servers.insert(McpServerId::parse("s1").unwrap(), server_cfg(server.port, McpProtocolVersion::V2025_11_25));
        let h = Harness::new(config);
        let conn = h.connect_and_publish("s1", server.port, Revision::R2025).await;
        assert!(h.set_instructions("s1", InstructionMode::Server, None));

        let (snap0, _) = h.read_detail("alpha", None).await;
        assert_eq!(serde_json::from_str::<Value>(&snap0.text).unwrap()["instructions"]["text"], SECRET);
        assert!(h.read_schema("alpha", None).await.to_string().contains(SECRET));

        // Close connection WITHOUT removing the live slot: slot still present but closed.
        conn.close().await;
        assert!(conn.is_closed());
        assert!(h.shared.current_connection("s1").is_some(), "slot intentionally still installed");
        let (snap_closed, _) = h.read_detail("alpha", None).await;
        assert!(!snap_closed.text.contains(SECRET));
        assert_eq!(serde_json::from_str::<Value>(&snap_closed.text).unwrap().get("instructions"), None);
        let schema_closed = h.read_schema("alpha", None).await;
        assert!(!schema_closed.to_string().contains(SECRET));
        assert!(schema_closed.get("instructions").is_none());

        // Rebind fresh open connection to map attempt, then cancel ONLY the slot token.
        let generation = h.shared.config_generation();
        let attempt_id2 = h.shared.next_attempt_id();
        let conn2 = McpConnection::connect(
            TransportConfig::Http(HttpConfig {
                url: format!("http://127.0.0.1:{}/mcp", server.port),
                headers: BTreeMap::new(),
                auth: None,
                timeout_ms: 5_000,
            }),
            Revision::R2025,
            generation,
            attempt_id2,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("connect second loopback connection");
        let slot_token = CancellationToken::new();
        assert!(h.shared.install_live_connection("s1", generation, attempt_id2, conn2.clone(), slot_token.clone()));
        let digest = h.shared.server_identity_digest("s1").unwrap();
        assert!(h.discovery.discover_and_publish("s1", &digest, generation, attempt_id2, conn2.as_ref(), CancellationToken::new()).await.unwrap());
        assert!(h.read_schema("alpha", None).await.to_string().contains(SECRET));
        slot_token.cancel();
        assert!(!conn2.is_closed());
        assert!(h.shared.current_connection("s1").is_some(), "cancelled slot still installed");
        let (snap_cancel, _) = h.read_detail("alpha", None).await;
        assert!(!snap_cancel.text.contains(SECRET));
        assert_eq!(serde_json::from_str::<Value>(&snap_cancel.text).unwrap().get("instructions"), None);
        let schema_cancel = h.read_schema("alpha", None).await;
        assert!(!schema_cancel.to_string().contains(SECRET));
        assert!(schema_cancel.get("instructions").is_none());

        conn2.close().await;
        drop(conn);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn mcp_instr_generation_attempt_binding_mismatch_refuses_both_routes() {
        let server = LoopbackServer::start("alpha", Some("GEN_SECRET")).await;
        let mut config = McpConfig::default();
        config.servers.insert(McpServerId::parse("s1").unwrap(), server_cfg(server.port, McpProtocolVersion::V2025_11_25));
        let h = Harness::new(config);
        let _conn = h.connect_and_publish("s1", server.port, Revision::R2025).await;
        assert!(h.set_instructions("s1", InstructionMode::Server, None));
        assert!(h.read_detail("alpha", None).await.0.text.contains("GEN_SECRET"));
        assert!(h.read_schema("alpha", None).await.to_string().contains("GEN_SECRET"));

        // Install a different attempt into the slot without republishing the map context.
        let generation = h.shared.config_generation();
        let other_attempt = h.shared.next_attempt_id();
        let conn_other = McpConnection::connect(
            TransportConfig::Http(HttpConfig {
                url: format!("http://127.0.0.1:{}/mcp", server.port),
                headers: BTreeMap::new(),
                auth: None,
                timeout_ms: 5_000,
            }),
            Revision::R2025,
            generation,
            other_attempt,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("connect other attempt");
        assert!(h.shared.install_live_connection("s1", generation, other_attempt, conn_other.clone(), CancellationToken::new()));
        let (_, entry) = h.discovery.find_server_tool("s1", "alpha").unwrap();
        // Map context still matches tool liveness; slot attempt drift must refuse BOTH reads whole.
        assert!(h.provider.read(&h.scope, &h.req(format!("tools/{}", entry.ref_id), None)).await.unwrap().is_none());
        assert!(h.provider.read(&h.scope, &h.req(format!("schemas/{}", entry.ref_id), None)).await.unwrap().is_none());
        conn_other.close().await;
        server.shutdown().await;
    }

    struct WsOwnerSource {
        read: Arc<rcode_config_contract::SourcedConfigRead>,
    }

    impl rcode_config_contract::WorkspaceProjectionSource for WsOwnerSource {
        fn read(&self) -> Option<Arc<rcode_config_contract::SourcedConfigRead>> {
            Some(self.read.clone())
        }
        fn snapshot_read(&self) -> (u64, Option<Arc<rcode_config_contract::SourcedConfigRead>>) {
            (1, Some(self.read.clone()))
        }
        fn current_revision(&self) -> u64 {
            1
        }
        fn changed(&self) -> rcode_config_contract::WorkspaceRevisionFuture<'_> {
            Box::pin(std::future::ready(1))
        }
        fn release_lease(&self) {}
    }

    struct WsOwnerGate;

    impl rcode_workspace_trust_contract::WorkspaceTrustGate for WsOwnerGate {
        fn snapshot(&self, _w: &std::path::Path) -> rcode_workspace_trust_contract::WorkspaceTrustSnapshot {
            rcode_workspace_trust_contract::WorkspaceTrustSnapshot {
                generation: 7,
                permission_version: 1,
                permissions: BTreeSet::from([rcode_workspace_trust_contract::PERMISSION_CONFIG_SHARED_MCP.to_owned()]),
                revocation_generations: BTreeMap::new(),
                revocations_known: true,
            }
        }
        fn load<'a>(&'a self, w: &'a std::path::Path) -> rcode_workspace_trust_contract::WorkspaceTrustFuture<'a, rcode_workspace_trust_contract::WorkspaceTrustSnapshot> {
            Box::pin(async move { Ok(self.snapshot(w)) })
        }
    }

    #[tokio::test]
    async fn mcp_instr_workspace_stale_generation_and_global_shadow_never_cross_sources() {
        use rcode_config_contract::{ConfigScope, ConfigSourceLayer, Disclosure, SourceFlags, SourcedConfigRead, SourcedConfigReadInput, WorkspaceProjectionSubscription};
        use rcode_protocol::SessionMeta;
        use crate::state::WorkspaceServerEntry;

        let shared = Arc::new(crate::state::McpShared::new(McpConfig::default(), 1));
        shared.set_trust_gate(Some(Arc::new(WsOwnerGate)));
        let cwd = std::path::PathBuf::from("/tmp/mcp-instr-owner-ws");
        let layer_snap = rcode_core::ConfigSnapshot::detached(serde_json::Map::new(), 1, 1);
        let pin = crate::discovery::WorkspaceToolPin {
            canonical_cwd: cwd.clone(),
            layer: ConfigSourceLayer::ProjectShared,
            pinned_revision: 1,
            pinned_layer: layer_snap.clone(),
            pinned_trust_generation: 7,
        };
        let read = Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
            scope: ConfigScope::Workspace { canonical_cwd: cwd.clone() },
            snapshot: layer_snap.clone(),
            global_layer: None,
            project_shared: Some(layer_snap.clone()),
            project_local: None,
            aggregate_source: Disclosure::Known(SourceFlags::default()),
            field_sources: Vec::new(),
            trust_generation: Some(7),
            global_fallback: false,
        }));
        let cursor = Arc::new(std::sync::Mutex::new(WorkspaceProjectionSubscription::from_source(Arc::new(WsOwnerSource { read }))));
        shared.register_workspace_cursor(&cwd, cursor);

        let mut ws_cfg = server_cfg(9, McpProtocolVersion::default());
        ws_cfg.instructions = InstructionMode::Custom;
        ws_cfg.custom_instructions = Some("WS_BOUND_TEXT".to_owned());
        let digest_ws = "ws-owner-digest".to_owned();
        shared.apply_workspace_servers(&cwd, BTreeMap::from([(
            "ws-own".to_owned(),
            WorkspaceServerEntry {
                local_id: "own".to_owned(),
                config: ws_cfg.clone(),
                identity_digest: digest_ws.clone(),
                pin: pin.clone(),
            },
        )]));
        let epoch = shared.workspace_server_fence_epoch(&cwd, "ws-own");
        assert!(shared.confirm_workspace_local_enable_if_current(&cwd, "ws-own", &digest_ws, epoch));

        let discovery = Discovery::new(Arc::clone(&shared), DeferredToolSet::new(), Arc::new(ToolRegistry::new()), Scope::new_root(serde_json::Map::new()));
        discovery.seed_test_workspace_publication(&cwd, "ws-own", &pin, &[("t", "ws desc")]);
        let provider = McpVirtualFiles::new(Arc::downgrade(&discovery), Arc::clone(&shared));

        let scope = Scope::new_root(serde_json::Map::new());
        let agent = AgentContextState {
            session_id: SessionId("sess-ws-own".into()),
            agent_id: AgentId("agent-ws-own".into()),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        };
        let turn = TurnState {
            session_id: agent.session_id.clone(),
            agent_id: agent.agent_id.clone(),
            turn_id: TurnId("turn-ws-own".into()),
            iteration: 0,
            provider: String::new(),
            model: String::new(),
            started_at_ms: 0,
        };
        scope.set_local(&keys::AGENT_CONTEXT, agent.clone());
        scope.set_local(&keys::TURN_STATE, turn.clone());
        scope.set_local(&keys::SESSION_META, SessionMeta {
            session_id: agent.session_id.clone(),
            title: None,
            directory: Some(cwd.clone()),
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        });
        let req = |path: String| VirtualFileRequest { agent: agent.clone(), turn: turn.clone(), intent: FileOperation::Read, path, detail_max_chars: None };

        let (context, entry) = discovery.find_server_tool_for_scope(&scope, "ws-own", "ws-t").unwrap();
        let detail_path = format!("tools/{}", entry.ref_id);
        let schema_path = format!("schemas/{}", entry.ref_id);
        assert!(provider.read(&scope, &req(detail_path.clone())).await.unwrap().unwrap().text.contains("WS_BOUND_TEXT"));
        assert!(provider.read(&scope, &req(schema_path.clone())).await.unwrap().unwrap().text.contains("WS_BOUND_TEXT"));

        // Instructions-only workspace edit bumps stored generation before map republish: old map context refuses BOTH reads.
        let mut ws_cfg_v2 = ws_cfg.clone();
        ws_cfg_v2.custom_instructions = Some("WS_V2_UNPUBLISHED".to_owned());
        shared.apply_workspace_servers(&cwd, BTreeMap::from([(
            "ws-own".to_owned(),
            WorkspaceServerEntry { local_id: "own".to_owned(), config: ws_cfg_v2, identity_digest: digest_ws.clone(), pin: pin.clone() },
        )]));
        assert!(matches!(shared.bound_instructions_for_context(&context), crate::state::BoundInstructions::Mismatch));
        assert!(provider.read(&scope, &req(detail_path.clone())).await.unwrap().is_none());
        assert!(provider.read(&scope, &req(schema_path.clone())).await.unwrap().is_none());
        // Unbound refusal records no selecting evidence for the stale generation.
        assert!(discovery.live_tool_for_scope(&scope, "ws-t").is_some());

        // Refresh map context to the current generation, then verify binding works again.
        discovery.seed_test_workspace_publication(&cwd, "ws-own", &pin, &[("t", "ws desc")]);
        let (fresh_ctx, fresh_entry) = discovery.find_server_tool_for_scope(&scope, "ws-own", "ws-t").unwrap();
        assert!(provider.read(&scope, &req(format!("tools/{}", fresh_entry.ref_id))).await.unwrap().unwrap().text.contains("WS_V2_UNPUBLISHED"));

        // Same-ID global config in global live config must never supply custom text to a workspace context.
        let mut global_cfg = McpConfig::default();
        let mut global_entry_cfg = server_cfg(10, McpProtocolVersion::default());
        global_entry_cfg.instructions = InstructionMode::Custom;
        global_entry_cfg.custom_instructions = Some("GLOBAL_SAME_ID_EVIL".to_owned());
        global_cfg.servers.insert(McpServerId::parse("ws-own").unwrap(), global_entry_cfg);
        assert!(shared.apply_config(global_cfg));
        // Naive scoped_server_config now prefers global by ID; context-bound lookup must not.
        assert_eq!(
            shared.scoped_server_config(Some(&cwd), "ws-own").and_then(|c| c.custom_instructions).as_deref(),
            Some("GLOBAL_SAME_ID_EVIL")
        );
        match shared.bound_instructions_for_context(&fresh_ctx) {
            crate::state::BoundInstructions::Bound(Some(("custom", text))) => assert_eq!(text, "WS_V2_UNPUBLISHED"),
            crate::state::BoundInstructions::Mismatch => {}
            _ => panic!("workspace context must never bind to global shadow text"),
        }
        for path in [format!("tools/{}", fresh_entry.ref_id), format!("schemas/{}", fresh_entry.ref_id)] {
            if let Some(snap) = provider.read(&scope, &req(path)).await.unwrap() {
                assert!(!snap.text.contains("GLOBAL_SAME_ID_EVIL"));
                assert!(snap.text.contains("WS_V2_UNPUBLISHED"));
            }
        }
    }
}
