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

fn render_index_page(
    slice: &[PublishedTool],
    take: usize,
    next: Option<&str>,
    ambiguous: u64,
    invalid_schema: u64,
    collision: u64,
    filter_budget: u64,
) -> String {
    let page_budget = (slice.len() - take) as u64;
    let items: Vec<IndexItemJson<'_>> = slice[..take]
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
    let page = IndexPageJson {
        items,
        next,
        omitted: IndexOmittedJson {
            ambiguous,
            invalid_schema,
            collision,
            filter_budget,
            page_budget,
        },
    };
    serde_json::to_string(&page).unwrap_or_else(|_| "{\"items\":[]}".to_owned())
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
        let Some((context, entry)) = discovery.find_by_ref(ref_id) else {
            return Ok(None);
        };
        if entry.tool_name.is_empty() || !self.is_live_entry(&context, &entry, ref_id) {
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
            },
        );
        Ok(Some(VirtualFileSnapshot {
            text,
            version,
            feedback: None,
        }))
    }

    fn read_index(
        &self,
        discovery: &Arc<Discovery>,
        cursor: Option<&str>,
    ) -> CoreResult<VirtualFileSnapshot> {
        let (offset, omitted_base) = match cursor {
            None => (0usize, discovery.global_counts()),
            Some(token) => {
                let Some((seq_vec, next_offset)) = discovery.cursor_record(token) else {
                    return Err(fixed_error());
                };
                if seq_vec != discovery.publication_seq_vec() {
                    return Err(fixed_error());
                }
                (next_offset, crate::discovery::OmissionCounts::default())
            }
        };
        let items = discovery.index_items();
        let page_size = discovery.shared.index_page_size();
        let max_chars = discovery.shared.index_max_chars();
        let start = offset.min(items.len());
        let slice_end = start.saturating_add(page_size).min(items.len());
        let slice = &items[start..slice_end];
        let next_cursor = if slice_end < items.len() {
            Some(fresh_hex_id())
        } else {
            None
        };
        let next_seq_vec = discovery.publication_seq_vec();

        let fits = |take: usize| -> bool {
            let text = render_index_page(
                slice,
                take,
                next_cursor.as_deref(),
                omitted_base.ambiguous,
                omitted_base.invalid_schema,
                omitted_base.collision,
                omitted_base.filter_budget,
            );
            text.chars().count() <= max_chars
        };
        let mut take = 0usize;
        for candidate in 1..=slice.len() {
            if fits(candidate) {
                take = candidate;
            } else {
                break;
            }
        }
        let text = render_index_page(
            slice,
            take,
            next_cursor.as_deref(),
            omitted_base.ambiguous,
            omitted_base.invalid_schema,
            omitted_base.collision,
            omitted_base.filter_budget,
        );
        if let Some(token) = next_cursor {
            discovery.insert_cursor(
                token,
                CursorRecord {
                    publication_seq: next_seq_vec,
                    next_offset: slice_end,
                },
            );
        }
        Ok(VirtualFileSnapshot {
            text,
            version: VirtualFileVersion(format!("mcp-{}", fresh_hex_id())),
            feedback: None,
        })
    }

    fn is_live_entry(&self, context: &MapContext, entry: &PublishedTool, ref_id: &str) -> bool {
        let Some(discovery) = self.discovery.upgrade() else {
            return false;
        };
        discovery.live_context_valid(context)
            && discovery
                .live_tool(&entry.tool_name)
                .is_some_and(|live| {
                    live.context.server_id == context.server_id
                        && live.entry.ref_id == ref_id
                        && live.entry.declaration.version() == entry.declaration.version()
                })
            && self
                .shared
                .server_tool_policy(&context.server_id)
                .is_some_and(|policy| policy != crate::config::ToolPolicy::Deny)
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
            VfsRoute::Index => self.read_index(&discovery, None).map(Some),
            VfsRoute::IndexCursor(cursor) => self.read_index(&discovery, Some(cursor)).map(Some),
            VfsRoute::Tool(ref_id) => self.detail_read(scope, request, ref_id, &agent, &discovery),
            VfsRoute::Schema(ref_id) => {
                let Some((context, entry)) = discovery.find_by_ref(ref_id) else {
                    return Ok(None);
                };
                if !self.is_live_entry(&context, &entry, ref_id) {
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

        // 3. Live published map entry still matches evidence and Live(tool_name) passes.
        let Some((context, entry)) = discovery.find_server_tool(&evidence.server_id, &evidence.tool_name)
        else {
            return Ok(false);
        };
        if context.binding_identity_digest != evidence.binding_identity_digest
            || context.config_generation != evidence.config_generation
            || entry.declaration.version() != evidence.declaration_version
            || entry.reference != evidence.reference
            || !discovery.live_context_valid(&context)
            || !self.is_live_entry(&context, &entry, &evidence.ref_id)
        {
            return Ok(false);
        }
        let Some(root_declaration) = discovery.deferred.get(&evidence.tool_name) else {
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
}
