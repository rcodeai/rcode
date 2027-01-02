//! Explicit `mcp_load` tool for discovering and loading MCP servers/tools (`MCP-API-04`, `CTR-INV-12`).

use crate::discovery::{Discovery, LiveTool, MAX_DESCRIPTION_SCALARS};
use crate::state::{BoundInstructions, McpShared};
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, AgentContextState, NativeToolSelections, ParamType, ParameterSpec, Tool, ToolCallRequest,
    ToolCallResult, ToolDefinition, ToolOverlay, ToolPresentationHints, ToolResultDisplay,
    TurnState, WorkspacePolicy,
};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Canonical tool name for MCP server/tool discovery and loading (`MCP-API-04`).
pub const MCP_LOAD_TOOL_NAME: &str = "mcp_load";

const LOAD_HINT: &str = "Loaded for this live session. Follow Runtime's dispatch-time guidance to invoke loaded tools natively or via dynamic_tool.";
const LIST_HINT: &str = "Call mcp_load with servers and/or tools to load them into this session.";
const MAX_TARGET_ITEMS: usize = 4;

/// Built-in MCP loader tool registered on root `ToolRegistry` (`MCP-API-04`).
pub struct McpLoadTool {
    discovery: Arc<Discovery>,
    shared: Arc<McpShared>,
}

impl McpLoadTool {
    pub fn new(discovery: Arc<Discovery>, shared: Arc<McpShared>) -> Self {
        Self { discovery, shared }
    }
}

fn string_list_arg(arguments: &Map<String, Value>, key: &str) -> Vec<String> {
    arguments
        .get(key)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn format_target_list(servers: &[String], tools: &[String], is_list: bool) -> Option<String> {
    let mut labels: Vec<&str> = Vec::with_capacity(servers.len() + tools.len());
    for server in servers {
        labels.push(server.as_str());
    }
    for tool in tools {
        labels.push(tool.as_str());
    }
    if labels.is_empty() {
        return is_list.then(|| "list".to_owned());
    }
    if labels.len() <= MAX_TARGET_ITEMS {
        Some(labels.join(", "))
    } else {
        let shown = labels[..MAX_TARGET_ITEMS].join(", ");
        let remaining = labels.len() - MAX_TARGET_ITEMS;
        Some(format!("{shown}, +{remaining} more"))
    }
}

fn resolve_action(arguments: &Map<String, Value>, servers: &[String], tools: &[String]) -> CoreResult<&'static str> {
    match arguments.get("action").and_then(Value::as_str) {
        Some("list") => Ok("list"),
        Some("load") => Ok("load"),
        Some(other) => Err(CoreError::Config(format!(
            "invalid mcp_load action '{other}': expected 'list' or 'load'"
        ))),
        None => {
            if servers.is_empty() && tools.is_empty() {
                Ok("list")
            } else {
                Ok("load")
            }
        }
    }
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

fn bounded_description(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_DESCRIPTION_SCALARS {
        None
    } else {
        Some(trimmed)
    }
}

fn tool_matches_spec(live: &LiveTool, spec: &str) -> bool {
    if live.entry.tool_name == spec {
        return true;
    }
    if let Some((server, name)) = spec.split_once('/') {
        return live.entry.server_id == server
            && (live.entry.tool_name == name || live.entry.raw_tool_name == name);
    }
    false
}

fn definition_schema(live: &LiveTool) -> Value {
    live.entry
        .declaration
        .definition()
        .raw_json_schema
        .clone()
        .unwrap_or_else(|| json!({"type": "object", "properties": {}}))
}

#[async_trait]
impl Tool for McpLoadTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: MCP_LOAD_TOOL_NAME.to_owned(),
            description: "List available MCP servers/tools or load MCP servers and/or specific tools into the current session.".to_owned(),
            parameters: vec![
                ParameterSpec {
                    name: "action".to_owned(),
                    description: "Use 'list' to inspect available MCP servers and tools, or 'load' to activate requested servers/tools (defaults to 'load' when servers or tools are given, otherwise 'list').".to_owned(),
                    param_type: ParamType::String,
                    required: false,
                    default: None,
                },
                ParameterSpec {
                    name: "servers".to_owned(),
                    description: "MCP server IDs to list or load all available tools from.".to_owned(),
                    param_type: ParamType::Array,
                    required: false,
                    default: None,
                },
                ParameterSpec {
                    name: "tools".to_owned(),
                    description: "Specific MCP tool names (or '<server>/<tool>') to load into this session.".to_owned(),
                    param_type: ParamType::Array,
                    required: false,
                    default: None,
                },
                ParameterSpec {
                    name: "include_schema".to_owned(),
                    description: "Include full JSON input schemas in the response when fitting the detail budget.".to_owned(),
                    param_type: ParamType::Boolean,
                    required: false,
                    default: None,
                },
            ],
            raw_json_schema: Some(json!({
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["list", "load"],
                        "description": "Use 'list' to inspect available MCP servers and tools, or 'load' to activate requested servers/tools (defaults to 'load' when servers or tools are given, otherwise 'list')."
                    },
                    "servers": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "MCP server IDs to list or load all available tools from."
                    },
                    "tools": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Specific MCP tool names (or '<server>/<tool>') to load into this session."
                    },
                    "include_schema": {
                        "type": "boolean",
                        "description": "Include full JSON input schemas in the response when fitting the detail budget."
                    }
                },
                "additionalProperties": false
            })),
        }
    }

    fn presentation(&self, call: &ToolCallRequest) -> ToolPresentationHints {
        let servers = string_list_arg(&call.arguments, "servers");
        let tools = string_list_arg(&call.arguments, "tools");
        let is_list = matches!(call.arguments.get("action").and_then(Value::as_str), Some("list"))
            || (call.arguments.get("action").is_none() && servers.is_empty() && tools.is_empty());
        ToolPresentationHints {
            title: Some(if is_list {
                "List MCP tools".to_owned()
            } else {
                "Load MCP tools".to_owned()
            }),
            target: format_target_list(&servers, &tools, is_list),
            ..ToolPresentationHints::default()
        }
    }

    fn render_result(
        &self,
        _call: &ToolCallRequest,
        result: &ToolCallResult,
        _extra: Option<&Map<String, Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        if result.is_error {
            return None;
        }
        let parsed: Value = serde_json::from_str(&result.output).ok()?;
        let header_suffix = if let Some(loaded) = parsed.get("loaded").and_then(Value::as_array) {
            if loaded.is_empty() {
                Some("0 tools loaded".to_owned())
            } else if loaded.len() == 1 {
                Some("1 tool loaded".to_owned())
            } else {
                Some(format!("{} tools loaded", loaded.len()))
            }
        } else if let Some(servers) = parsed.get("servers").and_then(Value::as_array) {
            let total_tools: usize = servers
                .iter()
                .filter_map(|row| row.get("tools").and_then(Value::as_array))
                .map(Vec::len)
                .sum();
            Some(format!("{} servers, {} tools", servers.len(), total_tools))
        } else {
            None
        }?;
        Some(ToolResultDisplay {
            segments: Vec::new(),
            header_suffix: Some(header_suffix),
            failure_reason: None,
        })
    }

    async fn execute(
        &self,
        scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        let agent = scope
            .get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT)?
            .ok_or_else(|| CoreError::StateKeyMissing("agent.context".to_owned()))?;
        let turn = scope
            .get_inherited::<TurnState>(&keys::TURN_STATE)?
            .ok_or_else(|| CoreError::StateKeyMissing("turn.state".to_owned()))?;
        if agent.session_id != turn.session_id {
            return Err(CoreError::StateKeyMissing("agent.context".to_owned()));
        }

        let servers = string_list_arg(&arguments, "servers");
        let tools = string_list_arg(&arguments, "tools");
        let action = resolve_action(&arguments, &servers, &tools)?;
        let include_schema = arguments
            .get("include_schema")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || self.shared.always_show_schema();

        let all_live = self.discovery.list_live_tools_for_scope(scope);
        let mut eligible: Vec<LiveTool> = Vec::with_capacity(all_live.len());
        for live in all_live {
            if allowlist_and_overlay_pass(scope, &agent, &live.entry.tool_name)? {
                eligible.push(live);
            }
        }

        if action == "list" {
            let server_filter: BTreeSet<&str> = servers.iter().map(String::as_str).collect();
            let mut by_server: BTreeMap<String, Vec<Value>> = BTreeMap::new();
            for live in &eligible {
                if !server_filter.is_empty()
                    && !server_filter.contains(live.entry.server_id.as_str())
                {
                    continue;
                }
                let mut item = Map::new();
                item.insert("name".to_owned(), Value::String(live.entry.tool_name.clone()));
                if let Some(desc) = bounded_description(&live.entry.description) {
                    item.insert("description".to_owned(), Value::String(desc.to_owned()));
                }
                by_server
                    .entry(live.entry.server_id.clone())
                    .or_default()
                    .push(Value::Object(item));
            }
            let server_rows: Vec<Value> = by_server
                .into_iter()
                .map(|(server, list)| json!({ "server": server, "tools": list }))
                .collect();
            return Ok(json!({
                "servers": server_rows,
                "hint": LIST_HINT,
            })
            .to_string());
        }

        let selections: NativeToolSelections = scope
            .get_inherited(&keys::NATIVE_TOOL_SELECTIONS)?
            .ok_or_else(|| CoreError::StateKeyMissing("tool.native_selections".to_owned()))?;
        if selections.session_id() != &agent.session_id {
            return Err(CoreError::Config(
                "MCP selection store does not match caller session".to_owned(),
            ));
        }

        let mut matched: BTreeMap<(String, String), LiveTool> = BTreeMap::new();
        let mut not_found: Vec<String> = Vec::new();

        for server_req in &servers {
            let mut found_any = false;
            for live in &eligible {
                if live.entry.server_id == *server_req {
                    found_any = true;
                    matched.insert(
                        (live.entry.server_id.clone(), live.entry.tool_name.clone()),
                        live.clone(),
                    );
                }
            }
            if !found_any {
                not_found.push(server_req.clone());
            }
        }

        for tool_req in &tools {
            let mut found_any = false;
            for live in &eligible {
                if tool_matches_spec(live, tool_req) {
                    found_any = true;
                    matched.insert(
                        (live.entry.server_id.clone(), live.entry.tool_name.clone()),
                        live.clone(),
                    );
                }
            }
            if !found_any {
                not_found.push(tool_req.clone());
            }
        }

        let budget = self.shared.max_detail_chars();
        let mut used_chars = 0usize;
        let mut truncated = false;
        let mut loaded_items: Vec<Value> = Vec::with_capacity(matched.len());

        for ((server_id, tool_name), live) in &matched {
            let bound_instructions = match self.shared.bound_instructions_for_context(&live.context)
            {
                BoundInstructions::Bound(instructions) => instructions,
                BoundInstructions::Mismatch => {
                    not_found.push(format!("{server_id}/{tool_name}"));
                    continue;
                }
            };
            selections.select(&live.entry.declaration, None)?;
            let mut item = Map::new();
            item.insert("server".to_owned(), Value::String(server_id.clone()));
            item.insert("name".to_owned(), Value::String(tool_name.clone()));
            if let Some(desc) = bounded_description(&live.entry.description) {
                item.insert("description".to_owned(), Value::String(desc.to_owned()));
            }
            if include_schema {
                let schema = definition_schema(live);
                let schema_len = serde_json::to_string(&schema)
                    .map(|s| s.chars().count())
                    .unwrap_or(usize::MAX);
                if used_chars.saturating_add(schema_len) <= budget {
                    used_chars = used_chars.saturating_add(schema_len);
                    item.insert("schema".to_owned(), schema);
                } else {
                    truncated = true;
                }
            }
            if let Some((source, text)) = bound_instructions {
                let instr = json!({ "source": source, "text": text });
                let instr_len = serde_json::to_string(&instr)
                    .map(|s| s.chars().count())
                    .unwrap_or(usize::MAX);
                if used_chars.saturating_add(instr_len) <= budget {
                    used_chars = used_chars.saturating_add(instr_len);
                    item.insert("instructions".to_owned(), instr);
                }
            }
            loaded_items.push(Value::Object(item));
        }

        let mut response = Map::new();
        response.insert("loaded".to_owned(), Value::Array(loaded_items));
        if !not_found.is_empty() {
            response.insert(
                "not_found".to_owned(),
                Value::Array(not_found.into_iter().map(Value::String).collect()),
            );
        }
        response.insert("truncated".to_owned(), Value::Bool(truncated));
        response.insert("hint".to_owned(), Value::String(LOAD_HINT.to_owned()));
        Ok(Value::Object(response).to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        InstructionMode, McpConfig, McpProtocolVersion, McpServerConfig, McpServerId,
        McpServerTransport, ToolPolicy,
    };
    use crate::discovery::OmissionCounts;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{AgentId, ContextMode, DeferredToolSet, SessionId, ToolRegistry, TurnId};
    use std::collections::BTreeMap;

    fn sample_config() -> McpConfig {
        let mut servers = BTreeMap::new();
        for id in ["github", "playwright"] {
            servers.insert(
                McpServerId::parse(id).unwrap(),
                McpServerConfig {
                    transport: McpServerTransport::StreamableHttp {
                        url: format!("http://127.0.0.1:8080/{id}"),
                        headers: BTreeMap::new(),
                        auth: None,
                    },
                    tool_policy: ToolPolicy::Allow,
                    tool_mode: None,
                    timeout_ms: 5_000,
                    protocol_version: McpProtocolVersion::V2026_07_28,
                    instructions: InstructionMode::Disabled,
                    custom_instructions: None,
                },
            );
        }
        McpConfig {
            servers,
            ..McpConfig::default()
        }
    }

    fn setup_tool() -> (Scope, McpLoadTool, NativeToolSelections) {
        let root = Scope::new_root(ConfigDocument::new());
        let shared = Arc::new(McpShared::new(sample_config(), 1));
        for id in ["github", "playwright"] {
            let (_, _, digest, _) = shared.server_connect_snapshot(id).unwrap();
            let epoch = shared.server_fence_epoch(id);
            assert!(shared.confirm_local_enable_if_current(id, &digest, epoch));
        }
        let deferred = DeferredToolSet::new();
        root.set_local(&keys::TOOL_DEFERRED, deferred.clone());
        let registry = Arc::new(ToolRegistry::new());
        let discovery = Discovery::new(
            Arc::clone(&shared),
            deferred,
            registry,
            root.clone(),
        );
        discovery.seed_test_publication(
            "github",
            &[("create_issue", "Create a GitHub issue"), ("list_prs", "List pull requests")],
            OmissionCounts::default(),
        );
        discovery.seed_test_publication(
            "playwright",
            &[("click", "Click a DOM element")],
            OmissionCounts::default(),
        );

        let session_id = SessionId::new("sess-load");
        let agent = AgentContextState {
            session_id: session_id.clone(),
            agent_id: AgentId::new("agent-load"),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        };
        let turn = TurnState {
            session_id: session_id.clone(),
            agent_id: agent.agent_id.clone(),
            turn_id: TurnId::new("turn-load"),
            iteration: 1,
            provider: "p".to_owned(),
            model: "m".to_owned(),
            started_at_ms: 1,
        };
        let selections = NativeToolSelections::new(session_id);
        let child = root.fork();
        child.set_local(&keys::AGENT_CONTEXT, agent);
        child.set_local(&keys::TURN_STATE, turn);
        child.set_local(&keys::NATIVE_TOOL_SELECTIONS, selections.clone());
        (child, McpLoadTool::new(discovery, shared), selections)
    }

    #[test]
    fn presentation_target_formats_servers_and_tools() {
        let (_scope, tool, _selections) = setup_tool();
        let req = |args: Value| ToolCallRequest {
            id: "c1".to_owned(),
            name: MCP_LOAD_TOOL_NAME.to_owned(),
            arguments: args.as_object().unwrap().clone(),
        };

        let list_hints = tool.presentation(&req(json!({})));
        assert_eq!(list_hints.target.as_deref(), Some("list"));

        let server_hints = tool.presentation(&req(json!({"servers": ["github"]})));
        assert_eq!(server_hints.target.as_deref(), Some("github"));

        let mixed_hints = tool.presentation(&req(json!({
            "servers": ["github"],
            "tools": ["playwright/click"]
        })));
        assert_eq!(mixed_hints.target.as_deref(), Some("github, playwright/click"));

        let many_hints = tool.presentation(&req(json!({
            "tools": ["a", "b", "c", "d", "e", "f"]
        })));
        assert_eq!(many_hints.target.as_deref(), Some("a, b, c, d, +2 more"));
    }

    fn test_workspace_policy() -> WorkspacePolicy {
        WorkspacePolicy {
            ancestor_roots: Vec::new().into(),
            base_directory: None,
            workspace_root: std::path::PathBuf::from("/tmp"),
            default_timeout_ms: 1_000,
            max_output_chars: 10_000,
            shell: rcode_protocol::ShellPolicy::default(),
            files: rcode_protocol::FilePolicy::default(),
            virtual_files: rcode_protocol::VirtualFilePolicy::default(),
        }
    }

    #[tokio::test]
    async fn mcp_load_lists_and_loads_servers_and_specific_tools_without_uuids() {
        let (scope, tool, selections) = setup_tool();
        let policy = test_workspace_policy();

        // Definition registers cleanly in ToolRegistry (`validate_executable_definition`).
        let registry = ToolRegistry::new();
        let _reg = registry
            .register_dynamic(Arc::new(McpLoadTool::new(
                Arc::clone(&tool.discovery),
                Arc::clone(&tool.shared),
            )))
            .expect("mcp_load definition validates cleanly");

        // Empty args lists all live servers/tools without selecting anything.
        let list_raw = tool
            .execute(&scope, &policy, Map::new())
            .await
            .expect("list succeeds");
        let list_json: Value = serde_json::from_str(&list_raw).unwrap();
        assert_eq!(list_json["servers"].as_array().unwrap().len(), 2);
        assert!(selections.snapshot().get("create_issue").is_none());
        assert!(!list_raw.contains("mcp://tools/"));

        // Loading an entire server selects all of its tools in one call.
        let load_server_raw = tool
            .execute(
                &scope,
                &policy,
                json!({"servers": ["github"], "include_schema": true})
                    .as_object()
                    .unwrap()
                    .clone(),
            )
            .await
            .expect("load server succeeds");
        let load_server: Value = serde_json::from_str(&load_server_raw).unwrap();
        let loaded_names: Vec<&str> = load_server["loaded"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["name"].as_str().unwrap())
            .collect();
        assert_eq!(loaded_names, vec!["create_issue", "list_prs"]);
        assert!(load_server["loaded"][0].get("schema").is_some());
        assert!(selections.snapshot().get("create_issue").is_some());
        assert!(selections.snapshot().get("list_prs").is_some());
        assert!(selections.snapshot().get("click").is_none());

        // Loading by `<server>/<tool>` and reporting unknown targets cleanly.
        let load_tool_raw = tool
            .execute(
                &scope,
                &policy,
                json!({"tools": ["playwright/click", "missing_tool"]})
                    .as_object()
                    .unwrap()
                    .clone(),
            )
            .await
            .expect("load specific tool succeeds");
        let load_tool: Value = serde_json::from_str(&load_tool_raw).unwrap();
        assert_eq!(load_tool["loaded"].as_array().unwrap().len(), 1);
        assert_eq!(load_tool["loaded"][0]["name"], "click");
        assert_eq!(load_tool["not_found"], json!(["missing_tool"]));
        assert!(selections.snapshot().get("click").is_some());
    }
}
