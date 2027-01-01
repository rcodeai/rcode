//! Constant mode-neutral `mcp.usage` prompt provider (`MCP-API-03`, `SPM-API-02`).

use rcode_core::CoreResult;
use rcode_system_prompt_contract::{
    PromptContext, PromptPlacement, PromptSectionKind, SystemPromptProvider,
};

/// Fixed `<=600`-scalar mode-neutral usage hint; zero server/tool/schema/URL strings.
pub(crate) const MCP_USAGE_HINT: &str = "To use MCP tools, read mcp://index to find an available tool, then read its mcp://tools/<ref> entry to select that one tool. Follow Runtime's current dispatch-time guidance: invoke a native tool name only when Runtime supplies it natively, use dynamic_tool only when Runtime gives explicit bridge instructions, and never invoke waiting-only or otherwise unready selections. To inspect a full input schema without selecting the tool, read its mcp://schemas/<ref> URI.";

pub(crate) struct McpUsagePrompt;

impl McpUsagePrompt {
    pub(crate) fn new() -> Self {
        Self
    }
}

impl SystemPromptProvider for McpUsagePrompt {
    fn id(&self) -> &'static str {
        "mcp.usage"
    }

    fn kind(&self) -> PromptSectionKind {
        PromptSectionKind::Context
    }

    fn order(&self) -> i32 {
        20
    }

    fn placement(&self) -> PromptPlacement {
        PromptPlacement::StaticPrefix
    }

    fn render(&self, _ctx: &PromptContext<'_>) -> CoreResult<Option<String>> {
        Ok(Some(MCP_USAGE_HINT.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_usage_hint_is_constant_bounded_and_metadata_correct() {
        let provider = McpUsagePrompt::new();
        assert_eq!(provider.id(), "mcp.usage");
        assert_eq!(provider.kind(), PromptSectionKind::Context);
        assert_eq!(provider.order(), 20);
        assert_eq!(provider.placement(), PromptPlacement::StaticPrefix);
        assert!(MCP_USAGE_HINT.chars().count() <= 600);
        for forbidden in ["http://", "https://", "\"schema\":", "bearer"] {
            assert!(!MCP_USAGE_HINT.contains(forbidden));
        }
        assert!(MCP_USAGE_HINT.contains("mcp://index"));
        assert!(MCP_USAGE_HINT.contains("mcp://tools/<ref>"));
        assert!(MCP_USAGE_HINT.contains("mcp://schemas/<ref>"));
        assert!(MCP_USAGE_HINT.contains("dynamic_tool"));
    }
}
