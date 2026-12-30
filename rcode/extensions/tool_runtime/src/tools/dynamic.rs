//! Reserved `dynamic_tool` bridge definition (`TOOL-API-01`, `TOOL-API-03`, `PROTO-API-04`).

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    ParamType, ParameterSpec, Tool, ToolDefinition, WorkspacePolicy, DYNAMIC_TOOL_BRIDGE_NAME,
};
use serde_json::{Map, Value};

/// Fixed-schema bridge for dispatching currently callable explicit `ToolOverlay` additions.
///
/// The executor intercepts the bound bridge handle and executes the admitted target through the
/// normal tool pipeline. Direct execution through another handle or alias grants no bridge
/// dispatch capability.
///
/// Spec: TOOL-API-01, TOOL-API-03, PROTO-API-04, PROTO-INV-07
pub(crate) struct DynamicToolBridge;

#[async_trait]
impl Tool for DynamicToolBridge {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: DYNAMIC_TOOL_BRIDGE_NAME.to_string(),
            description: "Invoke a tool added to the current tool overlay at runtime. Provide the exact tool name and a JSON object of arguments for that tool.".to_string(),
            parameters: vec![
                ParameterSpec {
                    name: "name".to_string(),
                    description: "Exact target tool name from the current tool overlay".to_string(),
                    param_type: ParamType::String,
                    required: true,
                    default: None,
                },
                ParameterSpec {
                    name: "arguments".to_string(),
                    description: "JSON object of arguments for the target tool".to_string(),
                    param_type: ParamType::Object,
                    required: true,
                    default: None,
                },
            ],
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        Err(CoreError::External {
            extension: "rcode-tool-runtime".to_string(),
            message: "dynamic_tool is only available through the bound tool runtime bridge"
                .to_string(),
        })
    }
}
