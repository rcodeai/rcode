//! Hot-reloadable `"tool_runtime"` configuration and its `config.validate` gate.
//!
//! Spec: TOOL-API-02, TOOL-API-01, CTR-INV-04

use rcode_core::{
    BoxFuture, ConfigValidationPayload, CoreResult, HookOutcome, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::WorkspacePolicy;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Arc;

/// Configuration namespace owned by this extension.
pub(crate) const NAMESPACE: &str = "tool_runtime";

/// Hot-reloadable tool runtime policy.
///
/// Spec: TOOL-API-02
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolRuntimeConfig {
    pub workspace_root: PathBuf,
    pub default_timeout_ms: u64,
    pub max_output_bytes: usize,
    /// Empty vector = deny-by-default (no external commands permitted).
    pub allowed_commands: Vec<String>,
    pub max_parallel_calls: usize,
    pub enable_builtin_fs: bool,
    pub enable_builtin_command: bool,
    pub enable_builtin_subagent_tool: bool,
    #[serde(default)]
    pub enable_custom_subagent: bool,
}

impl Default for ToolRuntimeConfig {
    /// Built-in defaults used when the `"tool_runtime"` section is absent.
    ///
    /// The command allowlist stays empty (deny-by-default), so enabling the command tool by
    /// default grants no executable capability on its own.
    ///
    /// Spec: TOOL-API-02
    fn default() -> Self {
        Self {
            workspace_root: PathBuf::from("."),
            default_timeout_ms: 30_000,
            max_output_bytes: 64 * 1024,
            allowed_commands: Vec::new(),
            max_parallel_calls: 4,
            enable_builtin_fs: true,
            enable_builtin_command: true,
            enable_builtin_subagent_tool: true,
            enable_custom_subagent: false,
        }
    }
}

impl ToolRuntimeConfig {
    /// Rejects policy values that cannot be enforced safely.
    ///
    /// Spec: TOOL-API-02
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.default_timeout_ms < 50 {
            return Err(format!(
                "tool_runtime.default_timeout_ms must be at least 50 (got {})",
                self.default_timeout_ms
            ));
        }
        if self.max_output_bytes < 256 {
            return Err(format!(
                "tool_runtime.max_output_bytes must be at least 256 (got {})",
                self.max_output_bytes
            ));
        }
        if self.max_parallel_calls < 1 {
            return Err("tool_runtime.max_parallel_calls must be at least 1".to_string());
        }
        if self.workspace_root.as_os_str().is_empty() {
            return Err("tool_runtime.workspace_root must be a non-empty path".to_string());
        }
        if self.workspace_root.as_os_str().as_encoded_bytes().contains(&0) {
            return Err("tool_runtime.workspace_root contains an interior NUL byte".to_string());
        }
        Ok(())
    }

    /// Builds the trusted root policy; the root ancestry chain is always empty.
    ///
    /// Spec: TOOL-API-01, TOOL-API-03
    pub(crate) fn to_policy(&self) -> WorkspacePolicy {
        WorkspacePolicy {
            ancestor_roots: Arc::<[PathBuf]>::from(Vec::new()),
            workspace_root: self.workspace_root.clone(),
            default_timeout_ms: self.default_timeout_ms,
            max_output_bytes: self.max_output_bytes,
            allowed_commands: self.allowed_commands.clone(),
        }
    }
}

/// Loads the active `"tool_runtime"` section, falling back to built-in defaults.
///
/// Spec: TOOL-API-01, TOOL-API-02
pub(crate) fn load(scope: &Scope) -> CoreResult<ToolRuntimeConfig> {
    Ok(scope
        .config()
        .section::<ToolRuntimeConfig>(NAMESPACE)?
        .unwrap_or_default())
}

/// Registers the atomic hot-reload validation gate for this extension's namespace.
///
/// Spec: TOOL-API-02, CTR-INV-04
pub(crate) fn register_validation(scope: &Scope) -> CoreResult<()> {
    scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 0, validate_candidate)
}

fn validate_candidate<'a>(
    _scope: &'a Scope,
    payload: &'a mut ConfigValidationPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let Some(section) = payload.candidate.raw_section(NAMESPACE) else {
            return Ok(HookOutcome::Continue);
        };
        let config = match serde_json::from_value::<ToolRuntimeConfig>(section.clone()) {
            Ok(config) => config,
            Err(error) => {
                payload.rejection_reason =
                    Some(format!("invalid '{NAMESPACE}' configuration: {error}"));
                return Ok(HookOutcome::ShortCircuit);
            }
        };
        match config.validate() {
            Ok(()) => Ok(HookOutcome::Continue),
            Err(reason) => {
                payload.rejection_reason = Some(reason);
                Ok(HookOutcome::ShortCircuit)
            }
        }
    })
}
