//! Hot-reloadable `"agent_runtime"` configuration and its `config.validate` participation.
//!
//! Spec: AGT-API-02, AGT-ACC-05, AGT-ACC-15, CTR-INV-04

use rcode_core::{
    BoxFuture, ConfigSnapshot, ConfigValidationPayload, CoreError, CoreResult, HookOutcome, Scope,
    HOOK_CONFIG_VALIDATE,
};
use serde::{Deserialize, Serialize};
use rcode_protocol::ModelSpec;
use std::collections::BTreeMap;

/// Configuration namespace owned by this extension.
pub const SECTION: &str = "agent_runtime";

/// Configuration for one named subagent role.
///
/// Spec: AGT-API-02
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SubagentRoleConfig {
    pub description: String,
    pub model: Option<String>,
    pub fallback_models: Vec<String>,
    pub system_prompt: Option<String>,
    pub allowed_tools: Option<Vec<String>>,
    pub max_iterations: Option<u32>,
    pub temperature: Option<f32>,
    pub max_tokens: Option<u32>,
}

/// Hot-reloadable orchestration policy, read once per turn from the pinned `ConfigSnapshot`.
///
/// Reload candidates are validated by [`validate_section`] before the active snapshot is swapped,
/// so a rejected candidate never affects in-flight or subsequent turns.
///
/// Spec: AGT-API-02
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AgentRuntimeConfig {
    pub default_provider: String,
    pub default_model: String,
    /// Ordered model fallbacks used when no session-specific fallback list is configured.
    ///
    /// Spec: AGT-API-02, AGT-ACC-15
    pub fallback_models: Vec<String>,
    pub subagent_roles: BTreeMap<String, SubagentRoleConfig>,
    pub system_prompt: Option<String>,
    pub temperature: Option<f32>,
    pub max_tokens: Option<u32>,
    pub request_timeout_ms: u64,
    pub max_retries: u32,
    pub stream_responses: bool,
    pub max_tool_iterations: u32,
    pub max_concurrent_sessions: usize,
    pub max_subagent_depth: u32,
    pub max_concurrent_subagents: usize,
    pub tool_batch_timeout_ms: u64,
    /// When true, `session.turn.submitted` for an unknown `SessionId` automatically creates a
    /// session instead of failing.
    pub auto_create_session: bool,
    /// Maximum unread messages buffered per agent's `AgentMailbox` before dropping oldest.
    pub mailbox_capacity: usize,
}

impl Default for AgentRuntimeConfig {
    fn default() -> Self {
        Self {
            default_provider: "openai".to_string(),
            default_model: "gpt-4o-mini".to_string(),
            fallback_models: Vec::new(),
            subagent_roles: BTreeMap::new(),
            system_prompt: None,
            temperature: None,
            max_tokens: None,
            request_timeout_ms: 120_000,
            max_retries: 2,
            stream_responses: true,
            max_tool_iterations: 8,
            max_concurrent_sessions: 8,
            max_subagent_depth: 3,
            max_concurrent_subagents: 4,
            tool_batch_timeout_ms: 120_000,
            auto_create_session: false,
            mailbox_capacity: 32,
        }
    }
}

impl AgentRuntimeConfig {
    /// Enforces numeric bounds and fallback-model syntax from `AGT-API-02`.
    pub(crate) fn validate(&self) -> CoreResult<()> {
        let checks = [
            (
                self.max_tool_iterations >= 1,
                "max_tool_iterations must be >= 1",
            ),
            (
                self.max_concurrent_sessions >= 1,
                "max_concurrent_sessions must be >= 1",
            ),
            (
                self.max_concurrent_subagents >= 1,
                "max_concurrent_subagents must be >= 1",
            ),
            (
                self.request_timeout_ms >= 100,
                "request_timeout_ms must be >= 100",
            ),
            (
                self.tool_batch_timeout_ms >= 100,
                "tool_batch_timeout_ms must be >= 100",
            ),
            (
                self.mailbox_capacity >= 1,
                "mailbox_capacity must be >= 1",
            ),
        ];
        for (valid, message) in checks {
            if !valid {
                return Err(CoreError::Config(format!(
                    "agent_runtime configuration invalid: {message}"
                )));
            }
        }
        for fallback in &self.fallback_models {
            ModelSpec::parse(fallback)?;
        }
        for (name, role_cfg) in &self.subagent_roles {
            if name.is_empty()
                || !name.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'_' | b'-')
                })
            {
                return Err(CoreError::Config(format!(
                    "agent_runtime configuration invalid: subagent role name '{name}' must be non-empty and contain only ASCII lowercase letters, digits, '_' or '-'"
                )));
            }
            if role_cfg.description.trim().is_empty() {
                return Err(CoreError::Config(format!(
                    "agent_runtime configuration invalid: subagent role '{name}' description must be non-empty"
                )));
            }
            if let Some(model) = &role_cfg.model {
                ModelSpec::parse(model).map_err(|error| {
                    CoreError::Config(format!(
                        "agent_runtime configuration invalid: subagent role '{name}' has invalid model: {error}"
                    ))
                })?;
            }
            for fallback in &role_cfg.fallback_models {
                ModelSpec::parse(fallback).map_err(|error| {
                    CoreError::Config(format!(
                        "agent_runtime configuration invalid: subagent role '{name}' has invalid fallback model: {error}"
                    ))
                })?;
            }
            if role_cfg.max_iterations == Some(0) {
                return Err(CoreError::Config(format!(
                    "agent_runtime configuration invalid: subagent role '{name}' max_iterations must be >= 1"
                )));
            }
        }
        Ok(())
    }
}

/// Reads the `"agent_runtime"` section from the latest active snapshot.
pub(crate) fn read_config(scope: &Scope) -> CoreResult<AgentRuntimeConfig> {
    read_config_snapshot(&scope.config())
}

/// Reads the `"agent_runtime"` section from one (possibly pinned) snapshot.
pub(crate) fn read_config_snapshot(snapshot: &ConfigSnapshot) -> CoreResult<AgentRuntimeConfig> {
    snapshot.section_or_default(SECTION)
}

/// Registers the `"agent_runtime"` validator for startup validation and atomic hot reload.
///
/// Spec: AGT-API-02, CTR-INV-04
pub(crate) fn register_validator(scope: &Scope) -> CoreResult<()> {
    scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 0, validate_section)
}

fn validate_section<'a>(
    _scope: &'a Scope,
    payload: &'a mut ConfigValidationPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        match payload.candidate.section::<AgentRuntimeConfig>(SECTION) {
            Ok(Some(config)) => {
                if let Err(error) = config.validate() {
                    payload.rejection_reason = Some(error.to_string());
                    return Ok(HookOutcome::ShortCircuit);
                }
            }
            Ok(None) => {}
            Err(error) => {
                payload.rejection_reason = Some(error.to_string());
                return Ok(HookOutcome::ShortCircuit);
            }
        }
        Ok(HookOutcome::Continue)
    })
}
