//! Hot-reloadable `"agent_runtime"` configuration and its `config.validate` participation.
//!
//! Spec: AGT-API-02, AGT-ACC-05, AGT-ACC-15, CTR-INV-04

use crate::config_bindings::{defaults, AgentRuntimeBindings};
use rcode_core::{
    BoxFuture, ConfigSnapshot, ConfigValidationPayload, CoreError, CoreResult, DurationResolver,
    DurationUnit, HookOutcome, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::{ModelSpec, ThinkingLevel};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Configuration namespace owned by this extension.
pub const SECTION: &str = "agent_runtime";

/// Native millisecond duration fields resolved by the owner before ordinary numeric serde.
const REQUEST_TIMEOUT_FIELD: &str = "request_timeout_ms";
const STREAMING_TIMEOUT_FIELD: &str = "streaming_timeout_ms";
const TOOL_BATCH_TIMEOUT_FIELD: &str = "tool_batch_timeout_ms";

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
    /// Default thinking level paired with `default_provider` and `default_model`.
    ///
    /// Spec: AGT-API-02
    pub default_thinking_level: String,
    /// Ordered model fallbacks used when no session-specific fallback list is configured.
    ///
    /// Spec: AGT-API-02, AGT-ACC-15
    pub fallback_models: Vec<String>,
    pub subagent_roles: BTreeMap<String, SubagentRoleConfig>,
    pub system_prompt: Option<String>,
    pub temperature: Option<f32>,
    pub max_tokens: Option<u32>,
    pub request_timeout_ms: u64,
    pub streaming_timeout_ms: u64,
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
            default_provider: defaults::DEFAULT_PROVIDER.to_string(),
            default_model: defaults::DEFAULT_MODEL.to_string(),
            default_thinking_level: defaults::DEFAULT_THINKING_LEVEL.to_string(),
            fallback_models: Vec::new(),
            subagent_roles: BTreeMap::new(),
            system_prompt: None,
            temperature: None,
            max_tokens: None,
            request_timeout_ms: defaults::REQUEST_TIMEOUT_MS,
            streaming_timeout_ms: defaults::STREAMING_TIMEOUT_MS,
            max_retries: defaults::MAX_RETRIES,
            stream_responses: defaults::STREAM_RESPONSES,
            max_tool_iterations: defaults::MAX_TOOL_ITERATIONS,
            max_concurrent_sessions: defaults::MAX_CONCURRENT_SESSIONS,
            max_subagent_depth: defaults::MAX_SUBAGENT_DEPTH,
            max_concurrent_subagents: defaults::MAX_CONCURRENT_SUBAGENTS,
            tool_batch_timeout_ms: defaults::TOOL_BATCH_TIMEOUT_MS,
            auto_create_session: defaults::AUTO_CREATE_SESSION,
            mailbox_capacity: defaults::MAILBOX_CAPACITY,
        }
    }
}

impl AgentRuntimeConfig {
    /// Builds the complete default primary model target from the split defaults.
    ///
    /// `default` and `auto` map to an unspecified thinking level, while `none` remains explicit.
    ///
    /// Spec: AGT-API-02, PROTO-API-01
    pub(crate) fn default_primary(&self) -> CoreResult<ModelSpec> {
        let level = self.default_thinking_level.as_str();
        let thinking_level = match level {
            "default" | "auto" => None,
            _ => Some(ThinkingLevel::parse(level).ok_or_else(|| {
                CoreError::Config("default_thinking_level is invalid".to_string())
            })?),
        };
        let spec = ModelSpec::parse(&format!(
            "{}/{}:{}",
            self.default_provider, self.default_model, level
        ))?;
        if spec.provider != self.default_provider
            || spec.model != self.default_model
            || spec.thinking_level != thinking_level
        {
            return Err(CoreError::Config(
                "default_provider, default_model, and default_thinking_level must form one complete model target"
                    .to_string(),
            ));
        }
        Ok(spec)
    }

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
                self.streaming_timeout_ms >= 100,
                "streaming_timeout_ms must be >= 100",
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
        self.default_primary().map_err(|error| {
            CoreError::Config(format!(
                "agent_runtime configuration invalid: default model target is invalid: {error}"
            ))
        })?;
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

/// Resolves the owner-static duration fields over a raw section, then deserializes the section
/// through the ordinary numeric schema. Absent sections use `AgentRuntimeConfig::default()`.
fn resolve_section(snapshot: &ConfigSnapshot) -> CoreResult<AgentRuntimeConfig> {
    let Some(section) = snapshot.raw_section(SECTION) else {
        return Ok(AgentRuntimeConfig::default());
    };
    let mut resolved = section.clone();
    if let Some(object) = resolved.as_object_mut() {
        let resolver = DurationResolver::new(DurationUnit::Milliseconds);
        for field in [
            REQUEST_TIMEOUT_FIELD,
            STREAMING_TIMEOUT_FIELD,
            TOOL_BATCH_TIMEOUT_FIELD,
        ] {
            if let Some(value) = object.get(field) {
                let milliseconds = resolver.resolve(value, field).map_err(CoreError::from)?;
                object.insert(field.to_string(), Value::from(milliseconds));
            }
        }
    }
    serde_json::from_value(resolved).map_err(|error| {
        CoreError::Config(format!("invalid configuration section '{SECTION}': {error}"))
    })
}

/// Registers the `"agent_runtime"` validator for startup validation and atomic hot reload.
///
/// Spec: AGT-API-02, CTR-INV-04
pub(crate) fn register_validator(
    scope: &Scope,
    bindings: Arc<AgentRuntimeBindings>,
) -> CoreResult<()> {
    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
        validate_section(payload, Arc::clone(&bindings))
    })
}

fn validate_section<'a>(
    payload: &'a mut ConfigValidationPayload,
    bindings: Arc<AgentRuntimeBindings>,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let graph = match bindings.verify() {
            Ok(graph) => graph,
            Err(error) => {
                payload.rejection_reason = Some(error.to_string());
                return Ok(HookOutcome::ShortCircuit);
            }
        };
        let config = match bindings.evaluate_with_graph(payload.candidate.clone(), &graph) {
            Ok(config) => config,
            Err(error) => {
                payload.rejection_reason = Some(error.to_string());
                return Ok(HookOutcome::ShortCircuit);
            }
        };
        if resolve_section(&payload.candidate).is_err() || config.validate().is_err() {
            payload.rejection_reason =
                Some("agent_runtime configuration is invalid".to_string());
            return Ok(HookOutcome::ShortCircuit);
        }
        Ok(HookOutcome::Continue)
    })
}

#[cfg(test)]
mod tests {
    use super::{resolve_section, validate_section, AgentRuntimeConfig, SECTION};
    use rcode_core::{
        ConfigDocument, ConfigValidationPayload, HookOutcome, Scope,
    };
    use rcode_protocol::ThinkingLevel;
    use serde_json::{json, Value};

    fn document(value: Value) -> ConfigDocument {
        let mut document = ConfigDocument::new();
        document.insert(SECTION.to_string(), value);
        document
    }

    fn config_with_default_target(
        provider: &str,
        model: &str,
        level: &str,
    ) -> AgentRuntimeConfig {
        AgentRuntimeConfig {
            default_provider: provider.to_string(),
            default_model: model.to_string(),
            default_thinking_level: level.to_string(),
            ..AgentRuntimeConfig::default()
        }
    }

    #[test]
    fn duration_strings_resolve_to_native_milliseconds_without_touching_the_raw_snapshot() {
        let scope = Scope::new_root(document(json!({
            "request_timeout_ms": "2m",
            "streaming_timeout_ms": "100ms",
            "tool_batch_timeout_ms": "100ms",
        })));
        let config = resolve_section(&scope.config()).expect("valid duration strings");
        assert_eq!(config.request_timeout_ms, 120_000);
        assert_eq!(config.streaming_timeout_ms, 100);
        assert_eq!(config.tool_batch_timeout_ms, 100);

        let raw = scope.config();
        assert_eq!(
            raw.raw_section(SECTION).expect("raw section")["request_timeout_ms"],
            json!("2m")
        );
        assert_eq!(
            raw.raw_section(SECTION).expect("raw section")["streaming_timeout_ms"],
            json!("100ms")
        );
        assert_eq!(
            raw.raw_section(SECTION).expect("raw section")["tool_batch_timeout_ms"],
            json!("100ms")
        );
    }

    #[test]
    fn integer_durations_and_omitted_fields_keep_defaults() {
        let scope = Scope::new_root(document(json!({
            "request_timeout_ms": 250,
        })));
        let config = resolve_section(&scope.config()).expect("integer duration");
        assert_eq!(config.request_timeout_ms, 250);
        assert_eq!(config.default_thinking_level, "default");
        assert_eq!(
            config.streaming_timeout_ms,
            super::AgentRuntimeConfig::default().streaming_timeout_ms
        );
        assert_eq!(
            config.tool_batch_timeout_ms,
            super::AgentRuntimeConfig::default().tool_batch_timeout_ms
        );
    }

    #[test]
    fn invalid_duration_syntax_and_bounds_are_rejected() {
        for field in [
            "request_timeout_ms",
            "streaming_timeout_ms",
            "tool_batch_timeout_ms",
        ] {
            for value in [
                json!("1.5s"),
                json!("1 s"),
                json!("+1s"),
                json!("1e3ms"),
                json!("1ms2s"),
                json!("120000"),
                json!("1w"),
                json!(-1),
                json!("0ms"),
                json!("99ms"),
            ] {
                let rendered = value.clone();
                let mut section = serde_json::Map::new();
                section.insert(field.to_string(), value);
                let scope = Scope::new_root(document(Value::Object(section)));
                let error = resolve_section(&scope.config());
                let rejected = match error {
                    Ok(config) => config.validate().is_err(),
                    Err(_) => true,
                };
                assert!(rejected, "{field} value must be rejected: {rendered}");
            }
        }
    }

    #[tokio::test]
    async fn hook_rejects_invalid_duration_with_a_value_free_reason() {
        for field in ["request_timeout_ms", "streaming_timeout_ms"] {
            let current = Scope::new_root(ConfigDocument::new()).config();
            let mut section = serde_json::Map::new();
            section.insert(field.to_string(), json!("1.5s"));
            let candidate =
                Scope::new_root(document(Value::Object(section))).config();
            let mut payload = ConfigValidationPayload {
                current,
                candidate,
                changed_sections: vec![SECTION.to_string()],
                rejection_reason: None,
            };
            let hook_scope = Scope::new_root(ConfigDocument::new());
            let bindings = crate::config_bindings::register(&hook_scope)
                .expect("register agent runtime config bindings");
            let outcome = validate_section(&mut payload, bindings)
                .await
                .expect("hook must not return an arbitrary error");
            assert_eq!(outcome, HookOutcome::ShortCircuit);
            let reason = payload.rejection_reason.expect("rejection reason");
            assert!(reason.contains(field), "unexpected reason for {field}: {reason}");
            assert!(reason.contains("invalid_syntax"));
            assert!(!reason.contains("1.5s"));
        }
    }

    #[test]
    fn absent_section_resolves_to_defaults() {
        let config = resolve_section(&Scope::new_root(ConfigDocument::new()).config())
            .expect("absent section");
        assert_eq!(config.request_timeout_ms, 120_000);
        assert_eq!(config.streaming_timeout_ms, 120_000);
        assert_eq!(config.tool_batch_timeout_ms, 3_600_000);
        assert_eq!(config.max_tool_iterations, 128);
        assert_eq!(config.default_thinking_level, "default");
        assert_eq!(
            config
                .default_primary()
                .expect("default primary target")
                .to_string(),
            "openai/gpt-4o-mini:default"
        );
    }

    #[test]
    fn default_primary_preserves_default_auto_and_none_distinction() {
        let default_target = AgentRuntimeConfig::default()
            .default_primary()
            .expect("default primary target");
        assert_eq!(default_target.provider, "openai");
        assert_eq!(default_target.model, "gpt-4o-mini");
        assert_eq!(default_target.thinking_level, None);
        assert_eq!(default_target.to_string(), "openai/gpt-4o-mini:default");

        for alias in ["default", "auto"] {
            let target = config_with_default_target("vendor", "model-a", alias)
                .default_primary()
                .expect("alias target");
            assert_eq!(target.thinking_level, None);
            assert_eq!(target.to_string(), "vendor/model-a:default");
        }

        let none_target = config_with_default_target("vendor", "model-a", "none")
            .default_primary()
            .expect("explicit none target");
        assert_eq!(none_target.thinking_level, Some(ThinkingLevel::None));
        assert_eq!(none_target.to_string(), "vendor/model-a:none");

        let custom_target =
            config_with_default_target("vendor", "model-a", "Vendor-Deep_2")
                .default_primary()
                .expect("custom level target");
        assert_eq!(
            custom_target.thinking_level,
            Some(ThinkingLevel::Custom("Vendor-Deep_2".to_string()))
        );
    }

    #[test]
    fn default_target_validation_rejects_invalid_components_and_levels() {
        for level in ["", "high:extra", "high,low", " high", "high ", "high\n"] {
            assert!(
                config_with_default_target("vendor", "model-a", level)
                    .validate()
                    .is_err(),
                "default_thinking_level '{level}' must be rejected"
            );
        }
        for (provider, model) in [
            ("", "model-a"),
            ("openai", ""),
            ("open ai", "model-a"),
            ("openai", "model a"),
            ("open/ai", "model-a"),
        ] {
            assert!(
                config_with_default_target(provider, model, "default")
                    .validate()
                    .is_err(),
                "split default target '{provider}/{model}' must be rejected"
            );
        }
        for level in ["default", "auto", "none", "high", "Vendor-Deep_2"] {
            assert!(config_with_default_target("vendor", "model-a", level)
                .validate()
                .is_ok());
        }

        let mut config = AgentRuntimeConfig::default();
        config.fallback_models = vec!["vendor/model-b".to_string()];
        assert!(config.validate().is_err());
        config.fallback_models = vec!["vendor/model-b:auto".to_string()];
        assert!(config.validate().is_ok());

        config.subagent_roles.insert(
            "worker".to_string(),
            super::SubagentRoleConfig {
                description: "Worker".to_string(),
                model: Some("vendor/model-b".to_string()),
                ..Default::default()
            },
        );
        assert!(config.validate().is_err());
        config.subagent_roles.get_mut("worker").unwrap().model =
            Some("vendor/model-c:none".to_string());
        assert!(config.validate().is_ok());
    }

    #[tokio::test]
    async fn hook_validates_default_thinking_level_with_value_free_reason() {
        let hook_scope = Scope::new_root(ConfigDocument::new());
        let bindings = crate::config_bindings::register(&hook_scope)
            .expect("register agent runtime config bindings");

        for level in ["not a level", "high:extra", "high,low"] {
            let current = Scope::new_root(ConfigDocument::new()).config();
            let candidate = Scope::new_root(document(json!({
                "default_thinking_level": level,
            })))
            .config();
            let mut payload = ConfigValidationPayload {
                current,
                candidate,
                changed_sections: vec![SECTION.to_string()],
                rejection_reason: None,
            };
            let outcome = validate_section(&mut payload, std::sync::Arc::clone(&bindings))
                .await
                .expect("hook must not return an arbitrary error");
            assert_eq!(outcome, HookOutcome::ShortCircuit);
            let reason = payload.rejection_reason.expect("rejection reason");
            assert!(
                !reason.contains(level),
                "reason must not expose '{level}': {reason}"
            );
        }

        for level in ["default", "auto", "none", "Vendor-Deep_2"] {
            let current = Scope::new_root(ConfigDocument::new()).config();
            let candidate = Scope::new_root(document(json!({
                "default_thinking_level": level,
            })))
            .config();
            let mut payload = ConfigValidationPayload {
                current,
                candidate,
                changed_sections: vec![SECTION.to_string()],
                rejection_reason: None,
            };
            let outcome = validate_section(&mut payload, std::sync::Arc::clone(&bindings))
                .await
                .expect("hook must not return an arbitrary error");
            assert_eq!(
                outcome,
                HookOutcome::Continue,
                "level '{level}' should pass validation"
            );
        }
    }
}
