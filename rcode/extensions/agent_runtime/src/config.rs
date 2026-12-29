//! Hot-reloadable `"agent_runtime"` configuration and its `config.validate` participation.
//!
//! Spec: AGT-API-02, AGT-ACC-05, AGT-ACC-15, CTR-INV-04

use crate::config_bindings::{defaults, AgentRuntimeBindings};
use rcode_core::{
    BoxFuture, ConfigDiagnostic, ConfigSnapshot, ConfigValidationPayload, CoreError, CoreResult,
    DurationResolver, DurationUnit, HookOutcome, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::{AgentRoleInfo, ModelPresets, ModelSpec, ThinkingLevel};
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

/// Public static agent_runtime fields in declaration order for deterministic diagnostics.
const AGENT_RUNTIME_FIELDS: [&str; 20] = [
    "default_provider",
    "default_model",
    "default_thinking_level",
    "fallback_models",
    "model_presets",
    "roles",
    "system_prompt",
    "temperature",
    "max_tokens",
    REQUEST_TIMEOUT_FIELD,
    STREAMING_TIMEOUT_FIELD,
    "max_retries",
    "stream_responses",
    "max_tool_iterations",
    "max_concurrent_sessions",
    "max_subagent_depth",
    "max_concurrent_subagents",
    TOOL_BATCH_TIMEOUT_FIELD,
    "auto_create_session",
    "mailbox_capacity",
];

const DURATION_GUIDANCE: &str =
    "use whole milliseconds or a duration string ending in 'ms', 's', 'm', 'h', or 'd'";

/// Which agent kinds may select one named role (`AGT-API-02`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RoleScope {
    Main,
    Subagent,
    #[default]
    All,
}

impl RoleScope {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Main => "main",
            Self::Subagent => "subagent",
            Self::All => "all",
        }
    }

    pub(crate) fn allows_main(self) -> bool {
        matches!(self, Self::Main | Self::All)
    }

    pub(crate) fn allows_subagent(self) -> bool {
        matches!(self, Self::Subagent | Self::All)
    }
}

/// Configuration for one named agent role (`AGT-API-02`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AgentRoleConfig {
    /// Which agent kinds may select this role (`main`, `subagent`, or `all`).
    pub scope: RoleScope,
    /// Nonblank summary describing the role's purpose.
    pub description: String,
    /// Optional complete `provider/model:level` override for this role.
    pub model: Option<String>,
    /// Ordered `provider/model:level` fallback targets for this role.
    pub fallback_models: Vec<String>,
    /// Optional system prompt override applied for this role.
    pub system_prompt: Option<String>,
    /// Optional tool allowlist ceiling intersected with effective permissions.
    pub allowed_tools: Option<Vec<String>>,
    /// Optional per-turn tool-loop iteration limit (`>= 1`).
    pub max_iterations: Option<u32>,
    /// Optional sampling temperature override sent to the provider.
    pub temperature: Option<f32>,
    /// Optional output-token limit override sent to the provider.
    pub max_tokens: Option<u32>,
}

/// Frozen selection of one validated named role stored with a session (`AGT-API-03`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectedRole {
    pub name: String,
    pub config: AgentRoleConfig,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RoleValidationProblem {
    Name,
    Description,
    Model,
    FallbackModels,
    MaxIterations,
}

pub(crate) fn valid_role_name(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
        })
}

pub(crate) fn role_validation_problem(
    name: &str,
    role: &AgentRoleConfig,
) -> Option<RoleValidationProblem> {
    if !valid_role_name(name) {
        return Some(RoleValidationProblem::Name);
    }
    if role.description.trim().is_empty() {
        return Some(RoleValidationProblem::Description);
    }
    if role
        .model
        .as_deref()
        .is_some_and(|model| !valid_selection_syntax(model))
    {
        return Some(RoleValidationProblem::Model);
    }
    if role
        .fallback_models
        .iter()
        .any(|fallback| !valid_selection_syntax(fallback))
    {
        return Some(RoleValidationProblem::FallbackModels);
    }
    if role.max_iterations == Some(0) {
        return Some(RoleValidationProblem::MaxIterations);
    }
    None
}

fn valid_selection_syntax(value: &str) -> bool {
    value.strip_prefix('@').map_or_else(|| ModelSpec::parse(value).is_ok(), valid_role_name)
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
    /// Provider ID paired with `default_model` and `default_thinking_level` at `NewSession`.
    pub default_provider: String,
    /// Model name paired with `default_provider` and `default_thinking_level` at `NewSession`.
    pub default_model: String,
    /// Default thinking level paired with `default_provider` and `default_model`.
    ///
    /// Spec: AGT-API-02
    pub default_thinking_level: String,
    /// Ordered model fallbacks used when no session-specific fallback list is configured.
    ///
    /// Spec: AGT-API-02, AGT-ACC-15
    pub fallback_models: Vec<String>,
    /// Named ordered physical model selections (`AGT-API-02`, `PROTO-API-01`).
    pub model_presets: BTreeMap<String, Vec<String>>,
    /// Named main/subagent roles; stored sessions freeze only the selected main role.
    pub roles: BTreeMap<String, AgentRoleConfig>,
    /// Optional agent-level system prompt sent with model requests.
    pub system_prompt: Option<String>,
    /// Optional sampling temperature forwarded to the provider.
    pub temperature: Option<f32>,
    /// Optional maximum output tokens forwarded to the provider.
    pub max_tokens: Option<u32>,
    /// Per-request deadline in milliseconds (`>= 100`), also accepting duration strings.
    pub request_timeout_ms: u64,
    /// Idle deadline between streamed body chunks in milliseconds (`>= 100`), also accepting duration strings.
    pub streaming_timeout_ms: u64,
    /// Retry budget after the initial request attempt (`0` disables retries).
    pub max_retries: u32,
    /// Enables incremental streaming of response text when supported by the provider.
    pub stream_responses: bool,
    /// Maximum model/tool-loop iterations allowed within a single turn (`>= 1`).
    pub max_tool_iterations: u32,
    /// Maximum simultaneously live sessions admitted by the runtime (`>= 1`).
    pub max_concurrent_sessions: usize,
    /// Maximum child subagent nesting depth (`0` disables subagent creation).
    pub max_subagent_depth: u32,
    /// Maximum simultaneously running subagents per session (`>= 1`).
    pub max_concurrent_subagents: usize,
    /// Maximum duration for one tool batch in milliseconds (`>= 100`), also accepting duration strings.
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
            model_presets: BTreeMap::new(),
            roles: BTreeMap::new(),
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
    /// Configured main-eligible role names and descriptions in deterministic name order
    /// (`AGT-API-03`). No role is synthesized.
    pub fn main_roles(&self) -> Vec<AgentRoleInfo> {
        self.roles
            .iter()
            .filter(|(_, role)| role.scope.allows_main())
            .map(|(name, role)| AgentRoleInfo {
                name: name.clone(),
                description: role.description.clone(),
            })
            .collect()
    }

    pub(crate) fn selected_main_role(&self, name: &str) -> Option<&AgentRoleConfig> {
        self.roles.get(name).filter(|role| role.scope.allows_main())
    }

    /// Builds the complete default primary model target from the split defaults.
    ///
    /// `default` and `auto` map to an unspecified thinking level, while `none` remains explicit.
    ///
    /// Spec: AGT-API-02, PROTO-API-01
    pub(crate) fn default_primary(&self) -> CoreResult<ModelSpec> {
        if self.default_model.starts_with('@') {
            return Ok(self.presets()?.resolve(&self.default_model)?.remove(0));
        }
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

    pub(crate) fn presets(&self) -> CoreResult<ModelPresets> {
        ModelPresets::new(self.model_presets.clone())
    }

    /// Expands the default primary tail followed by ordered fallback selections.
    pub(crate) fn default_fallbacks(&self) -> CoreResult<Vec<ModelSpec>> {
        let presets = self.presets()?;
        let mut result = if self.default_model.starts_with('@') {
            presets.resolve(&self.default_model)?.into_iter().skip(1).collect()
        } else {
            Vec::new()
        };
        for selection in &self.fallback_models {
            result.extend(presets.resolve(selection)?);
        }
        if self.default_model.starts_with('@') || self.fallback_models.iter().any(|s| s.starts_with('@')) {
            let mut unique = Vec::new();
            for model in result {
                if !unique.contains(&model) { unique.push(model); }
            }
            Ok(unique)
        } else {
            Ok(result)
        }
    }

    /// Enforces numeric bounds and fallback-model syntax from `AGT-API-02`.
    pub(crate) fn validate(&self) -> CoreResult<()> {
        self.validate_diagnostic()
            .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
    }

    /// Validates domain rules into an actionable owner diagnostic for `config.validate`.
    fn validate_diagnostic(&self) -> Result<(), ConfigDiagnostic> {
        let checks = [
            (
                self.max_tool_iterations >= 1,
                "max_tool_iterations",
                "set max_tool_iterations to 1 or greater",
            ),
            (
                self.max_concurrent_sessions >= 1,
                "max_concurrent_sessions",
                "set max_concurrent_sessions to 1 or greater",
            ),
            (
                self.max_concurrent_subagents >= 1,
                "max_concurrent_subagents",
                "set max_concurrent_subagents to 1 or greater",
            ),
            (
                self.request_timeout_ms >= 100,
                "request_timeout_ms",
                "set request_timeout_ms to at least 100 milliseconds",
            ),
            (
                self.streaming_timeout_ms >= 100,
                "streaming_timeout_ms",
                "set streaming_timeout_ms to at least 100 milliseconds",
            ),
            (
                self.tool_batch_timeout_ms >= 100,
                "tool_batch_timeout_ms",
                "set tool_batch_timeout_ms to at least 100 milliseconds",
            ),
            (
                self.mailbox_capacity >= 1,
                "mailbox_capacity",
                "set mailbox_capacity to 1 or greater",
            ),
        ];
        for (valid, field, guidance) in checks {
            if !valid {
                return Err(ConfigDiagnostic::new(SECTION, field, "range", guidance));
            }
        }
        let presets = self.presets().map_err(|_| ConfigDiagnostic::new(
            SECTION, "model_presets", "invalid_value",
            "use valid preset names with nonempty lists of complete physical model targets",
        ))?;
        if self.default_primary().is_err() {
            return Err(self.default_target_diagnostic());
        }
        if self
            .fallback_models
            .iter()
            .any(|fallback| presets.resolve(fallback).is_err())
        {
            return Err(ConfigDiagnostic::new(
                SECTION,
                "fallback_models",
                "invalid_value",
                "use complete provider/model:level model targets in fallback_models",
            ));
        }
        for (name, role_cfg) in &self.roles {
            let problem = role_validation_problem(name, role_cfg).or_else(|| {
                if role_cfg.model.as_deref().is_some_and(|model| presets.resolve(model).is_err()) {
                    Some(RoleValidationProblem::Model)
                } else if role_cfg.fallback_models.iter().any(|model| presets.resolve(model).is_err()) {
                    Some(RoleValidationProblem::FallbackModels)
                } else {
                    None
                }
            });
            let Some(problem) = problem else { continue; };
            return Err(match problem {
                RoleValidationProblem::Name => ConfigDiagnostic::new(
                    SECTION,
                    "roles",
                    "role_name",
                    "use role names containing only lowercase ASCII letters, digits, '_' or '-'",
                ),
                RoleValidationProblem::Description => ConfigDiagnostic::new(
                    SECTION,
                    "roles",
                    "role_description",
                    "give every role a non-empty description",
                ),
                RoleValidationProblem::Model => ConfigDiagnostic::new(
                    SECTION,
                    "roles",
                    "role_model",
                    "use a complete provider/model:level model target for each role model",
                ),
                RoleValidationProblem::FallbackModels => ConfigDiagnostic::new(
                    SECTION,
                    "roles",
                    "role_fallback_models",
                    "use complete provider/model:level model targets for each role fallback model",
                ),
                RoleValidationProblem::MaxIterations => ConfigDiagnostic::new(
                    SECTION,
                    "roles",
                    "role_max_iterations",
                    "set role max_iterations to 1 or greater",
                ),
            });
        }
        Ok(())
    }

    /// Attributes a rejected split default model target to the narrowest invalid field.
    fn default_target_diagnostic(&self) -> ConfigDiagnostic {
        let level = self.default_thinking_level.as_str();
        if !matches!(level, "default" | "auto") && ThinkingLevel::parse(level).is_none() {
            return ConfigDiagnostic::new(
                SECTION,
                "default_thinking_level",
                "invalid_value",
                "use 'default', 'auto', 'none', or a thinking level name without whitespace, ':' or ','",
            );
        }
        if self.default_provider.is_empty()
            || self.default_provider.trim() != self.default_provider
            || self.default_provider.chars().any(char::is_whitespace)
            || self.default_provider.contains('/')
        {
            return ConfigDiagnostic::new(
                SECTION,
                "default_provider",
                "invalid_value",
                "use a non-empty provider name without whitespace or '/'",
            );
        }
        if self.default_model.is_empty()
            || self.default_model.trim() != self.default_model
            || self.default_model.chars().any(char::is_whitespace)
        {
            return ConfigDiagnostic::new(
                SECTION,
                "default_model",
                "invalid_value",
                "use a non-empty model name without whitespace",
            );
        }
        ConfigDiagnostic::new(
            SECTION,
            "",
            "invalid_value",
            "configure default_provider, default_model, and default_thinking_level as one complete model target",
        )
    }
}

fn section_type_diagnostic() -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        SECTION,
        "",
        "invalid_type",
        "configure the agent_runtime section as a table",
    )
}

fn unknown_field_diagnostic() -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        SECTION,
        "",
        "unknown_field",
        "remove unknown keys from the agent_runtime section",
    )
}

fn field_type_diagnostic(field: &'static str, guidance: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new(SECTION, field, "invalid_type", guidance)
}

/// Rejects a non-table section and unknown top-level keys before typed field evaluation.
fn validate_section_shape(snapshot: &ConfigSnapshot) -> Result<(), ConfigDiagnostic> {
    let Some(section) = snapshot.raw_section(SECTION) else {
        return Ok(());
    };
    let object = section.as_object().ok_or_else(section_type_diagnostic)?;
    if object
        .keys()
        .any(|key| !AGENT_RUNTIME_FIELDS.contains(&key.as_str()))
    {
        return Err(unknown_field_diagnostic());
    }
    Ok(())
}

fn validate_raw_field(
    field: &'static str,
    value: &Value,
) -> Result<Option<u64>, ConfigDiagnostic> {
    match field {
        REQUEST_TIMEOUT_FIELD | STREAMING_TIMEOUT_FIELD | TOOL_BATCH_TIMEOUT_FIELD => {
            let milliseconds = DurationResolver::new(DurationUnit::Milliseconds)
                .resolve(value, field)
                .map_err(|error| {
                    ConfigDiagnostic::new(
                        SECTION,
                        field,
                        error.kind().code(),
                        DURATION_GUIDANCE,
                    )
                })?;
            Ok(Some(milliseconds))
        }
        "default_provider" | "default_model" | "default_thinking_level" => {
            serde_json::from_value::<String>(value.clone())
                .map_err(|_| field_type_diagnostic(field, "use a string"))?;
            Ok(None)
        }
        "fallback_models" => {
            serde_json::from_value::<Vec<String>>(value.clone())
                .map_err(|_| field_type_diagnostic(field, "use an array of strings"))?;
            Ok(None)
        }
        "model_presets" => {
            serde_json::from_value::<BTreeMap<String, Vec<String>>>(value.clone())
                .map_err(|_| field_type_diagnostic(field, "use a table of arrays of model targets"))?;
            Ok(None)
        }
        "roles" => {
            serde_json::from_value::<BTreeMap<String, AgentRoleConfig>>(value.clone())
                .map_err(|_| {
                    field_type_diagnostic(
                        field,
                        "configure roles as a table of role definitions with known fields and correct value types",
                    )
                })?;
            Ok(None)
        }
        "system_prompt" => {
            serde_json::from_value::<Option<String>>(value.clone())
                .map_err(|_| field_type_diagnostic(field, "use a string or null"))?;
            Ok(None)
        }
        "temperature" => {
            serde_json::from_value::<Option<f32>>(value.clone())
                .map_err(|_| field_type_diagnostic(field, "use a number or null"))?;
            Ok(None)
        }
        "max_tokens" => {
            serde_json::from_value::<Option<u32>>(value.clone())
                .map_err(|_| field_type_diagnostic(field, "use a non-negative integer or null"))?;
            Ok(None)
        }
        "max_retries" | "max_tool_iterations" | "max_subagent_depth" => {
            serde_json::from_value::<u32>(value.clone())
                .map_err(|_| field_type_diagnostic(field, "use a non-negative integer"))?;
            Ok(None)
        }
        "stream_responses" | "auto_create_session" => {
            serde_json::from_value::<bool>(value.clone())
                .map_err(|_| field_type_diagnostic(field, "use true or false"))?;
            Ok(None)
        }
        "max_concurrent_sessions" | "max_concurrent_subagents" | "mailbox_capacity" => {
            serde_json::from_value::<usize>(value.clone())
                .map_err(|_| field_type_diagnostic(field, "use a non-negative integer"))?;
            Ok(None)
        }
        _ => unreachable!("all agent_runtime fields are statically classified"),
    }
}

/// Resolves a raw section into typed configuration with an actionable diagnostic on rejection.
fn resolve_section_diagnostic(
    snapshot: &ConfigSnapshot,
) -> Result<AgentRuntimeConfig, ConfigDiagnostic> {
    validate_section_shape(snapshot)?;
    let Some(section) = snapshot.raw_section(SECTION) else {
        return Ok(AgentRuntimeConfig::default());
    };
    let object = section.as_object().ok_or_else(section_type_diagnostic)?;
    let mut resolved = section.clone();
    let resolved_object = resolved.as_object_mut().ok_or_else(section_type_diagnostic)?;
    for field in AGENT_RUNTIME_FIELDS {
        let Some(value) = object.get(field) else {
            continue;
        };
        if let Some(milliseconds) = validate_raw_field(field, value)? {
            resolved_object.insert(field.to_string(), Value::from(milliseconds));
        }
    }
    serde_json::from_value(resolved).map_err(|_| {
        ConfigDiagnostic::new(
            SECTION,
            "",
            "invalid_section",
            "use only agent_runtime fields with valid value types",
        )
    })
}

#[cfg(test)]
fn resolve_section(snapshot: &ConfigSnapshot) -> CoreResult<AgentRuntimeConfig> {
    resolve_section_diagnostic(snapshot).map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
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
                payload.rejection_reason = Some(error.diagnostic(SECTION));
                return Ok(HookOutcome::ShortCircuit);
            }
        };
        if let Err(diagnostic) = validate_section_shape(&payload.candidate) {
            payload.rejection_reason = Some(diagnostic);
            return Ok(HookOutcome::ShortCircuit);
        }
        let config = match bindings.evaluate_with_graph(payload.candidate.clone(), &graph) {
            Ok(config) => config,
            Err(_) => {
                let diagnostic = resolve_section_diagnostic(&payload.candidate)
                    .err()
                    .unwrap_or_else(|| {
                        ConfigDiagnostic::new(
                            SECTION,
                            "",
                            "evaluation_failed",
                            "check the agent_runtime configuration bindings",
                        )
                    });
                payload.rejection_reason = Some(diagnostic);
                return Ok(HookOutcome::ShortCircuit);
            }
        };
        if let Err(diagnostic) = config.validate_diagnostic() {
            payload.rejection_reason = Some(diagnostic);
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
    fn preset_defaults_expand_in_order_and_validate_references() {
        let scope = Scope::new_root(document(json!({
            "default_model": "@fast",
            "model_presets": {
                "fast": ["p/a:default", "p/b:high"],
                "backup": ["p/b:high", "p/c:none"]
            },
            "fallback_models": ["@backup"],
            "roles": {"worker": {"description": "worker", "model": "@fast"}}
        })));
        let config = resolve_section(&scope.config()).unwrap();
        config.validate().unwrap();
        assert_eq!(config.default_primary().unwrap().to_string(), "p/a:default");
        assert_eq!(
            config.default_fallbacks().unwrap().iter().map(ToString::to_string).collect::<Vec<_>>(),
            vec!["p/b:high", "p/c:none"]
        );
        for invalid in [
            json!({"model_presets": {"bad": []}}),
            json!({"model_presets": {"bad": ["@other"]}}),
            json!({"default_model": "@missing"}),
            json!({"fallback_models": ["@missing"]}),
            json!({"roles": {"worker": {"description": "worker", "model": "@missing"}}}),
        ] {
            let scope = Scope::new_root(document(invalid));
            assert!(resolve_section(&scope.config()).unwrap().validate().is_err());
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
            assert_eq!(reason.owner(), SECTION);
            assert_eq!(reason.field(), field);
            assert_eq!(reason.code(), "invalid_syntax");
            assert!(!reason.to_string().contains("1.5s"));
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

        config.roles.insert(
            "worker".to_string(),
            super::AgentRoleConfig {
                description: "Worker".to_string(),
                model: Some("vendor/model-b".to_string()),
                ..Default::default()
            },
        );
        assert!(config.validate().is_err());
        config.roles.get_mut("worker").unwrap().model =
            Some("vendor/model-c:none".to_string());
        assert!(config.validate().is_ok());
    }

    #[test]
    fn role_scope_defaults_to_all_and_filters_main_discovery() {
        use super::{AgentRoleConfig, RoleScope};
        use rcode_protocol::AgentRoleInfo;

        assert_eq!(RoleScope::default(), RoleScope::All);
        assert_eq!(serde_json::to_value(RoleScope::Main).unwrap(), json!("main"));
        assert_eq!(
            serde_json::to_value(RoleScope::Subagent).unwrap(),
            json!("subagent")
        );
        assert_eq!(serde_json::to_value(RoleScope::All).unwrap(), json!("all"));

        let mut config = AgentRuntimeConfig::default();
        config.roles.insert(
            "defaulted".to_string(),
            AgentRoleConfig {
                description: "No explicit scope".to_string(),
                ..Default::default()
            },
        );
        config.roles.insert(
            "main_only".to_string(),
            AgentRoleConfig {
                scope: RoleScope::Main,
                description: "Main only".to_string(),
                ..Default::default()
            },
        );
        config.roles.insert(
            "child_only".to_string(),
            AgentRoleConfig {
                scope: RoleScope::Subagent,
                description: "Child only".to_string(),
                ..Default::default()
            },
        );
        assert!(config.validate().is_ok());
        assert_eq!(
            config.main_roles(),
            vec![
                AgentRoleInfo {
                    name: "defaulted".to_string(),
                    description: "No explicit scope".to_string(),
                },
                AgentRoleInfo {
                    name: "main_only".to_string(),
                    description: "Main only".to_string(),
                },
            ]
        );
        assert!(config.selected_main_role("defaulted").is_some());
        assert!(config.selected_main_role("main_only").is_some());
        assert!(config.selected_main_role("child_only").is_none());
        assert!(config.selected_main_role("missing").is_none());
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
            assert_eq!(reason.owner(), SECTION);
            assert_eq!(reason.field(), "default_thinking_level");
            assert_eq!(reason.code(), "invalid_value");
            assert!(
                !reason.to_string().contains(level),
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
