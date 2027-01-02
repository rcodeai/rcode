//! Hot-reloadable `"tool_runtime"` configuration and its `config.validate` gate.
//!
//! Spec: TOOL-API-02, TOOL-API-01, TOOL-API-06, CTR-INV-04

use crate::bindings::OwnerBindings;
use crate::shell_config::ShellConfig;
use rcode_config_contract::{session_setting, ConfigScope, FieldPath, SourcedConfigReader};
use rcode_core::{
    CountResolver, ConfigDiagnostic, ConfigResolutionContext, ConfigSnapshot,
    ConfigValidationPayload, ConfigValueError, CoreError, CoreResult, DurationResolver,
    DurationUnit, HookOutcome, PathExpansion, PathResolver, Scope, HOOK_CONFIG_VALIDATE,
};
#[cfg(test)]
use rcode_core::ConfigDocument;
use rcode_protocol::{
    keys, session_metadata_keys, AgentContextState, FileAction, FileOperation, FilePolicy, FileRule,
    ModelSpec, SessionMeta, ThinkingLevel, VirtualFilePolicy, VirtualFileRule, WorkspacePolicy,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
#[cfg(test)]
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

/// Configuration namespace owned by this extension.
pub(crate) const NAMESPACE: &str = "tool_runtime";

/// Static raw-field labels used by value-free resolution failures.
const WORKSPACE_ROOT_FIELD: &str = "workspace_root";
const DEFAULT_TIMEOUT_MS_FIELD: &str = "default_timeout_ms";
const BGTASK_AUTO_AFTER_MS_FIELD: &str = "bgtask_auto_after_ms";
const BGTASK_WAKE_DELAY_MS_FIELD: &str = "bgtask_wake_delay_ms";
const MAX_OUTPUT_CHARS_FIELD: &str = "max_output_chars";
const DEFAULT_READ_CHARS_FIELD: &str = "default_read_chars";
const EDIT_MODE_FIELD: &str = "edit_mode";
const EDIT_RULES_FIELD: &str = "edit_rules";
const FILE_POLICY_FIELD: &str = "file_policy";
const VIRTUAL_FILES_FIELD: &str = "virtual_files";

const EDIT_MODE_PATH: FieldPath = FieldPath::new(&["tool_runtime", "edit_mode"]);
const EDIT_RULES_PATH: FieldPath = FieldPath::new(&["tool_runtime", "edit_rules"]);

const EDIT_MODE_GUIDANCE: &str =
    "use replace, patch, apply_patch, hashline, or sloppy in edit_mode and edit_rules rules";
const EDIT_RULES_GUIDANCE: &str =
    "use an array of edit_rules rule tables with mode and optional selectors";
const EDIT_RULE_AGENT_GUIDANCE: &str = "use main or subagent for agent selectors in edit_rules";
const EDIT_RULE_SELECTOR_GUIDANCE: &str =
    "use nonempty string selectors in edit_rules; role, provider, model, and thinking_level accept '*'";
const EDIT_RULE_THINKING_GUIDANCE: &str =
    "use canonical thinking tokens in edit_rules thinking_level selectors";
const EDIT_RULE_ALLOWED_KEYS: [&str; 6] =
    ["mode", "agent", "role", "provider", "model", "thinking_level"];
const FILE_POLICY_GUIDANCE: &str =
    "use rule tables with path, optional operation, optional recursive, and action";
const FILE_RULE_ALLOWED_KEYS: [&str; 4] = ["path", "operation", "recursive", "action"];

/// Declared `ExpandHome` policy for `workspace_root`.
const WORKSPACE_ROOT_RESOLVER: PathResolver =
    PathResolver::new(PathExpansion::ExpandHome);
/// Declared native millisecond unit for `default_timeout_ms`.
const DEFAULT_TIMEOUT_MS_RESOLVER: DurationResolver =
    DurationResolver::new(DurationUnit::Milliseconds);
/// Declared native millisecond unit for `bgtask_auto_after_ms`.
const BGTASK_AUTO_AFTER_MS_RESOLVER: DurationResolver =
    DurationResolver::new(DurationUnit::Milliseconds);
/// Declared native millisecond unit for `bgtask_wake_delay_ms`.
const BGTASK_WAKE_DELAY_MS_RESOLVER: DurationResolver =
    DurationResolver::new(DurationUnit::Milliseconds);
/// Declared scalar count unit for `max_output_chars`.
const MAX_OUTPUT_CHARS_RESOLVER: CountResolver = CountResolver::new();
/// Declared scalar count unit for `default_read_chars`.
const DEFAULT_READ_CHARS_RESOLVER: CountResolver = CountResolver::new();

pub(crate) fn resolve_workspace_root(
    value: &Value,
    context: &ConfigResolutionContext,
) -> Result<PathBuf, ConfigValueError> {
    WORKSPACE_ROOT_RESOLVER.resolve(value, WORKSPACE_ROOT_FIELD, context)
}

pub(crate) fn resolve_default_timeout_ms(value: &Value) -> Result<u64, ConfigValueError> {
    DEFAULT_TIMEOUT_MS_RESOLVER.resolve(value, DEFAULT_TIMEOUT_MS_FIELD)
}

pub(crate) fn resolve_bgtask_auto_after_ms(value: &Value) -> Result<u64, ConfigValueError> {
    BGTASK_AUTO_AFTER_MS_RESOLVER.resolve(value, BGTASK_AUTO_AFTER_MS_FIELD)
}

pub(crate) fn resolve_bgtask_wake_delay_ms(value: &Value) -> Result<u64, ConfigValueError> {
    BGTASK_WAKE_DELAY_MS_RESOLVER.resolve(value, BGTASK_WAKE_DELAY_MS_FIELD)
}

pub(crate) fn resolve_max_output_chars(value: &Value) -> Result<usize, ConfigValueError> {
    MAX_OUTPUT_CHARS_RESOLVER.resolve_usize(value, MAX_OUTPUT_CHARS_FIELD)
}

pub(crate) fn resolve_default_read_chars(value: &Value) -> Result<usize, ConfigValueError> {
    DEFAULT_READ_CHARS_RESOLVER.resolve_usize(value, DEFAULT_READ_CHARS_FIELD)
}

/// Edit tool grammar selection (`TOOL-API-02`).
///
/// The selected mode is fixed at startup (restart required) and advertises only its own grammar
/// and argument shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum EditMode {
    Replace,
    Patch,
    ApplyPatch,
    Hashline,
    #[default]
    Sloppy,
}

impl EditMode {
    /// Parses one exact snake_case spelling; every other spelling is invalid.
    pub(crate) fn parse(raw: &str) -> Option<Self> {
        match raw {
            "replace" => Some(Self::Replace),
            "patch" => Some(Self::Patch),
            "apply_patch" => Some(Self::ApplyPatch),
            "hashline" => Some(Self::Hashline),
            "sloppy" => Some(Self::Sloppy),
            _ => None,
        }
    }

    /// Returns the exact snake_case spelling.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Replace => "replace",
            Self::Patch => "patch",
            Self::ApplyPatch => "apply_patch",
            Self::Hashline => "hashline",
            Self::Sloppy => "sloppy",
        }
    }
}

pub(crate) fn parse_edit_mode(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<EditMode, ConfigDiagnostic> {
    parse_edit_mode_value(value, field)
}

fn parse_edit_mode_value(value: &Value, field: &'static str) -> Result<EditMode, ConfigDiagnostic> {
    let Some(text) = value.as_str() else {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_type",
            EDIT_MODE_GUIDANCE,
        ));
    };
    EditMode::parse(text).ok_or_else(|| {
        ConfigDiagnostic::new(NAMESPACE, field, "invalid_value", EDIT_MODE_GUIDANCE)
    })
}

/// One ordered edit-mode override rule (`TOOL-API-02`).
///
/// A rule selects its `mode` when every present selector matches. Absent selectors impose no
/// constraint, and a missing attribute never satisfies a selector. `agent` matches `main` or
/// `subagent` exactly; the other selectors match case-sensitively against whole values where `*`
/// matches zero or more characters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EditRule {
    /// Edit grammar mode selected when every present selector matches.
    pub mode: EditMode,
    /// Exact agent kind selector (`main` or `subagent`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// Case-sensitive role name pattern supporting `*` wildcards.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Case-sensitive provider ID pattern supporting `*` wildcards.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    /// Case-sensitive model ID pattern supporting `*` wildcards.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Case-sensitive canonical thinking-level pattern supporting `*` wildcards.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<String>,
}

impl<'de> Deserialize<'de> for EditRule {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        parse_edit_rule(&value, EDIT_RULES_FIELD).map_err(|diagnostic| {
            <D::Error as serde::de::Error>::custom(diagnostic.to_string())
        })
    }
}

impl EditRule {
    fn matches(&self, attributes: &EditRuleAttributes) -> bool {
        self.agent
            .as_deref()
            .map_or(true, |selector| attributes.agent == Some(selector))
            && selector_matches(self.role.as_deref(), attributes.role.as_deref())
            && selector_matches(self.provider.as_deref(), attributes.provider.as_deref())
            && selector_matches(self.model.as_deref(), attributes.model.as_deref())
            && selector_matches(
                self.thinking_level.as_deref(),
                attributes.thinking_level.as_deref(),
            )
    }
}

/// Attributes available to selectors for one invocation (`TOOL-API-02`, `TOOL-API-03`).
struct EditRuleAttributes {
    agent: Option<&'static str>,
    role: Option<String>,
    provider: Option<String>,
    model: Option<String>,
    thinking_level: Option<String>,
}

fn selector_matches(selector: Option<&str>, attribute: Option<&str>) -> bool {
    match selector {
        None => true,
        Some(selector) => attribute.is_some_and(|value| wildcard_matches(selector, value)),
    }
}

/// Case-sensitive whole-string match where `*` matches zero or more characters.
///
/// Byte-wise scanning is equivalent for valid UTF-8: a literal segment starts with an ASCII or
/// lead byte and cannot match at a continuation byte, so every accepted split stays on character
/// boundaries and avoids per-match allocation.
fn wildcard_matches(pattern: &str, value: &str) -> bool {
    let pattern = pattern.as_bytes();
    let value = value.as_bytes();
    let (mut pattern_index, mut value_index) = (0, 0);
    let mut star: Option<usize> = None;
    let mut resume = 0;
    while value_index < value.len() {
        if pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
            star = Some(pattern_index);
            pattern_index += 1;
            resume = value_index;
        } else if pattern_index < pattern.len() && pattern[pattern_index] == value[value_index] {
            pattern_index += 1;
            value_index += 1;
        } else if let Some(star_index) = star {
            resume += 1;
            value_index = resume;
            pattern_index = star_index + 1;
        } else {
            return false;
        }
    }
    while pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
        pattern_index += 1;
    }
    pattern_index == pattern.len()
}

pub(crate) fn parse_edit_rules(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<Vec<EditRule>, ConfigDiagnostic> {
    parse_edit_rules_value(value, field)
}

fn parse_edit_rules_value(
    value: &Value,
    field: &'static str,
) -> Result<Vec<EditRule>, ConfigDiagnostic> {
    let Some(items) = value.as_array() else {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_type",
            EDIT_RULES_GUIDANCE,
        ));
    };
    items
        .iter()
        .map(|rule| parse_edit_rule(rule, field))
        .collect()
}

fn parse_edit_rule(rule: &Value, field: &'static str) -> Result<EditRule, ConfigDiagnostic> {
    let Some(object) = rule.as_object() else {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_type",
            EDIT_RULES_GUIDANCE,
        ));
    };
    if object
        .keys()
        .any(|key| !EDIT_RULE_ALLOWED_KEYS.contains(&key.as_str()))
    {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "unknown_field",
            "remove unknown keys from edit_rules rules",
        ));
    }
    let Some(mode) = object.get("mode") else {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_value",
            "include mode in each edit_rules rule",
        ));
    };
    let mode = parse_edit_mode_value(mode, field)?;
    let agent = parse_edit_rule_selector(object, "agent", field)?;
    if let Some(agent) = agent.as_deref() {
        if !matches!(agent, "main" | "subagent") {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                field,
                "invalid_value",
                EDIT_RULE_AGENT_GUIDANCE,
            ));
        }
    }
    let role = parse_edit_rule_selector(object, "role", field)?;
    let provider = parse_edit_rule_selector(object, "provider", field)?;
    let model = parse_edit_rule_selector(object, "model", field)?;
    let thinking_level = parse_edit_rule_selector(object, "thinking_level", field)?;
    if let Some(thinking_level) = thinking_level.as_deref() {
        if !thinking_level.contains('*')
            && thinking_level != "default"
            && ThinkingLevel::parse(thinking_level).is_none()
        {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                field,
                "invalid_value",
                EDIT_RULE_THINKING_GUIDANCE,
            ));
        }
    }
    Ok(EditRule {
        mode,
        agent,
        role,
        provider,
        model,
        thinking_level,
    })
}

fn parse_edit_rule_selector(
    object: &serde_json::Map<String, Value>,
    selector: &'static str,
    field: &'static str,
) -> Result<Option<String>, ConfigDiagnostic> {
    let Some(value) = object.get(selector) else {
        return Ok(None);
    };
    let Some(text) = value.as_str() else {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_type",
            EDIT_RULE_SELECTOR_GUIDANCE,
        ));
    };
    if text.is_empty() {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_value",
            EDIT_RULE_SELECTOR_GUIDANCE,
        ));
    }
    Ok(Some(text.to_string()))
}

fn validate_edit_rule(rule: &EditRule) -> Result<(), ConfigDiagnostic> {
    for selector in [
        &rule.agent,
        &rule.role,
        &rule.provider,
        &rule.model,
        &rule.thinking_level,
    ] {
        if let Some(text) = selector {
            if text.is_empty() {
                return Err(ConfigDiagnostic::new(
                    NAMESPACE,
                    EDIT_RULES_FIELD,
                    "invalid_value",
                    EDIT_RULE_SELECTOR_GUIDANCE,
                ));
            }
        }
    }
    if let Some(agent) = rule.agent.as_deref() {
        if !matches!(agent, "main" | "subagent") {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                EDIT_RULES_FIELD,
                "invalid_value",
                EDIT_RULE_AGENT_GUIDANCE,
            ));
        }
    }
    if let Some(thinking_level) = rule.thinking_level.as_deref() {
        if !thinking_level.contains('*')
            && thinking_level != "default"
            && ThinkingLevel::parse(thinking_level).is_none()
        {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                EDIT_RULES_FIELD,
                "invalid_value",
                EDIT_RULE_THINKING_GUIDANCE,
            ));
        }
    }
    Ok(())
}

pub(crate) fn encode_edit_mode(value: &EditMode) -> CoreResult<Value> {
    Ok(Value::String(value.as_str().to_string()))
}

pub(crate) fn validate_stored_edit_mode(value: &Value) -> CoreResult<()> {
    let Some(text) = value.as_str() else {
        return Err(CoreError::Config(
            ConfigDiagnostic::new(NAMESPACE, EDIT_MODE_FIELD, "invalid_type", EDIT_MODE_GUIDANCE)
                .to_string(),
        ));
    };
    if EditMode::parse(text).is_none() {
        return Err(CoreError::Config(
            ConfigDiagnostic::new(NAMESPACE, EDIT_MODE_FIELD, "invalid_value", EDIT_MODE_GUIDANCE)
                .to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn encode_edit_rules(value: &Vec<EditRule>) -> CoreResult<Value> {
    Ok(Value::Array(value.iter().map(edit_rule_to_value).collect()))
}

fn edit_rule_to_value(rule: &EditRule) -> Value {
    let mut object = serde_json::Map::new();
    object.insert(
        "mode".to_string(),
        Value::String(rule.mode.as_str().to_string()),
    );
    for (key, selector) in [
        ("agent", &rule.agent),
        ("role", &rule.role),
        ("provider", &rule.provider),
        ("model", &rule.model),
        ("thinking_level", &rule.thinking_level),
    ] {
        if let Some(selector) = selector {
            object.insert(key.to_string(), Value::String(selector.clone()));
        }
    }
    Value::Object(object)
}

pub(crate) fn validate_stored_edit_rules(value: &Value) -> CoreResult<()> {
    parse_edit_rules_value(value, EDIT_RULES_FIELD)
        .map(|_| ())
        .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
}

/// Immutable session snapshot lookup and ordered rule matching for the edit tool mode.
///
/// A bound session uses its captured session settings; an unbound or legacy session falls back
/// to the supplied owner default. Rules match the inherited trusted agent kind, role (the frozen
/// main role for root agents and the child's own role for subagents), and primary model
/// attributes, and the first conjunctive match wins.
pub(crate) fn effective_edit_mode(scope: &Scope, default: EditMode) -> EditMode {
    let Ok(Some(meta)) = scope.get_inherited::<SessionMeta>(&keys::SESSION_META) else {
        return default;
    };
    let Some(settings) = meta
        .extra
        .get(session_metadata_keys::SESSION_SETTINGS)
        .and_then(Value::as_object)
    else {
        return default;
    };
    let session_default = session_setting(settings, EDIT_MODE_PATH)
        .and_then(Value::as_str)
        .and_then(EditMode::parse)
        .unwrap_or(default);
    let rules = session_setting(settings, EDIT_RULES_PATH)
        .and_then(|value| parse_edit_rules_value(value, EDIT_RULES_FIELD).ok())
        .unwrap_or_default();
    select_edit_mode(&rules, &edit_rule_attributes(scope), session_default)
}

fn select_edit_mode(
    rules: &[EditRule],
    attributes: &EditRuleAttributes,
    default: EditMode,
) -> EditMode {
    rules
        .iter()
        .find(|rule| rule.matches(attributes))
        .map_or(default, |rule| rule.mode)
}

fn edit_rule_attributes(scope: &Scope) -> EditRuleAttributes {
    let context = scope
        .get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT)
        .ok()
        .flatten();
    let (agent, role) = match context {
        Some(context) => {
            let agent = if context.parent_agent_id.is_none() && context.depth == 0 {
                Some("main")
            } else {
                Some("subagent")
            };
            (agent, context.role)
        }
        None => (None, None),
    };
    let primary = scope
        .get_inherited::<ModelSpec>(&keys::TOOL_PRIMARY_MODEL)
        .ok()
        .flatten();
    let (provider, model, thinking_level) = match primary {
        Some(spec) => (
            Some(spec.provider),
            Some(spec.model),
            canonical_thinking_token(spec.thinking_level.as_ref()),
        ),
        None => (None, None, None),
    };
    EditRuleAttributes {
        agent,
        role,
        provider,
        model,
        thinking_level,
    }
}

fn canonical_thinking_token(thinking_level: Option<&ThinkingLevel>) -> Option<String> {
    Some(thinking_level.map_or_else(
        || "default".to_string(),
        |level| level.as_str().to_string(),
    ))
}

pub(crate) fn parse_file_policy(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<Vec<FileRule>, ConfigDiagnostic> {
    let Some(items) = value.as_array() else {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_type",
            "use an array of file_policy rule tables",
        ));
    };
    items
        .iter()
        .map(|rule| parse_file_rule(rule, field))
        .collect()
}

/// Parses ordered virtual file rules (`TOOL-API-06`).
///
/// Rule `path` entries keep their Protocol match text verbatim: a trailing `*` is a literal
/// prefix matcher, a terminal `\*` matches one literal trailing `*`, and all other characters
/// are literal. Schemes must be valid and unreserved; suffixes must be nonempty.
pub(crate) fn parse_virtual_files(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<Vec<VirtualFileRule>, ConfigDiagnostic> {
    let invalid = || ConfigDiagnostic::new(
        NAMESPACE, field, "invalid_value",
        "use virtual file rules with a valid virtual path (trailing '*' prefixes, '\\*' a literal trailing '*'), optional operation, and action",
    );
    let items = value.as_array().ok_or_else(invalid)?;
    let mut rules = Vec::with_capacity(items.len());
    for item in items {
        let object = item.as_object().ok_or_else(invalid)?;
        if object.keys().any(|key| !["path", "operation", "action"].contains(&key.as_str())) {
            return Err(invalid());
        }
        let path = object.get("path").and_then(Value::as_str).ok_or_else(invalid)?;
        if !matches!(rcode_protocol::parse_virtual_target(path), Ok(Some(_))) {
            return Err(invalid());
        }
        let operation = match object.get("operation") {
            None => None,
            Some(value) => Some(match value.as_str() {
                Some("read") => FileOperation::Read,
                Some("write") => FileOperation::Write,
                Some("edit") => FileOperation::Edit,
                _ => return Err(invalid()),
            }),
        };
        let action = match object.get("action").and_then(Value::as_str) {
            Some("allow") => FileAction::Allow,
            Some("deny") => FileAction::Deny,
            Some("ask") => FileAction::Ask,
            _ => return Err(invalid()),
        };
        rules.push(VirtualFileRule { path: path.to_string(), operation, action });
    }
    Ok(rules)
}

fn parse_file_rule(rule: &Value, field: &'static str) -> Result<FileRule, ConfigDiagnostic> {
    let object = rule
        .as_object()
        .ok_or_else(|| ConfigDiagnostic::new(NAMESPACE, field, "invalid_type", FILE_POLICY_GUIDANCE))?;
    if object
        .keys()
        .any(|key| !FILE_RULE_ALLOWED_KEYS.contains(&key.as_str()))
    {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "unknown_field",
            "remove unknown keys from file_policy rules",
        ));
    }
    let path = object
        .get("path")
        .ok_or_else(|| ConfigDiagnostic::new(NAMESPACE, field, "invalid_value", FILE_POLICY_GUIDANCE))?;
    let Some(path) = path.as_str() else {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_type",
            "use a path string in file_policy rules",
        ));
    };
    let path = PathBuf::from(path);
    validate_file_rule_path(&path, field)?;
    let operation = match object.get("operation") {
        None => None,
        Some(value) => Some(parse_file_operation(value, field)?),
    };
    let recursive = match object.get("recursive") {
        None => false,
        Some(value) => value.as_bool().ok_or_else(|| {
            ConfigDiagnostic::new(
                NAMESPACE,
                field,
                "invalid_type",
                "use true or false for recursive in file_policy rules",
            )
        })?,
    };
    let action = object
        .get("action")
        .ok_or_else(|| ConfigDiagnostic::new(NAMESPACE, field, "invalid_value", FILE_POLICY_GUIDANCE))?;
    let action = parse_file_action(action, field)?;
    Ok(FileRule { path, operation, recursive, action })
}

fn parse_file_operation(
    value: &Value,
    field: &'static str,
) -> Result<FileOperation, ConfigDiagnostic> {
    let Some(text) = value.as_str() else {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_type",
            "use read, write, or edit for operation in file_policy rules",
        ));
    };
    match text {
        "read" => Ok(FileOperation::Read),
        "write" => Ok(FileOperation::Write),
        "edit" => Ok(FileOperation::Edit),
        _ => Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_value",
            "use read, write, or edit for operation in file_policy rules",
        )),
    }
}

fn parse_file_action(value: &Value, field: &'static str) -> Result<FileAction, ConfigDiagnostic> {
    let Some(text) = value.as_str() else {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_type",
            "use allow, deny, or ask for action in file_policy rules",
        ));
    };
    match text {
        "allow" => Ok(FileAction::Allow),
        "deny" => Ok(FileAction::Deny),
        "ask" => Ok(FileAction::Ask),
        _ => Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_value",
            "use allow, deny, or ask for action in file_policy rules",
        )),
    }
}

fn validate_file_rule_path(path: &PathBuf, field: &'static str) -> Result<(), ConfigDiagnostic> {
    if path.as_os_str().is_empty() {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_value",
            "use a non-empty path in file_policy rules",
        ));
    }
    if path.as_os_str().as_encoded_bytes().contains(&0) {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            field,
            "invalid_value",
            "remove NUL characters from file_policy rule paths",
        ));
    }
    Ok(())
}

pub(crate) const fn file_operation_name(operation: &FileOperation) -> &'static str {
    match operation {
        FileOperation::Read => "read",
        FileOperation::Write => "write",
        FileOperation::Edit => "edit",
    }
}

pub(crate) const fn file_action_name(action: &FileAction) -> &'static str {
    match action {
        FileAction::Allow => "allow",
        FileAction::Deny => "deny",
        FileAction::Ask => "ask",
    }
}

/// Samples the process home directory once for the owner's resolution lifetime.
///
/// The value is captured as a native [`PathBuf`] by the extension constructor and reused for
/// startup loading, every desired/effective validation pass, and hot reload.
pub(crate) fn system_home() -> Option<PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";
    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

#[cfg(test)]
fn present_value<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

#[cfg(test)]
/// Raw owner shape: numeric and path fields keep their JSON spelling until resolution.
///
/// Ordinary serde cannot parse unit strings into `u64`/`usize`, so those fields are retained as
/// raw [`Value`]s and converted by the declared resolvers. Missing fields use the owner defaults,
/// explicit nulls reject, and unknown keys reject.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawToolRuntimeConfig {
    #[serde(default, deserialize_with = "present_value")]
    workspace_root: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    default_timeout_ms: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    bgtask_auto_after_ms: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    bgtask_wake_delay_ms: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    max_output_chars: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    default_read_chars: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    max_parallel_calls: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    enable_builtin_fs: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    enable_bgtask: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    enable_dynamic_tool: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    disable_dynamic_tool_when_native_available: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    enable_result_capture: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    enable_result_read: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    edit_mode: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    edit_rules: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    file_policy: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    virtual_files: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    enable_builtin_subagent_tool: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    enable_custom_subagent: Option<Value>,
}

#[cfg(test)]
impl RawToolRuntimeConfig {
    /// Applies the owner's static resolvers and owner defaults to every raw field.
    fn resolve(
        self,
        context: &ConfigResolutionContext,
    ) -> Result<ToolRuntimeConfig, ConfigReadError> {
        let defaults = ToolRuntimeConfig::default();
        let workspace_root = match self.workspace_root {
            Some(value) => resolve_workspace_root(&value, context).map_err(ConfigReadError::Value)?,
            None => defaults.workspace_root,
        };
        let default_timeout_ms = match self.default_timeout_ms {
            Some(value) => resolve_default_timeout_ms(&value).map_err(ConfigReadError::Value)?,
            None => defaults.default_timeout_ms,
        };
        let bgtask_auto_after_ms = match self.bgtask_auto_after_ms {
            Some(value) => resolve_bgtask_auto_after_ms(&value).map_err(ConfigReadError::Value)?,
            None => defaults.bgtask_auto_after_ms,
        };
        let bgtask_wake_delay_ms = match self.bgtask_wake_delay_ms {
            Some(value) => resolve_bgtask_wake_delay_ms(&value).map_err(ConfigReadError::Value)?,
            None => defaults.bgtask_wake_delay_ms,
        };
        let max_output_chars = match self.max_output_chars {
            Some(value) => resolve_max_output_chars(&value).map_err(ConfigReadError::Value)?,
            None => defaults.max_output_chars,
        };
        let default_read_chars = match self.default_read_chars {
            Some(value) => resolve_default_read_chars(&value).map_err(ConfigReadError::Value)?,
            None => defaults.default_read_chars,
        };
        let max_parallel_calls = match self.max_parallel_calls {
            Some(value) => serde_json::from_value::<usize>(value)
                .map_err(|_| ConfigReadError::Section)?,
            None => defaults.max_parallel_calls,
        };
        let enable_builtin_fs = match self.enable_builtin_fs {
            Some(value) => serde_json::from_value::<bool>(value)
                .map_err(|_| ConfigReadError::Section)?,
            None => defaults.enable_builtin_fs,
        };
        let enable_bgtask = match self.enable_bgtask {
            Some(value) => serde_json::from_value::<bool>(value)
                .map_err(|_| ConfigReadError::Section)?,
            None => defaults.enable_bgtask,
        };
        let enable_dynamic_tool = match self.enable_dynamic_tool {
            Some(value) => serde_json::from_value::<bool>(value)
                .map_err(|_| ConfigReadError::Section)?,
            None => defaults.enable_dynamic_tool,
        };
        let disable_dynamic_tool_when_native_available =
            match self.disable_dynamic_tool_when_native_available {
                Some(value) => serde_json::from_value::<bool>(value)
                    .map_err(|_| ConfigReadError::Section)?,
                None => defaults.disable_dynamic_tool_when_native_available,
            };
        let enable_result_capture = match self.enable_result_capture {
            Some(value) => serde_json::from_value::<bool>(value)
                .map_err(|_| ConfigReadError::Section)?,
            None => defaults.enable_result_capture,
        };
        let enable_result_read = match self.enable_result_read {
            Some(value) => serde_json::from_value::<bool>(value)
                .map_err(|_| ConfigReadError::Section)?,
            None => defaults.enable_result_read,
        };
        let edit_mode = match self.edit_mode {
            Some(value) => parse_edit_mode(&value, context, EDIT_MODE_FIELD)
                .map_err(ConfigReadError::Config)?,
            None => defaults.edit_mode,
        };
        let edit_rules = match self.edit_rules {
            Some(value) => parse_edit_rules(&value, context, EDIT_RULES_FIELD)
                .map_err(ConfigReadError::Config)?,
            None => defaults.edit_rules,
        };
        let file_policy = match self.file_policy {
            Some(value) => parse_file_policy(&value, context, FILE_POLICY_FIELD)
                .map_err(ConfigReadError::Config)?,
            None => defaults.file_policy,
        };
        let virtual_files = match self.virtual_files {
            Some(value) => parse_virtual_files(&value, context, VIRTUAL_FILES_FIELD)
                .map_err(ConfigReadError::Config)?,
            None => defaults.virtual_files,
        };
        let enable_builtin_subagent_tool = match self.enable_builtin_subagent_tool {
            Some(value) => serde_json::from_value::<bool>(value)
                .map_err(|_| ConfigReadError::Section)?,
            None => defaults.enable_builtin_subagent_tool,
        };
        let enable_custom_subagent = match self.enable_custom_subagent {
            Some(value) => serde_json::from_value::<bool>(value)
                .map_err(|_| ConfigReadError::Section)?,
            None => defaults.enable_custom_subagent,
        };
        Ok(ToolRuntimeConfig {
            workspace_root,
            default_timeout_ms,
            bgtask_auto_after_ms,
            bgtask_wake_delay_ms,
            max_output_chars,
            default_read_chars,
            max_parallel_calls,
            enable_builtin_fs,
            enable_bgtask,
            enable_dynamic_tool,
            disable_dynamic_tool_when_native_available,
            enable_result_capture,
            enable_result_read,
            edit_mode,
            edit_rules,
            file_policy,
            virtual_files,
            enable_builtin_subagent_tool,
            enable_custom_subagent,
        })
    }
}

#[cfg(test)]
/// Owner-local raw-read failure: a malformed section or failed typed field resolution.
#[derive(Debug)]
pub(crate) enum ConfigReadError {
    /// The raw section could not be deserialized as the owner's raw shape.
    Section,
    /// A present raw field failed the declared resolver.
    Value(ConfigValueError),
    /// A present raw field failed owner validation with an actionable diagnostic.
    Config(ConfigDiagnostic),
}

#[cfg(test)]
impl fmt::Display for ConfigReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Section => {
                write!(formatter, "invalid '{NAMESPACE}' configuration section")
            }
            Self::Value(error) => write!(formatter, "{error}"),
            Self::Config(error) => write!(formatter, "{error}"),
        }
    }
}

#[cfg(test)]
impl From<ConfigReadError> for CoreError {
    fn from(error: ConfigReadError) -> Self {
        CoreError::Config(error.to_string())
    }
}

/// Reads and resolves one raw `"tool_runtime"` section.
///
/// Deserialization is the shape gate; only present raw path/numeric fields are typed-resolved,
/// and raw documents are never mutated.
#[cfg(test)]
pub(crate) fn read_section(
    section: &Value,
    context: &ConfigResolutionContext,
) -> Result<ToolRuntimeConfig, ConfigReadError> {
    let raw = RawToolRuntimeConfig::deserialize(section.clone())
        .map_err(|_| ConfigReadError::Section)?;
    raw.resolve(context)
}

/// Reads and resolves one snapshot's raw `"tool_runtime"` section, or defaults when absent.
#[cfg(test)]
pub(crate) fn read_snapshot(
    snapshot: &ConfigSnapshot,
    context: &ConfigResolutionContext,
) -> Result<ToolRuntimeConfig, ConfigReadError> {
    match snapshot.raw_section(NAMESPACE) {
        None => Ok(ToolRuntimeConfig::default()),
        Some(section) => read_section(section, context),
    }
}

/// Hot-reloadable tool runtime policy.
///
/// Spec: TOOL-API-02
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ToolRuntimeConfig {
    /// Effective workspace boundary for file tools and shell working directories.
    pub workspace_root: PathBuf,
    /// Maximum tool-call timeout in milliseconds (`>= 50`), also accepting duration strings.
    pub default_timeout_ms: u64,
    /// Raw integer-millisecond or strict `ms|s|m|h|d` input for moving long-running calls to
    /// background execution; this is a transfer threshold, not a hard execution deadline.
    pub bgtask_auto_after_ms: u64,
    /// Raw integer-millisecond or strict `ms|s|m|h|d` input for the owner wake debounce delay;
    /// this is not a hard execution deadline.
    pub bgtask_wake_delay_ms: u64,
    /// Maximum output per tool call in Unicode scalar values (`>= 256`).
    pub max_output_chars: usize,
    /// Default whole-file read character budget when no explicit selector is supplied (`0` disables only this default cap).
    pub default_read_chars: usize,
    /// Maximum number of tool calls executed concurrently within one batch (`>= 1`).
    pub max_parallel_calls: usize,
    /// Exposes the built-in `read`, `write`, and `edit` tools when true.
    pub enable_builtin_fs: bool,
    /// Allows moving long-running tool calls to background execution when true.
    pub enable_bgtask: bool,
    /// Exposes the `dynamic_tool` bridge for explicit overlay additions when true.
    pub enable_dynamic_tool: bool,
    /// Rejects `dynamic_tool` calls targeting a tool already injected natively into context when true.
    pub disable_dynamic_tool_when_native_available: bool,
    /// Captures oversized deliverable tool results as artifact references when true.
    pub enable_result_capture: bool,
    /// Allows reading captured artifact results through `artifact://` when true.
    pub enable_result_read: bool,
    /// Default `edit` grammar captured at `NewSession` when no `edit_rules` entry matches.
    pub edit_mode: EditMode,
    /// Ordered conjunctive rules overriding `edit_mode` per agent, role, or model at `NewSession`.
    pub edit_rules: Vec<EditRule>,
    /// Ordered first-match-wins file authorization rules for `read`, `write`, and `edit`.
    pub file_policy: Vec<FileRule>,
    /// Ordered first-match-wins virtual file authorization rules (`TOOL-API-06`).
    pub virtual_files: Vec<VirtualFileRule>,
    /// Exposes `spawn_subagent` and enables resuming builtin-launched children.
    pub enable_builtin_subagent_tool: bool,
    /// Exposes `spawn_custom_subagent` and enables resuming custom-launched children.
    pub enable_custom_subagent: bool,
}

impl Default for ToolRuntimeConfig {
    /// Built-in defaults used when the `"tool_runtime"` section is absent.
    ///
    /// Spec: TOOL-API-02
    fn default() -> Self {
        Self {
            workspace_root: PathBuf::from("."),
            default_timeout_ms: 1_800_000,
            bgtask_auto_after_ms: 120_000,
            bgtask_wake_delay_ms: 5_000,
            max_output_chars: 64 * 1024,
            default_read_chars: 8_000,
            max_parallel_calls: 8,
            enable_builtin_fs: true,
            enable_bgtask: true,
            enable_dynamic_tool: true,
            disable_dynamic_tool_when_native_available: true,
            enable_result_capture: true,
            enable_result_read: true,
            edit_mode: EditMode::Sloppy,
            edit_rules: Vec::new(),
            file_policy: Vec::new(),
            virtual_files: Vec::new(),
            enable_builtin_subagent_tool: true,
            enable_custom_subagent: false,
        }
    }
}

impl ToolRuntimeConfig {
    /// Rejects policy values that cannot be enforced safely.
    ///
    /// Spec: TOOL-API-02
    pub(crate) fn validate(&self) -> Result<(), ConfigDiagnostic> {
        if self.default_timeout_ms < 50 {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                DEFAULT_TIMEOUT_MS_FIELD,
                "range",
                "use a timeout of at least 50 milliseconds",
            ));
        }
        if self.max_output_chars < 256 {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                MAX_OUTPUT_CHARS_FIELD,
                "range",
                "use an output cap of at least 256 characters",
            ));
        }
        if self.max_parallel_calls < 1 {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                "max_parallel_calls",
                "range",
                "use an integer of at least 1",
            ));
        }
        if self.workspace_root.as_os_str().is_empty() {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                WORKSPACE_ROOT_FIELD,
                "invalid_value",
                "use a non-empty workspace path",
            ));
        }
        if self.workspace_root.as_os_str().as_encoded_bytes().contains(&0) {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                WORKSPACE_ROOT_FIELD,
                "invalid_value",
                "remove NUL characters from the workspace path",
            ));
        }
        for rule in &self.edit_rules {
            validate_edit_rule(rule)?;
        }
        for rule in &self.file_policy {
            validate_file_rule_path(&rule.path, FILE_POLICY_FIELD)?;
        }
        VirtualFilePolicy { rules: self.virtual_files.clone() }.validate().map_err(|_| {
            ConfigDiagnostic::new(
                NAMESPACE,
                VIRTUAL_FILES_FIELD,
                "invalid_value",
                "use valid virtual file rule paths with nonempty suffixes and unreserved schemes",
            )
        })?;
        Ok(())
    }

    /// Builds the trusted root policy; the root ancestry chain is always empty.
    ///
    /// The separate `[shell]` owner supplies the immutable shell policy snapshot.
    ///
    /// Spec: TOOL-API-01, TOOL-API-02, TOOL-API-03
    pub(crate) fn to_policy(&self, shell: &ShellConfig) -> WorkspacePolicy {
        WorkspacePolicy {
            ancestor_roots: Arc::<[PathBuf]>::from(Vec::new()),
            workspace_root: self.workspace_root.clone(),
            default_timeout_ms: self.default_timeout_ms,
            max_output_chars: self.max_output_chars,
            shell: shell.to_policy(),
            files: FilePolicy { rules: self.file_policy.clone() },
            virtual_files: VirtualFilePolicy { rules: self.virtual_files.clone() },
            base_directory: None,
        }
    }
}

/// Loads the active `"tool_runtime"` section, falling back to built-in defaults.
///
/// Spec: TOOL-API-01, TOOL-API-02
pub(crate) fn load(
    owner: &OwnerBindings,
    snapshot: Arc<ConfigSnapshot>,
) -> CoreResult<ToolRuntimeConfig> {
    owner.evaluate_snapshot(snapshot)
}

/// Reads the typed `tool_runtime` configuration for the caller's exact workspace projection at
/// the `NextUse` boundary.
///
/// Resolves `canonical_cwd` only from inherited trusted `SessionMeta.directory`, reads one detached
/// `SourcedConfigRead` from root `SourcedConfigReader`, evaluates `read.snapshot()` through the
/// owner's `DurationResolver`/`CountResolver` bindings, and validates. Any missing cwd, missing
/// reader, missing exact projection, evaluation error, or validation failure returns `None` so
/// callers keep their inherited global-only values; never writes root state or merges layers.
///
/// Spec: TOOL-API-02, TOOL-ACC-23, CQC-API-05
pub(crate) fn load_workspace_next_use(
    scope: &Scope,
    owner: &OwnerBindings,
) -> Option<ToolRuntimeConfig> {
    let meta = scope
        .get_inherited::<SessionMeta>(&keys::SESSION_META)
        .ok()
        .flatten()?;
    let canonical_cwd = meta.directory?;
    let reader: Arc<dyn SourcedConfigReader> =
        scope.service::<dyn SourcedConfigReader>()?;
    let read = reader.read(&ConfigScope::Workspace { canonical_cwd })?;
    let snapshot = Arc::clone(read.snapshot());
    let configuration = load(owner, snapshot).ok()?;
    configuration.validate().ok()?;
    Some(configuration)
}

/// Registers the atomic hot-reload validation gate for this extension's namespace.
///
/// Spec: TOOL-API-02, CTR-INV-04
pub(crate) fn register_validation(
    scope: &Scope,
    owner: OwnerBindings,
) -> CoreResult<()> {
    scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
            let owner = owner.clone();
            Box::pin(async move { validate_candidate(payload, &owner) })
        })
}

fn validate_candidate(
    payload: &mut ConfigValidationPayload,
    owner: &OwnerBindings,
) -> CoreResult<HookOutcome> {
    let graph = match owner.verify() {
        Ok(graph) => graph,
        Err(error) => {
            payload.rejection_reason = Some(error.diagnostic(NAMESPACE));
            return Ok(HookOutcome::ShortCircuit);
        }
    };
    let configuration = match owner.evaluate(&graph, Arc::clone(&payload.candidate)) {
        Ok(configuration) => configuration,
        Err(_) => {
            let diagnostic = owner.diagnose(&payload.candidate).err().unwrap_or_else(|| {
                ConfigDiagnostic::new(
                    NAMESPACE,
                    "",
                    "evaluation_failed",
                    "check the tool_runtime configuration bindings",
                )
            });
            payload.rejection_reason = Some(diagnostic);
            return Ok(HookOutcome::ShortCircuit);
        }
    };
    match configuration.validate() {
        Ok(()) => Ok(HookOutcome::Continue),
        Err(diagnostic) => {
            payload.rejection_reason = Some(diagnostic);
            Ok(HookOutcome::ShortCircuit)
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::ConfigValueErrorKind;
    use serde_json::json;

    fn context(home: Option<&str>) -> ConfigResolutionContext {
        ConfigResolutionContext::new(home.map(PathBuf::from))
    }

    fn section(overrides: Value) -> Value {
        let mut base = json!({
            "workspace_root": ".",
            "default_timeout_ms": 5_000,
            "bgtask_auto_after_ms": 120_000,
            "bgtask_wake_delay_ms": 5_000,
            "max_output_chars": 4_096,
            "max_parallel_calls": 4,
            "enable_builtin_fs": true,
            "enable_bgtask": true,
            "enable_dynamic_tool": true,
            "enable_result_capture": true,
            "enable_result_read": true,
            "edit_mode": "sloppy",
            "edit_rules": [],
            "file_policy": [],
            "virtual_files": [],
            "enable_builtin_subagent_tool": true,
            "enable_custom_subagent": false,
        });
        let object = base.as_object_mut().expect("base object");
        for (key, value) in overrides.as_object().expect("override object") {
            object.insert(key.clone(), value.clone());
        }
        base
    }

    fn resolve(overrides: Value, home: Option<&str>) -> Result<ToolRuntimeConfig, ConfigReadError> {
        read_section(&section(overrides), &context(home))
    }

    #[test]
    fn absent_section_keeps_the_literal_defaults() {
        let scope = Scope::new_root(ConfigDocument::new());
        let configuration =
            read_snapshot(&scope.config(), &context(None)).expect("defaults resolve");
        assert_eq!(configuration.workspace_root, PathBuf::from("."));
        assert_eq!(configuration.default_timeout_ms, 1_800_000);
        assert_eq!(configuration.bgtask_auto_after_ms, 120_000);
        assert_eq!(configuration.bgtask_wake_delay_ms, 5_000);
        assert_eq!(configuration.max_output_chars, 64 * 1024);
        assert_eq!(configuration.default_read_chars, 8_000);
        assert_eq!(configuration.max_parallel_calls, 8);
        assert!(configuration.enable_builtin_fs);
        assert!(configuration.enable_bgtask);
        assert!(configuration.enable_dynamic_tool);
        assert!(configuration.enable_result_capture);
        assert!(configuration.enable_result_read);
        assert_eq!(configuration.edit_mode, EditMode::Sloppy);
        assert!(configuration.edit_rules.is_empty());
        assert!(configuration.file_policy.is_empty());
        assert!(configuration.virtual_files.is_empty());
        assert!(!configuration.enable_custom_subagent);
        assert!(configuration.validate().is_ok());
    }

    #[test]
    fn bgtask_durations_convert_exactly_and_reject_invalid_inputs() {
        for field in ["bgtask_auto_after_ms", "bgtask_wake_delay_ms"] {
            for (raw, expected) in [
                (json!("1500ms"), 1_500u64),
                (json!("2s"), 2_000),
                (json!("1m"), 60_000),
                (json!("1h"), 3_600_000),
                (json!("1d"), 86_400_000),
                (json!(1_100), 1_100),
            ] {
                let mut overrides = serde_json::Map::new();
                overrides.insert(field.to_string(), raw.clone());
                let configuration =
                    resolve(Value::Object(overrides), None).expect("bgtask duration resolves");
                let actual = if field == "bgtask_auto_after_ms" {
                    configuration.bgtask_auto_after_ms
                } else {
                    configuration.bgtask_wake_delay_ms
                };
                assert_eq!(actual, expected, "{field} = {raw}");
            }
            for invalid in [
                json!(-1),
                json!(1.5),
                json!("1.5s"),
                json!("1 s"),
                json!("+1s"),
                json!("1e3ms"),
                json!("1ms2s"),
                json!("30"),
                json!("18446744073709551616ms"),
            ] {
                let mut overrides = serde_json::Map::new();
                overrides.insert(field.to_string(), invalid.clone());
                let error = resolve(Value::Object(overrides), None)
                    .expect_err("invalid bgtask duration rejects");
                assert!(
                    matches!(error, ConfigReadError::Value(_)),
                    "{field} = {invalid}"
                );
            }
            let mut overrides = serde_json::Map::new();
            overrides.insert(field.to_string(), json!("1w"));
            let error = resolve(Value::Object(overrides), None)
                .expect_err("unknown bgtask unit rejects");
            assert!(matches!(
                error,
                ConfigReadError::Value(error)
                    if error.kind() == ConfigValueErrorKind::UnsupportedUnit
            ));
        }
    }

    #[test]
    fn optional_capability_flags_default_true_and_resolve_independently() {
        for (field, value) in [
            ("enable_bgtask", false),
            ("enable_dynamic_tool", false),
            ("enable_result_capture", false),
            ("enable_result_read", false),
        ] {
            let mut overrides = serde_json::Map::new();
            overrides.insert(field.to_string(), json!(value));
            let configuration = resolve(Value::Object(overrides), None)
                .expect("explicit flag resolves");
            let values = [
                configuration.enable_bgtask,
                configuration.enable_dynamic_tool,
                configuration.enable_result_capture,
                configuration.enable_result_read,
            ];
            let expected = [
                field != "enable_bgtask",
                field != "enable_dynamic_tool",
                field != "enable_result_capture",
                field != "enable_result_read",
            ];
            assert_eq!(values, expected, "{field}");
        }
    }

    #[test]
    fn workspace_root_expands_a_leading_home_reference() {
        let configuration = resolve(json!({ "workspace_root": "~/project" }), Some("/home/user"))
            .expect("home resolves");
        assert_eq!(configuration.workspace_root, PathBuf::from("/home/user/project"));
    }

    #[test]
    fn other_workspace_spellings_stay_literal() {
        for spelling in ["~user/project", "relative/project", ".."] {
            let configuration = resolve(
                json!({ "workspace_root": spelling }),
                Some("/home/user"),
            )
            .expect("literal path resolves");
            assert_eq!(configuration.workspace_root, PathBuf::from(spelling));
        }
    }

    #[test]
    fn duration_strings_convert_exactly_to_milliseconds() {
        for (raw, expected) in [
            ("1500ms", 1_500),
            ("2s", 2_000),
            ("1m", 60_000),
            ("1h", 3_600_000),
            ("1d", 86_400_000),
        ] {
            let configuration = resolve(json!({ "default_timeout_ms": raw }), None)
                .expect("duration resolves");
            assert_eq!(configuration.default_timeout_ms, expected);
        }
        let integer = resolve(json!({ "default_timeout_ms": 1_100 }), None)
            .expect("integer form resolves");
        assert_eq!(integer.default_timeout_ms, 1_100);
    }

    #[test]
    fn count_strings_convert_exactly_to_scalars() {
        for (raw, expected) in [
            ("1k", 1_000usize),
            ("1.5K", 1_500),
            ("3m", 3_000_000),
        ] {
            let configuration = resolve(json!({ "max_output_chars": raw }), None)
                .expect("count resolves");
            assert_eq!(configuration.max_output_chars, expected);
        }
        let integer = resolve(json!({ "max_output_chars": 2_048 }), None)
            .expect("integer form resolves");
        assert_eq!(integer.max_output_chars, 2_048);
    }

    #[test]
    fn default_read_chars_resolves_counts_zero_and_rejects_invalid_values_free() {
        assert_eq!(ToolRuntimeConfig::default().default_read_chars, 8_000);
        assert_eq!(resolve(json!({}), None).expect("empty section").default_read_chars, 8_000);
        for (raw, expected) in [
            (json!(0), 0usize),
            (json!(8_000), 8_000),
            (json!(12_000), 12_000),
            (json!("8k"), 8_000),
            (json!("8K"), 8_000),
            (json!("1.5k"), 1_500),
            (json!("0k"), 0),
        ] {
            let configuration = resolve(json!({ "default_read_chars": raw }), None)
                .expect("valid default_read_chars resolves");
            assert_eq!(configuration.default_read_chars, expected, "{raw}");
            assert!(configuration.validate().is_ok());
        }

        for (raw, code) in [
            (json!(-1), "invalid_value"),
            (json!(null), "invalid_type"),
            (json!(true), "invalid_type"),
            (json!(1.5), "invalid_value"),
            (json!("8KiB"), "unsupported_unit"),
            (json!("8000"), "invalid_syntax"),
            (json!(" 8k"), "invalid_syntax"),
            (json!("+8k"), "invalid_syntax"),
            (json!("-1k"), "invalid_syntax"),
            (json!("1e3k"), "invalid_syntax"),
            (json!("0.0001k"), "inexact_conversion"),
            (json!("18446744073709551616k"), "overflow"),
        ] {
            let error = resolve(json!({ "default_read_chars": raw }), None)
                .expect_err("invalid default_read_chars rejects");
            let ConfigReadError::Value(error) = error else {
                panic!("expected value error for {raw}");
            };
            assert_eq!(error.kind().code(), code, "{raw}");
            assert_eq!(error.field(), "default_read_chars");
            assert!(!error.to_string().contains("18446744073709551616"));
        }
        assert!(read_section(
            &json!({ "default_read_bytes": 8_000 }),
            &context(None),
        )
        .is_err());
    }

    #[test]
    fn invalid_duration_syntax_and_units_are_rejected() {
        for raw in ["1.5s", "1 s", "1000", "+1s", "1e3ms", "1ms2s"] {
            let error = resolve(json!({ "default_timeout_ms": raw }), None)
                .expect_err("invalid syntax rejects");
            assert!(matches!(error, ConfigReadError::Value(_)), "{raw}");
        }
        let error = resolve(json!({ "default_timeout_ms": "1w" }), None)
            .expect_err("unknown unit rejects");
        assert!(matches!(
            error,
            ConfigReadError::Value(error)
                if error.kind() == ConfigValueErrorKind::UnsupportedUnit
        ));
    }

    #[test]
    fn invalid_count_syntax_and_units_are_rejected() {
        for raw in ["1.5KiB", "1 KiB", "1024", "+1KB", "1e3KB", "1B2KB", "1B"] {
            let error = resolve(json!({ "max_output_chars": raw }), None)
                .expect_err("invalid syntax rejects");
            assert!(matches!(error, ConfigReadError::Value(_)), "{raw}");
        }
        let error = resolve(json!({ "max_output_chars": "1kib" }), None)
            .expect_err("unknown unit rejects");
        assert!(matches!(
            error,
            ConfigReadError::Value(error)
                if error.kind() == ConfigValueErrorKind::UnsupportedUnit
        ));
        let error = resolve(
            json!({ "max_output_chars": "18446744073709551616k" }),
            None,
        )
        .expect_err("overflow rejects");
        assert!(matches!(
            error,
            ConfigReadError::Value(error)
                if error.kind() == ConfigValueErrorKind::Overflow
        ));
    }

    #[test]
    fn legacy_output_key_is_rejected() {
        assert!(resolve(json!({ "max_output_bytes": 256 }), None).is_err());
        let error = resolve(json!({ "max_output_chars": "0.0001k" }), None)
            .expect_err("fractional scalar count rejects");
        assert!(matches!(
            error,
            ConfigReadError::Value(error)
                if error.kind() == ConfigValueErrorKind::InexactConversion
        ));
    }

    #[test]
    fn converted_values_keep_the_existing_bounds() {
        let configuration =
            resolve(json!({ "default_timeout_ms": "49ms" }), None).expect("conversion succeeds");
        let error = configuration
            .validate()
            .expect_err("timeout below minimum rejects");
        assert_eq!(error.owner(), NAMESPACE);
        assert_eq!(error.field(), "default_timeout_ms");
        assert_eq!(error.code(), "range");
        assert!(!error.guidance().is_empty());

        let configuration =
            resolve(json!({ "max_output_chars": 255 }), None).expect("conversion succeeds");
        let error = configuration
            .validate()
            .expect_err("output cap below minimum rejects");
        assert_eq!(error.owner(), NAMESPACE);
        assert_eq!(error.field(), "max_output_chars");
        assert_eq!(error.code(), "range");
        assert!(!error.guidance().is_empty());
    }

    #[tokio::test]
    async fn hook_reports_independently_actionable_diagnostics_for_partial_sections() {
        let hook_scope = Scope::new_root(ConfigDocument::new());
        let owner = crate::bindings::register(&hook_scope, &context(Some("/home/user")))
            .expect("owner bindings register");

        let invalid_cases = [
            (json!({ "default_timeout_ms": "1.5s" }), "default_timeout_ms", "invalid_syntax"),
            (json!({ "bgtask_wake_delay_ms": "1w" }), "bgtask_wake_delay_ms", "unsupported_unit"),
            (json!({ "max_output_chars": "not-a-size" }), "max_output_chars", "invalid_syntax"),
            (json!({ "default_read_chars": -1 }), "default_read_chars", "invalid_value"),
            (json!({ "default_read_chars": null }), "default_read_chars", "invalid_type"),
            (json!({ "default_read_chars": "8KiB" }), "default_read_chars", "unsupported_unit"),
            (json!({ "default_read_chars": "8000" }), "default_read_chars", "invalid_syntax"),
            (json!({ "enable_builtin_fs": "true" }), "enable_builtin_fs", "invalid_type"),
            (json!({ "enable_bgtask": "true" }), "enable_bgtask", "invalid_type"),
            (json!({ "enable_dynamic_tool": 1 }), "enable_dynamic_tool", "invalid_type"),
            (json!({ "enable_result_capture": null }), "enable_result_capture", "invalid_type"),
            (json!({ "enable_result_read": [] }), "enable_result_read", "invalid_type"),
            (json!({ "max_parallel_calls": 1.5 }), "max_parallel_calls", "invalid_type"),
            (json!({ "default_timeout_ms": 49 }), "default_timeout_ms", "range"),
            (json!({ "max_parallel_calls": 0 }), "max_parallel_calls", "range"),
            (json!({ "workspace_root": "" }), "workspace_root", "invalid_value"),
            (json!({ "edit_mode": "fuzzy" }), "edit_mode", "invalid_value"),
            (json!({ "edit_mode": 1 }), "edit_mode", "invalid_type"),
            (json!({ "edit_mode": null }), "edit_mode", "invalid_type"),
            (json!({ "edit_rules": {} }), "edit_rules", "invalid_type"),
            (json!({ "edit_rules": [1] }), "edit_rules", "invalid_type"),
            (json!({ "edit_rules": [{}] }), "edit_rules", "invalid_value"),
            (json!({ "edit_rules": [{ "mode": "fuzzy" }] }), "edit_rules", "invalid_value"),
            (json!({ "edit_rules": [{ "mode": 1 }] }), "edit_rules", "invalid_type"),
            (
                json!({ "edit_rules": [{ "mode": "sloppy", "agent": "other" }] }),
                "edit_rules",
                "invalid_value",
            ),
            (
                json!({ "edit_rules": [{ "mode": "sloppy", "agent": "*" }] }),
                "edit_rules",
                "invalid_value",
            ),
            (
                json!({ "edit_rules": [{ "mode": "sloppy", "agent": "" }] }),
                "edit_rules",
                "invalid_value",
            ),
            (
                json!({ "edit_rules": [{ "mode": "sloppy", "agent": null }] }),
                "edit_rules",
                "invalid_type",
            ),
            (
                json!({ "edit_rules": [{ "mode": "sloppy", "role": "" }] }),
                "edit_rules",
                "invalid_value",
            ),
            (
                json!({ "edit_rules": [{ "mode": "sloppy", "role": 1 }] }),
                "edit_rules",
                "invalid_type",
            ),
            (
                json!({ "edit_rules": [{ "mode": "sloppy", "thinking_level": "auto" }] }),
                "edit_rules",
                "invalid_value",
            ),
            (
                json!({ "edit_rules": [{ "mode": "sloppy", "extra": 1 }] }),
                "edit_rules",
                "unknown_field",
            ),
            (json!({ "file_policy": {} }), "file_policy", "invalid_type"),
            (json!({ "file_policy": [1] }), "file_policy", "invalid_type"),
            (
                json!({ "file_policy": [{ "path": "", "action": "allow" }] }),
                "file_policy",
                "invalid_value",
            ),
            (
                json!({ "file_policy": [{ "path": "a", "action": "permit" }] }),
                "file_policy",
                "invalid_value",
            ),
            (
                json!({ "file_policy": [{ "path": "a", "action": "allow", "extra": 1 }] }),
                "file_policy",
                "unknown_field",
            ),
            (json!({ "unexpected": true }), "", "unknown_field"),
            (json!(null), "", "invalid_type"),
        ];
        for (section_value, field, code) in invalid_cases {
            let current = Scope::new_root(ConfigDocument::new()).config();
            let mut document = ConfigDocument::new();
            document.insert(NAMESPACE.to_string(), section_value);
            let candidate = Scope::new_root(document).config();
            let mut payload = ConfigValidationPayload {
                current,
                candidate,
                changed_sections: vec![NAMESPACE.to_string()],
                rejection_reason: None,
            };
            let outcome = validate_candidate(&mut payload, &owner)
                .expect("hook must not return an arbitrary error");
            assert_eq!(outcome, HookOutcome::ShortCircuit);
            let diagnostic = payload.rejection_reason.expect("rejection diagnostic");
            assert_eq!(diagnostic.owner(), NAMESPACE);
            assert_eq!(diagnostic.field(), field);
            assert_eq!(diagnostic.code(), code);
            assert!(!diagnostic.guidance().is_empty());
        }

        let current = Scope::new_root(ConfigDocument::new()).config();
        let mut document = ConfigDocument::new();
        document.insert(
            NAMESPACE.to_string(),
            json!({ "bgtask_auto_after_ms": "2s", "enable_builtin_fs": false }),
        );
        let candidate = Scope::new_root(document).config();
        let mut payload = ConfigValidationPayload {
            current,
            candidate,
            changed_sections: vec![NAMESPACE.to_string()],
            rejection_reason: None,
        };
        assert_eq!(
            validate_candidate(&mut payload, &owner)
                .expect("hook must not return an arbitrary error"),
            HookOutcome::Continue
        );
    }

    #[test]
    fn missing_home_rejects_a_home_reference_only() {
        let error = resolve(json!({ "workspace_root": "~/project" }), None)
            .expect_err("missing home rejects");
        assert!(matches!(
            error,
            ConfigReadError::Value(error)
                if error.kind() == ConfigValueErrorKind::MissingHome
        ));
        assert!(resolve(json!({ "workspace_root": "/abs/project" }), None).is_ok());
    }

    #[test]
    fn resolved_workspace_still_obeys_empty_and_nul_boundaries() {
        for spelling in ["", "a\u{0}b"] {
            let configuration = resolve(
                json!({ "workspace_root": spelling }),
                Some("/home/user"),
            )
            .expect("resolution itself succeeds");
            assert!(configuration.validate().is_err(), "{spelling:?}");
        }
    }

    #[test]
    fn partial_sections_fill_defaults_and_unknown_keys_reject() {
        let defaults = read_section(&json!({}), &context(Some("/home/user")))
            .expect("empty section fills defaults");
        assert_eq!(defaults.workspace_root, PathBuf::from("."));
        assert_eq!(defaults.default_timeout_ms, 1_800_000);
        assert_eq!(defaults.bgtask_auto_after_ms, 120_000);
        assert_eq!(defaults.bgtask_wake_delay_ms, 5_000);
        assert_eq!(defaults.max_output_chars, 64 * 1024);
        assert_eq!(defaults.default_read_chars, 8_000);
        assert_eq!(defaults.max_parallel_calls, 8);
        assert!(defaults.enable_builtin_fs);
        assert!(defaults.enable_bgtask);
        assert!(defaults.enable_dynamic_tool);
        assert!(defaults.enable_result_capture);
        assert!(defaults.enable_result_read);
        assert_eq!(defaults.edit_mode, EditMode::Sloppy);
        assert!(defaults.edit_rules.is_empty());
        assert!(defaults.file_policy.is_empty());
        assert!(defaults.virtual_files.is_empty());
        assert!(defaults.enable_builtin_subagent_tool);
        assert!(!defaults.enable_custom_subagent);

        let partial = read_section(
            &json!({
                "bgtask_auto_after_ms": "2s",
                "enable_builtin_fs": false,
            }),
            &context(None),
        )
        .expect("partial section fills omitted fields");
        assert_eq!(partial.bgtask_auto_after_ms, 2_000);
        assert_eq!(partial.bgtask_wake_delay_ms, 5_000);
        assert_eq!(partial.default_timeout_ms, 1_800_000);
        assert_eq!(partial.workspace_root, PathBuf::from("."));
        assert!(!partial.enable_builtin_fs);
        assert!(partial.enable_bgtask);
        assert!(partial.enable_dynamic_tool);
        assert!(partial.enable_result_capture);
        assert!(partial.enable_result_read);
        assert_eq!(partial.edit_mode, EditMode::Sloppy);
        assert!(partial.edit_rules.is_empty());
        assert!(partial.file_policy.is_empty());
        assert!(partial.virtual_files.is_empty());
        assert!(partial.enable_builtin_subagent_tool);

        for unknown in [
            json!({ "unexpected": 1 }),
            json!({ "enable_builtin_fs": false, "unexpected": 1 }),
        ] {
            assert!(matches!(
                read_section(&unknown, &context(None)),
                Err(ConfigReadError::Section)
            ));
        }
        assert!(matches!(
            read_section(&Value::Null, &context(None)),
            Err(ConfigReadError::Section)
        ));

        let parsed: ToolRuntimeConfig = serde_json::from_value(
            json!({ "bgtask_wake_delay_ms": 750 }),
        )
        .expect("typed partial deserialization fills defaults");
        assert_eq!(parsed.workspace_root, PathBuf::from("."));
        assert_eq!(parsed.default_timeout_ms, 1_800_000);
        assert_eq!(parsed.bgtask_auto_after_ms, 120_000);
        assert_eq!(parsed.bgtask_wake_delay_ms, 750);
        assert!(serde_json::from_value::<ToolRuntimeConfig>(json!({ "unexpected": 1 })).is_err());

        let parsed: ToolRuntimeConfig = serde_json::from_value(json!({
            "edit_mode": "apply_patch",
            "edit_rules": [{ "mode": "replace", "agent": "main", "model": "m*" }],
            "file_policy": [{ "path": "src", "operation": "edit", "recursive": true, "action": "allow" }]
        }))
        .expect("typed edit fields deserialize");
        assert_eq!(parsed.edit_mode, EditMode::ApplyPatch);
        assert_eq!(parsed.edit_rules.len(), 1);
        assert_eq!(parsed.edit_rules[0].mode, EditMode::Replace);
        assert_eq!(parsed.edit_rules[0].agent.as_deref(), Some("main"));
        assert_eq!(parsed.edit_rules[0].model.as_deref(), Some("m*"));
        assert_eq!(parsed.file_policy.len(), 1);
        assert_eq!(parsed.file_policy[0].path, PathBuf::from("src"));
        assert!(parsed.validate().is_ok());
        assert!(serde_json::from_value::<ToolRuntimeConfig>(json!({
            "edit_rules": [{ "mode": "sloppy", "agent": "other" }]
        }))
        .is_err());
    }

    #[test]
    fn edit_mode_accepts_only_the_five_exact_spellings() {
        for spelling in [
            ("replace", EditMode::Replace),
            ("patch", EditMode::Patch),
            ("apply_patch", EditMode::ApplyPatch),
            ("hashline", EditMode::Hashline),
            ("sloppy", EditMode::Sloppy),
        ] {
            let configuration = resolve(json!({ "edit_mode": spelling.0 }), None)
                .expect("edit mode parses");
            assert_eq!(configuration.edit_mode, spelling.1);
            assert_eq!(spelling.1.as_str(), spelling.0);
        }
        for invalid in ["Replace", "replace_all", "apply-patch", "fuzzy", "", "sloppy "] {
            let error = resolve(json!({ "edit_mode": invalid }), None)
                .expect_err("invalid edit mode rejects");
            assert!(matches!(error, ConfigReadError::Config(diagnostic)
                if diagnostic.owner() == NAMESPACE
                    && diagnostic.field() == "edit_mode"
                    && diagnostic.code() == "invalid_value"));
        }
    }

    #[test]
    fn file_policy_parses_ordered_rules_and_rejects_invalid_rules() {
        use rcode_protocol::{FileAction, FileOperation};

        let configuration = resolve(
            json!({
                "file_policy": [
                    { "path": "src/lib.rs", "operation": "read", "action": "allow" },
                    { "path": "/abs/data", "recursive": true, "action": "deny" },
                    { "path": "scratch", "operation": "write", "action": "ask" },
                    { "path": "edits", "operation": "edit", "recursive": false, "action": "deny" }
                ]
            }),
            None,
        )
        .expect("file policy parses");
        assert_eq!(configuration.file_policy.len(), 4);
        assert_eq!(configuration.file_policy[0].path, PathBuf::from("src/lib.rs"));
        assert_eq!(configuration.file_policy[0].operation, Some(FileOperation::Read));
        assert!(!configuration.file_policy[0].recursive);
        assert_eq!(configuration.file_policy[0].action, FileAction::Allow);
        assert_eq!(configuration.file_policy[1].path, PathBuf::from("/abs/data"));
        assert_eq!(configuration.file_policy[1].operation, None);
        assert!(configuration.file_policy[1].recursive);
        assert_eq!(configuration.file_policy[1].action, FileAction::Deny);
        assert_eq!(configuration.file_policy[2].operation, Some(FileOperation::Write));
        assert_eq!(configuration.file_policy[2].action, FileAction::Ask);
        assert_eq!(configuration.file_policy[3].operation, Some(FileOperation::Edit));
        assert_eq!(configuration.file_policy[3].action, FileAction::Deny);
        assert!(configuration.validate().is_ok());

        let literal = resolve(
            json!({ "file_policy": [{ "path": "~/keep", "action": "allow" }] }),
            Some("/home/user"),
        )
        .expect("file policy path resolves literally");
        assert_eq!(literal.file_policy[0].path, PathBuf::from("~/keep"));

        let cases = [
            (json!({ "file_policy": "src" }), "invalid_type"),
            (json!({ "file_policy": [null] }), "invalid_type"),
            (json!({ "file_policy": [{ "action": "allow" }] }), "invalid_value"),
            (json!({ "file_policy": [{ "path": "src" }] }), "invalid_value"),
            (json!({ "file_policy": [{ "path": "", "action": "allow" }] }), "invalid_value"),
            (json!({ "file_policy": [{ "path": "a\u{0}b", "action": "allow" }] }), "invalid_value"),
            (json!({ "file_policy": [{ "path": 1, "action": "allow" }] }), "invalid_type"),
            (json!({ "file_policy": [{ "path": "src", "operation": "rename", "action": "allow" }] }), "invalid_value"),
            (json!({ "file_policy": [{ "path": "src", "operation": null, "action": "allow" }] }), "invalid_type"),
            (json!({ "file_policy": [{ "path": "src", "recursive": "yes", "action": "allow" }] }), "invalid_type"),
            (json!({ "file_policy": [{ "path": "src", "recursive": null, "action": "allow" }] }), "invalid_type"),
            (json!({ "file_policy": [{ "path": "src", "action": "permit" }] }), "invalid_value"),
            (json!({ "file_policy": [{ "path": "src", "action": "allow", "unknown": true }] }), "unknown_field"),
        ];
        for (overrides, code) in cases {
            let error = resolve(overrides.clone(), None).expect_err("invalid file policy rejects");
            assert!(
                matches!(
                    &error,
                    ConfigReadError::Config(diagnostic)
                        if diagnostic.owner() == NAMESPACE
                            && diagnostic.field() == "file_policy"
                            && diagnostic.code() == code
                ),
                "{overrides} -> expected {code}, got {error}"
            );
        }
    }

    #[test]
    fn virtual_files_parse_match_text_and_reject_invalid_rules() {
        use rcode_protocol::{FileAction, FileOperation};

        let configuration = resolve(
            json!({
                "virtual_files": [
                    {
                        "path": "config://global/values/tool_runtime.*",
                        "operation": "write",
                        "action": "allow"
                    },
                    { "path": "config://*", "action": "deny" },
                    {
                        "path": "config://global/values/tool_runtime.\\*",
                        "operation": "edit",
                        "action": "ask"
                    },
                    { "path": "config://global/values/*/key", "action": "allow" }
                ]
            }),
            None,
        )
        .expect("virtual file rules parse");
        assert_eq!(configuration.virtual_files.len(), 4);
        assert_eq!(
            configuration.virtual_files[0].path,
            "config://global/values/tool_runtime.*"
        );
        assert_eq!(
            configuration.virtual_files[0].operation,
            Some(FileOperation::Write)
        );
        assert_eq!(configuration.virtual_files[0].action, FileAction::Allow);
        assert_eq!(configuration.virtual_files[1].path, "config://*");
        assert_eq!(configuration.virtual_files[1].operation, None);
        assert_eq!(configuration.virtual_files[1].action, FileAction::Deny);
        assert_eq!(
            configuration.virtual_files[2].path,
            "config://global/values/tool_runtime.\\*"
        );
        assert_eq!(
            configuration.virtual_files[2].operation,
            Some(FileOperation::Edit)
        );
        assert_eq!(configuration.virtual_files[2].action, FileAction::Ask);
        assert_eq!(
            configuration.virtual_files[3].path,
            "config://global/values/*/key"
        );
        assert_eq!(configuration.virtual_files[3].operation, None);
        assert_eq!(configuration.virtual_files[3].action, FileAction::Allow);
        assert!(configuration.validate().is_ok());

        let cases = [
            (json!({ "virtual_files": null }), "invalid_value"),
            (json!({ "virtual_files": "config://x" }), "invalid_value"),
            (json!({ "virtual_files": [null] }), "invalid_value"),
            (
                json!({ "virtual_files": [{ "path": "config://x" }] }),
                "invalid_value",
            ),
            (
                json!({
                    "virtual_files": [{
                        "path": "config://x",
                        "action": "allow",
                        "unknown": true
                    }]
                }),
                "invalid_value",
            ),
            (
                json!({ "virtual_files": [{ "path": "https://x", "action": "allow" }] }),
                "invalid_value",
            ),
            (
                json!({ "virtual_files": [{ "path": "config://", "action": "allow" }] }),
                "invalid_value",
            ),
            (
                json!({
                    "virtual_files": [{
                        "path": "config://x",
                        "operation": "rename",
                        "action": "allow"
                    }]
                }),
                "invalid_value",
            ),
            (
                json!({ "virtual_files": [{ "path": "config://x", "action": "permit" }] }),
                "invalid_value",
            ),
            (
                json!({ "virtual_files": [{ "path": 7, "action": "allow" }] }),
                "invalid_value",
            ),
            (
                json!({ "virtual_files": [{ "path": "config://x", "action": null }] }),
                "invalid_value",
            ),
        ];
        for (overrides, code) in cases {
            let error =
                resolve(overrides.clone(), None).expect_err("invalid virtual rules reject");
            assert!(
                matches!(
                    &error,
                    ConfigReadError::Config(diagnostic)
                        if diagnostic.owner() == NAMESPACE
                            && diagnostic.field() == VIRTUAL_FILES_FIELD
                            && diagnostic.code() == code
                ),
                "{overrides} -> expected {code}, got {error}"
            );
        }
    }

    #[test]
    fn edit_rules_parse_ordered_selectors_and_reject_invalid_forms() {
        let parsed = parse_edit_rules(
            &json!([
                {
                    "mode": "replace",
                    "agent": "main",
                    "role": "review*",
                    "provider": "mock",
                    "model": "gpt-*",
                    "thinking_level": "default"
                },
                { "mode": "hashline", "thinking_level": "none" },
                { "mode": "sloppy", "thinking_level": "high*" }
            ]),
            &context(None),
            EDIT_RULES_FIELD,
        )
        .expect("valid edit rules parse");
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].mode, EditMode::Replace);
        assert_eq!(parsed[0].agent.as_deref(), Some("main"));
        assert_eq!(parsed[0].role.as_deref(), Some("review*"));
        assert_eq!(parsed[0].provider.as_deref(), Some("mock"));
        assert_eq!(parsed[0].model.as_deref(), Some("gpt-*"));
        assert_eq!(parsed[0].thinking_level.as_deref(), Some("default"));
        assert_eq!(parsed[1].thinking_level.as_deref(), Some("none"));

        for invalid in [
            json!([{ "mode": "sloppy", "thinking_level": "auto" }]),
            json!([{ "mode": "sloppy", "thinking_level": "" }]),
            json!([{ "mode": "sloppy", "role": "" }]),
            json!([{ "mode": "sloppy", "provider": null }]),
            json!([{ "mode": "sloppy", "model": 7 }]),
            json!([{ "mode": "sloppy", "agent": "Main" }]),
            json!([{ "mode": "sloppy", "agent": "main*" }]),
            json!([{ "mode": "sloppy", "unknown": true }]),
            json!([{ "mode": "fuzzy" }]),
            json!([{ "agent": "main" }]),
        ] {
            let error = parse_edit_rules(&invalid, &context(None), EDIT_RULES_FIELD)
                .expect_err("invalid edit rules reject");
            assert_eq!(error.owner(), NAMESPACE);
            assert_eq!(error.field(), EDIT_RULES_FIELD);
            assert!(!error.guidance().is_empty());
        }
    }

    #[test]
    fn wildcard_matching_is_case_sensitive_whole_string_with_multiple_stars() {
        assert!(wildcard_matches("*", ""));
        assert!(wildcard_matches("*", "anything"));
        assert!(wildcard_matches("", ""));
        assert!(!wildcard_matches("", "nonempty"));
        assert!(wildcard_matches("a*b*c", "abc"));
        assert!(wildcard_matches("a*b*c", "abbbccc"));
        assert!(!wildcard_matches("a*b*c", "abbb"));
        assert!(wildcard_matches("review*", "reviewer"));
        assert!(!wildcard_matches("Review*", "reviewer"));
        assert!(!wildcard_matches("rev", "review"));
        assert!(wildcard_matches("m?", "m?"));
        assert!(!wildcard_matches("m?", "mx"));
        assert!(wildcard_matches("é*", "éé"));
        assert!(wildcard_matches("a*é", "a---é"));
        assert!(!wildcard_matches("é", "e"));
    }

    #[test]
    fn edit_rule_matching_is_ordered_conjunctive_and_requires_present_attributes() {
        let attributes = EditRuleAttributes {
            agent: Some("subagent"),
            role: Some("reviewer".to_string()),
            provider: Some("mock".to_string()),
            model: Some("gpt-4o".to_string()),
            thinking_level: Some("high".to_string()),
        };
        let matching = EditRule {
            mode: EditMode::Replace,
            agent: Some("subagent".to_string()),
            role: Some("review*".to_string()),
            provider: Some("mock".to_string()),
            model: Some("gpt-*".to_string()),
            thinking_level: Some("high".to_string()),
        };
        let fallback = EditRule {
            mode: EditMode::Patch,
            agent: Some("subagent".to_string()),
            role: None,
            provider: None,
            model: None,
            thinking_level: None,
        };
        let catch_all = EditRule {
            mode: EditMode::Hashline,
            agent: None,
            role: None,
            provider: None,
            model: None,
            thinking_level: None,
        };
        assert_eq!(
            select_edit_mode(
                &[matching.clone(), fallback.clone(), catch_all.clone()],
                &attributes,
                EditMode::Sloppy
            ),
            EditMode::Replace
        );

        let mut wrong_level = matching.clone();
        wrong_level.thinking_level = Some("none".to_string());
        assert_eq!(
            select_edit_mode(
                &[wrong_level, fallback.clone(), catch_all.clone()],
                &attributes,
                EditMode::Sloppy
            ),
            EditMode::Patch
        );

        let mut wrong_agent = fallback.clone();
        wrong_agent.agent = Some("main".to_string());
        assert_eq!(
            select_edit_mode(&[wrong_agent], &attributes, EditMode::Hashline),
            EditMode::Hashline
        );

        let empty = EditRuleAttributes {
            agent: None,
            role: None,
            provider: None,
            model: None,
            thinking_level: None,
        };
        let provider_only = EditRule {
            mode: EditMode::Replace,
            agent: None,
            role: None,
            provider: Some("*".to_string()),
            model: None,
            thinking_level: None,
        };
        assert_eq!(
            select_edit_mode(
                &[provider_only, catch_all.clone()],
                &empty,
                EditMode::Sloppy
            ),
            EditMode::Hashline,
            "missing attributes never satisfy a selector"
        );
        assert_eq!(
            select_edit_mode(&[catch_all], &empty, EditMode::Sloppy),
            EditMode::Hashline,
            "omitted selectors impose no constraint"
        );
    }

    #[test]
    fn thinking_tokens_use_default_for_unspecified_levels() {
        let attributes = EditRuleAttributes {
            agent: Some("main"),
            role: None,
            provider: Some("mock".to_string()),
            model: Some("gpt-4o".to_string()),
            thinking_level: canonical_thinking_token(None),
        };
        assert_eq!(attributes.thinking_level.as_deref(), Some("default"));
        let default_rule = EditRule {
            mode: EditMode::Replace,
            agent: None,
            role: None,
            provider: None,
            model: None,
            thinking_level: Some("default".to_string()),
        };
        let none_rule = EditRule {
            mode: EditMode::Patch,
            thinking_level: Some("none".to_string()),
            ..default_rule.clone()
        };
        assert_eq!(
            select_edit_mode(
                &[default_rule.clone(), none_rule.clone()],
                &attributes,
                EditMode::Sloppy
            ),
            EditMode::Replace
        );

        let attributes_none = EditRuleAttributes {
            thinking_level: canonical_thinking_token(Some(&ThinkingLevel::None)),
            ..attributes
        };
        assert_eq!(attributes_none.thinking_level.as_deref(), Some("none"));
        assert_eq!(
            select_edit_mode(
                &[default_rule, none_rule],
                &attributes_none,
                EditMode::Sloppy
            ),
            EditMode::Patch
        );
    }

    #[test]
    fn effective_edit_mode_uses_session_snapshot_attributes_and_first_match() {
        use rcode_protocol::{AgentId, ContextMode, SessionId};

        fn context_state(
            parent_agent_id: Option<AgentId>,
            depth: u32,
            role: Option<&str>,
        ) -> AgentContextState {
            AgentContextState {
                session_id: SessionId::new("s1"),
                agent_id: AgentId::new("agent-x"),
                parent_agent_id,
                depth,
                context_mode: ContextMode::Isolated,
                allowed_tools: None,
                role: role.map(str::to_string),
            }
        }
        fn model(thinking_level: Option<ThinkingLevel>) -> ModelSpec {
            ModelSpec {
                provider: "mock".to_string(),
                model: "gpt-4o".to_string(),
                thinking_level,
            }
        }
        let settings = json!({
            "tool_runtime.edit_mode": "patch",
            "tool_runtime.edit_rules": [
                {
                    "mode": "replace",
                    "agent": "subagent",
                    "role": "review*",
                    "provider": "mock",
                    "model": "gpt-*",
                    "thinking_level": "high"
                },
                {
                    "mode": "hashline",
                    "agent": "main",
                    "provider": "mock",
                    "model": "gpt-4o",
                    "thinking_level": "default"
                }
            ]
        });

        let main_scope = session_scope(
            settings.clone(),
            Some(context_state(None, 0, None)),
            Some(model(None)),
        );
        assert_eq!(
            effective_edit_mode(&main_scope, EditMode::Sloppy),
            EditMode::Hashline
        );

        let subagent_scope = session_scope(
            settings.clone(),
            Some(context_state(Some(AgentId::new("parent")), 1, Some("reviewer"))),
            Some(model(Some(ThinkingLevel::High))),
        );
        assert_eq!(
            effective_edit_mode(&subagent_scope, EditMode::Sloppy),
            EditMode::Replace
        );

        let unmatched_subagent = session_scope(
            settings.clone(),
            Some(context_state(Some(AgentId::new("parent")), 1, Some("other"))),
            Some(model(Some(ThinkingLevel::High))),
        );
        assert_eq!(
            effective_edit_mode(&unmatched_subagent, EditMode::Sloppy),
            EditMode::Patch,
            "session captured default applies when no rule matches"
        );

        let unbound = Scope::new_root(ConfigDocument::new());
        assert_eq!(
            effective_edit_mode(&unbound, EditMode::ApplyPatch),
            EditMode::ApplyPatch,
            "unbound invocation uses the supplied owner default and no session rules"
        );

        let session_default_only = session_scope(
            json!({ "tool_runtime.edit_mode": "hashline" }),
            Some(context_state(None, 0, None)),
            None,
        );
        assert_eq!(
            effective_edit_mode(&session_default_only, EditMode::Sloppy),
            EditMode::Hashline
        );

        let rule_without_model = session_scope(
            json!({
                "tool_runtime.edit_mode": "patch",
                "tool_runtime.edit_rules": [
                    { "mode": "replace", "provider": "mock" }
                ]
            }),
            Some(context_state(None, 0, None)),
            None,
        );
        assert_eq!(
            effective_edit_mode(&rule_without_model, EditMode::Sloppy),
            EditMode::Patch,
            "a missing primary model attribute never satisfies a selector"
        );

        let malformed_settings = session_scope(
            json!({
                "tool_runtime.edit_mode": 7,
                "tool_runtime.edit_rules": [{ "mode": "replace", "agent": "other" }]
            }),
            Some(context_state(None, 0, None)),
            Some(model(None)),
        );
        assert_eq!(
            effective_edit_mode(&malformed_settings, EditMode::ApplyPatch),
            EditMode::ApplyPatch,
            "malformed stored session settings fall back to the supplied owner default"
        );
    }

    fn session_scope(
        settings: Value,
        context: Option<AgentContextState>,
        primary: Option<ModelSpec>,
    ) -> Scope {
        let scope = Scope::new_root(ConfigDocument::new());
        let mut extra = serde_json::Map::new();
        extra.insert(session_metadata_keys::SESSION_SETTINGS.to_string(), settings);
        scope.set_local(
            &keys::SESSION_META,
            SessionMeta {
                session_id: rcode_protocol::SessionId::new("s1"),
                title: None,
                directory: None,
                created_at_ms: 0,
                tags: Vec::new(),
                metadata: Default::default(),
                extra,
            },
        );
        if let Some(context) = context {
            scope.set_local(&keys::AGENT_CONTEXT, context);
        }
        if let Some(primary) = primary {
            scope.set_local(&keys::TOOL_PRIMARY_MODEL, primary);
        }
        scope
    }
}
