//! Hot-reloadable `"tool_runtime"` configuration and its `config.validate` gate.
//!
//! Spec: TOOL-API-02, TOOL-API-01, CTR-INV-04

use crate::bindings::OwnerBindings;
use crate::shell_config::ShellConfig;
use rcode_core::{
    ByteSizeResolver, ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigResolutionContext,
    ConfigSnapshot, ConfigValidationPayload, ConfigValueError, CoreResult, DurationResolver,
    DurationUnit, HookOutcome, PathExpansion, PathResolver, Scope, HOOK_CONFIG_VALIDATE,
};
#[cfg(test)]
use rcode_core::CoreError;
use rcode_protocol::{FileAction, FileOperation, FilePolicy, FileRule, WorkspacePolicy};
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
const MAX_OUTPUT_BYTES_FIELD: &str = "max_output_bytes";
const EDIT_MODE_FIELD: &str = "edit_mode";
const FILE_POLICY_FIELD: &str = "file_policy";

/// Stable comparator ID for the restart-required `["tool_runtime", "edit_mode"]` path.
///
/// Spec: TOOL-API-02, CTR-API-04
pub(crate) const EDIT_MODE_COMPARATOR_ID: &str = "core.exact";

const EDIT_MODE_GUIDANCE: &str = "use replace, patch, apply_patch, hashline, or sloppy";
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
/// Declared native byte unit for `max_output_bytes`.
const MAX_OUTPUT_BYTES_RESOLVER: ByteSizeResolver = ByteSizeResolver::new();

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

pub(crate) fn resolve_max_output_bytes(value: &Value) -> Result<usize, ConfigValueError> {
    MAX_OUTPUT_BYTES_RESOLVER.resolve_usize(value, MAX_OUTPUT_BYTES_FIELD)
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

/// Exact raw-JSON restart comparator mirroring Core's `core.exact` semantics.
///
/// Absence is distinct from JSON `null`, and no path, home, or filesystem normalization occurs.
///
/// Spec: TOOL-API-02, CORE-API-07
pub(crate) fn compare_edit_mode(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(raw_value_at(active, path) == raw_value_at(desired, path))
}

fn raw_value_at<'a>(document: &'a ConfigDocument, path: &ConfigPath) -> Option<&'a Value> {
    let mut segments = path.segments().iter();
    let mut value = document.get(segments.next()?.as_str())?;
    for segment in segments {
        value = value.as_object()?.get(segment.as_str())?;
    }
    Some(value)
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
    max_output_bytes: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    max_parallel_calls: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    enable_builtin_fs: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    edit_mode: Option<Value>,
    #[serde(default, deserialize_with = "present_value")]
    file_policy: Option<Value>,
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
        let max_output_bytes = match self.max_output_bytes {
            Some(value) => resolve_max_output_bytes(&value).map_err(ConfigReadError::Value)?,
            None => defaults.max_output_bytes,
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
        let edit_mode = match self.edit_mode {
            Some(value) => parse_edit_mode(&value, context, EDIT_MODE_FIELD)
                .map_err(ConfigReadError::Config)?,
            None => defaults.edit_mode,
        };
        let file_policy = match self.file_policy {
            Some(value) => parse_file_policy(&value, context, FILE_POLICY_FIELD)
                .map_err(ConfigReadError::Config)?,
            None => defaults.file_policy,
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
            max_output_bytes,
            max_parallel_calls,
            enable_builtin_fs,
            edit_mode,
            file_policy,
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
    pub workspace_root: PathBuf,
    pub default_timeout_ms: u64,
    /// Raw integer-millisecond or strict `ms|s|m|h|d` input for moving long-running calls to
    /// background execution; this is a transfer threshold, not a hard execution deadline.
    pub bgtask_auto_after_ms: u64,
    /// Raw integer-millisecond or strict `ms|s|m|h|d` input for the owner wake debounce delay;
    /// this is not a hard execution deadline.
    pub bgtask_wake_delay_ms: u64,
    pub max_output_bytes: usize,
    pub max_parallel_calls: usize,
    pub enable_builtin_fs: bool,
    pub edit_mode: EditMode,
    pub file_policy: Vec<FileRule>,
    pub enable_builtin_subagent_tool: bool,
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
            max_output_bytes: 64 * 1024,
            max_parallel_calls: 8,
            enable_builtin_fs: true,
            edit_mode: EditMode::Sloppy,
            file_policy: Vec::new(),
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
        if self.max_output_bytes < 256 {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                MAX_OUTPUT_BYTES_FIELD,
                "range",
                "use an output cap of at least 256 bytes",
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
        for rule in &self.file_policy {
            validate_file_rule_path(&rule.path, FILE_POLICY_FIELD)?;
        }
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
            max_output_bytes: self.max_output_bytes,
            shell: shell.to_policy(),
            files: FilePolicy { rules: self.file_policy.clone() },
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

/// Registers the atomic hot-reload validation gate for this extension's namespace.
///
/// Spec: TOOL-API-02, CTR-INV-04
pub(crate) fn register_validation(
    scope: &Scope,
    owner: OwnerBindings,
) -> CoreResult<()> {
    scope.config_store().declare_restart_required(ConfigPath::new([
        NAMESPACE,
        EDIT_MODE_FIELD,
    ])?)?;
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
    use rcode_core::{ConfigDocument, ConfigValueErrorKind};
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
            "max_output_bytes": 4_096,
            "max_parallel_calls": 4,
            "enable_builtin_fs": true,
            "edit_mode": "sloppy",
            "file_policy": [],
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
        assert_eq!(configuration.max_output_bytes, 64 * 1024);
        assert_eq!(configuration.max_parallel_calls, 8);
        assert_eq!(configuration.edit_mode, EditMode::Sloppy);
        assert!(configuration.file_policy.is_empty());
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
    fn byte_size_strings_convert_exactly_to_bytes() {
        for (raw, expected) in [
            ("10B", 10usize),
            ("2KB", 2_000),
            ("3MB", 3_000_000),
            ("1KiB", 1 << 10),
            ("1MiB", 1 << 20),
            ("1GiB", 1 << 30),
        ] {
            let configuration = resolve(json!({ "max_output_bytes": raw }), None)
                .expect("byte size resolves");
            assert_eq!(configuration.max_output_bytes, expected);
        }
        let integer = resolve(json!({ "max_output_bytes": 2_048 }), None)
            .expect("integer form resolves");
        assert_eq!(integer.max_output_bytes, 2_048);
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
    fn invalid_byte_size_syntax_and_units_are_rejected() {
        for raw in ["1.5KiB", "1 KiB", "1024", "+1KB", "1e3KB", "1B2KB"] {
            let error = resolve(json!({ "max_output_bytes": raw }), None)
                .expect_err("invalid syntax rejects");
            assert!(matches!(error, ConfigReadError::Value(_)), "{raw}");
        }
        let error = resolve(json!({ "max_output_bytes": "1kib" }), None)
            .expect_err("unknown unit rejects");
        assert!(matches!(
            error,
            ConfigReadError::Value(error)
                if error.kind() == ConfigValueErrorKind::UnsupportedUnit
        ));
        let error = resolve(
            json!({ "max_output_bytes": "18446744073709551616B" }),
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
            resolve(json!({ "max_output_bytes": "255B" }), None).expect("conversion succeeds");
        let error = configuration
            .validate()
            .expect_err("output cap below minimum rejects");
        assert_eq!(error.owner(), NAMESPACE);
        assert_eq!(error.field(), "max_output_bytes");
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
            (json!({ "max_output_bytes": "not-a-size" }), "max_output_bytes", "invalid_syntax"),
            (json!({ "enable_builtin_fs": "true" }), "enable_builtin_fs", "invalid_type"),
            (json!({ "max_parallel_calls": 1.5 }), "max_parallel_calls", "invalid_type"),
            (json!({ "default_timeout_ms": 49 }), "default_timeout_ms", "range"),
            (json!({ "max_parallel_calls": 0 }), "max_parallel_calls", "range"),
            (json!({ "workspace_root": "" }), "workspace_root", "invalid_value"),
            (json!({ "edit_mode": "fuzzy" }), "edit_mode", "invalid_value"),
            (json!({ "edit_mode": 1 }), "edit_mode", "invalid_type"),
            (json!({ "edit_mode": null }), "edit_mode", "invalid_type"),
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
        assert_eq!(defaults.max_output_bytes, 64 * 1024);
        assert_eq!(defaults.max_parallel_calls, 8);
        assert!(defaults.enable_builtin_fs);
        assert_eq!(defaults.edit_mode, EditMode::Sloppy);
        assert!(defaults.file_policy.is_empty());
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
        assert_eq!(partial.edit_mode, EditMode::Sloppy);
        assert!(partial.file_policy.is_empty());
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
            "file_policy": [{ "path": "src", "operation": "edit", "recursive": true, "action": "allow" }]
        }))
        .expect("typed edit fields deserialize");
        assert_eq!(parsed.edit_mode, EditMode::ApplyPatch);
        assert_eq!(parsed.file_policy.len(), 1);
        assert_eq!(parsed.file_policy[0].path, PathBuf::from("src"));
        assert!(parsed.validate().is_ok());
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
    fn edit_mode_restart_comparator_is_exact_raw_json() {
        let mut active = ConfigDocument::new();
        active.insert(NAMESPACE.to_string(), json!({ "edit_mode": "sloppy" }));
        let mut desired = ConfigDocument::new();
        desired.insert(NAMESPACE.to_string(), json!({ "edit_mode": "sloppy" }));
        let path = ConfigPath::new([NAMESPACE, "edit_mode"]).expect("edit_mode path");
        assert!(compare_edit_mode(&active, &desired, &path).expect("compare"));

        desired.insert(NAMESPACE.to_string(), json!({ "edit_mode": "hashline" }));
        assert!(!compare_edit_mode(&active, &desired, &path).expect("compare"));

        let absent = ConfigDocument::new();
        let defaulted = {
            let mut document = ConfigDocument::new();
            document.insert(NAMESPACE.to_string(), json!({ "edit_mode": "sloppy" }));
            document
        };
        assert!(!compare_edit_mode(&absent, &defaulted, &path).expect("compare"));
    }
}
