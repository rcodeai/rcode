//! Hot-reloadable `"tool_runtime"` configuration and its `config.validate` gate.
//!
//! Spec: TOOL-API-02, TOOL-API-01, CTR-INV-04

use crate::bindings::OwnerBindings;
use rcode_core::{
    ByteSizeResolver, ConfigResolutionContext, ConfigSnapshot, ConfigValidationPayload,
    ConfigValueError, CoreResult, DurationResolver, DurationUnit, HookOutcome, PathExpansion,
    PathResolver, Scope, HOOK_CONFIG_VALIDATE,
};
#[cfg(test)]
use rcode_core::CoreError;
use rcode_protocol::WorkspacePolicy;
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
const MAX_OUTPUT_BYTES_FIELD: &str = "max_output_bytes";

/// Declared `ExpandHome` policy for `workspace_root`.
const WORKSPACE_ROOT_RESOLVER: PathResolver =
    PathResolver::new(PathExpansion::ExpandHome);
/// Declared native millisecond unit for `default_timeout_ms`.
const DEFAULT_TIMEOUT_MS_RESOLVER: DurationResolver =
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

pub(crate) fn resolve_max_output_bytes(value: &Value) -> Result<usize, ConfigValueError> {
    MAX_OUTPUT_BYTES_RESOLVER.resolve_usize(value, MAX_OUTPUT_BYTES_FIELD)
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
/// Raw owner shape: numeric and path fields keep their JSON spelling until resolution.
///
/// Ordinary serde cannot parse unit strings into `u64`/`usize`, so those fields are retained as
/// raw [`Value`]s and converted by the declared resolvers. Requiredness, defaults, and all other
/// field types stay exactly as the owner's typed configuration defines them.
#[derive(Deserialize)]
struct RawToolRuntimeConfig {
    workspace_root: Value,
    default_timeout_ms: Value,
    max_output_bytes: Value,
    allowed_commands: Vec<String>,
    max_parallel_calls: usize,
    enable_builtin_fs: bool,
    enable_builtin_command: bool,
    enable_builtin_subagent_tool: bool,
    #[serde(default)]
    enable_custom_subagent: bool,
}

#[cfg(test)]
impl RawToolRuntimeConfig {
    /// Applies the owner's static resolvers to every raw field.
    fn resolve(
        self,
        context: &ConfigResolutionContext,
    ) -> Result<ToolRuntimeConfig, ConfigValueError> {
        let workspace_root =
            resolve_workspace_root(&self.workspace_root, context)?;
        let default_timeout_ms = resolve_default_timeout_ms(&self.default_timeout_ms)?;
        let max_output_bytes = resolve_max_output_bytes(&self.max_output_bytes)?;
        Ok(ToolRuntimeConfig {
            workspace_root,
            default_timeout_ms,
            max_output_bytes,
            allowed_commands: self.allowed_commands,
            max_parallel_calls: self.max_parallel_calls,
            enable_builtin_fs: self.enable_builtin_fs,
            enable_builtin_command: self.enable_builtin_command,
            enable_builtin_subagent_tool: self.enable_builtin_subagent_tool,
            enable_custom_subagent: self.enable_custom_subagent,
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
}

#[cfg(test)]
impl fmt::Display for ConfigReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Section => {
                write!(formatter, "invalid '{NAMESPACE}' configuration section")
            }
            Self::Value(error) => write!(formatter, "{error}"),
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
    raw.resolve(context).map_err(ConfigReadError::Value)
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
            default_timeout_ms: 1_800_000,
            max_output_bytes: 64 * 1024,
            allowed_commands: Vec::new(),
            max_parallel_calls: 8,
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
            return Err("tool_runtime.default_timeout_ms must be at least 50".to_string());
        }
        if self.max_output_bytes < 256 {
            return Err("tool_runtime.max_output_bytes must be at least 256".to_string());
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
            payload.rejection_reason = Some(crate::bindings::graph_failure_reason(&error));
            return Ok(HookOutcome::ShortCircuit);
        }
    };
    let configuration = match owner.evaluate(&graph, Arc::clone(&payload.candidate)) {
        Ok(configuration) => configuration,
        Err(error) => {
            payload.rejection_reason = Some(error.to_string());
            return Ok(HookOutcome::ShortCircuit);
        }
    };
    match configuration.validate() {
        Ok(()) => Ok(HookOutcome::Continue),
        Err(reason) => {
            payload.rejection_reason = Some(reason);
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
            "max_output_bytes": 4_096,
            "allowed_commands": [],
            "max_parallel_calls": 4,
            "enable_builtin_fs": true,
            "enable_builtin_command": true,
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
        assert_eq!(configuration.max_output_bytes, 64 * 1024);
        assert_eq!(configuration.max_parallel_calls, 8);
        assert!(!configuration.enable_custom_subagent);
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
        assert_eq!(
            error,
            "tool_runtime.default_timeout_ms must be at least 50"
        );

        let configuration =
            resolve(json!({ "max_output_bytes": "255B" }), None).expect("conversion succeeds");
        let error = configuration
            .validate()
            .expect_err("output cap below minimum rejects");
        assert_eq!(
            error,
            "tool_runtime.max_output_bytes must be at least 256"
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
    fn section_requiredness_and_unknown_keys_are_unchanged() {
        let mut missing = section(json!({}));
        missing
            .as_object_mut()
            .expect("object")
            .remove("workspace_root");
        assert!(matches!(
            read_section(&missing, &context(None)),
            Err(ConfigReadError::Section)
        ));

        let configuration = resolve(json!({ "unexpected": 1 }), None)
            .expect("unknown keys are ignored");
        assert_eq!(configuration.max_parallel_calls, 4);
        assert!(!configuration.enable_custom_subagent);
    }
}
