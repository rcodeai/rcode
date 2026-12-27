//! Separate hot-reloadable `"shell"` configuration owner: typed shell settings, the flattened
//! immutable shell policy snapshot, raw parsing, and candidate validation.
//!
//! Spec: TOOL-API-02, TOOL-API-04

use rcode_core::{ConfigDiagnostic, ConfigResolutionContext, ConfigSnapshot, CoreError, CoreResult};
use rcode_protocol::{ShellAction, ShellMatch, ShellOperationKind, ShellPolicy, ShellRule};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;

/// Configuration namespace owned by the shell configuration owner.
pub(crate) const NAMESPACE: &str = "shell";

/// Static raw field names shared by owner facts, diagnostics, and tests.
pub(crate) const ENABLED: &str = "enabled";
pub(crate) const BACKEND: &str = "backend";
pub(crate) const NATIVE_EXECUTABLE: &str = "native_executable";
pub(crate) const LOAD_PROFILE: &str = "load_profile";
pub(crate) const LOAD_BASHRC: &str = "load_bashrc";
pub(crate) const DEFAULT_ACTION: &str = "default_action";
pub(crate) const EXECUTE_POLICY: &str = "execute_policy";

const DECLARED_FIELDS: [&str; 7] = [
    ENABLED,
    BACKEND,
    NATIVE_EXECUTABLE,
    LOAD_PROFILE,
    LOAD_BASHRC,
    DEFAULT_ACTION,
    EXECUTE_POLICY,
];

/// Default shell backend (`TOOL-API-02`).
const DEFAULT_BACKEND: &str = "managed";
/// Reserved shell backend spelling rejected during candidate validation.
const RESERVED_BACKEND: &str = "native";

/// Hot-reloadable `[shell]` settings and the flattened shell policy fields consumed by the root
/// `WorkspacePolicy` snapshot.
///
/// The backend stays a plain string; `native` is reserved so the spelling is recognized, but
/// candidate validation rejects it until it is implemented and configuration never silently
/// substitutes another backend.
///
/// Spec: TOOL-API-02
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ShellConfig {
    /// Visibility switch for the built-in `shell` tool.
    pub enabled: bool,
    /// Backend selector; only `managed` is currently accepted.
    pub backend: String,
    /// Optional executable override for the reserved native backend; absent by default.
    pub native_executable: Option<PathBuf>,
    /// Flattened `ShellPolicy::load_profile`.
    pub load_profile: bool,
    /// Flattened `ShellPolicy::load_bashrc`.
    pub load_bashrc: bool,
    /// Flattened `ShellPolicy::default_action`.
    pub default_action: ShellAction,
    /// Flattened ordered `ShellPolicy::execute_policy` rules.
    pub execute_policy: Vec<ShellRule>,
}

impl Default for ShellConfig {
    /// Built-in defaults used when the `"shell"` section is absent.
    ///
    /// Spec: TOOL-API-02
    fn default() -> Self {
        let policy = ShellPolicy::default();
        Self {
            enabled: true,
            backend: DEFAULT_BACKEND.to_string(),
            native_executable: None,
            load_profile: policy.load_profile,
            load_bashrc: policy.load_bashrc,
            default_action: policy.default_action,
            execute_policy: policy.execute_policy,
        }
    }
}

impl ShellConfig {
    /// Builds the immutable `WorkspacePolicy::shell` snapshot from the flattened policy fields.
    ///
    /// Spec: TOOL-API-02, PROTO-API-04
    pub fn to_policy(&self) -> ShellPolicy {
        ShellPolicy {
            load_profile: self.load_profile,
            load_bashrc: self.load_bashrc,
            default_action: self.default_action,
            execute_policy: self.execute_policy.clone(),
        }
    }

    /// Rejects policy values that cannot be enforced safely.
    ///
    /// Spec: TOOL-API-02
    pub(crate) fn validate(&self) -> Result<(), ConfigDiagnostic> {
        if self.backend == RESERVED_BACKEND {
            return Err(ConfigDiagnostic::new(
                NAMESPACE,
                BACKEND,
                "unsupported",
                "the native shell backend is reserved and unavailable; use managed",
            ));
        }
        if self.backend != DEFAULT_BACKEND {
            return Err(field_value_diagnostic(
                BACKEND,
                "use the managed shell backend",
            ));
        }
        if let Some(path) = &self.native_executable {
            if path.as_os_str().is_empty() {
                return Err(ConfigDiagnostic::new(
                    NAMESPACE,
                    NATIVE_EXECUTABLE,
                    "invalid_value",
                    "use a non-empty executable path",
                ));
            }
            if path.as_os_str().as_encoded_bytes().contains(&0) {
                return Err(ConfigDiagnostic::new(
                    NAMESPACE,
                    NATIVE_EXECUTABLE,
                    "invalid_value",
                    "remove NUL characters from the executable path",
                ));
            }
        }
        self.to_policy().validate().map_err(|_| {
            ConfigDiagnostic::new(
                NAMESPACE,
                EXECUTE_POLICY,
                "invalid_value",
                "use well-formed execute_policy rules",
            )
        })?;
        Ok(())
    }
}

fn section_type_diagnostic() -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        NAMESPACE,
        "",
        "invalid_type",
        "configure the shell section as a table",
    )
}

fn unknown_field_diagnostic() -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        NAMESPACE,
        "",
        "unknown_field",
        "remove unknown keys from the shell section",
    )
}

fn field_type_diagnostic(field: &'static str, guidance: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new(NAMESPACE, field, "invalid_type", guidance)
}

fn field_value_diagnostic(field: &'static str, guidance: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new(NAMESPACE, field, "invalid_value", guidance)
}

/// Checks only the raw section envelope before any typed fact evaluation.
pub(crate) fn check_section_shape_diagnostic(
    snapshot: &ConfigSnapshot,
) -> Result<(), ConfigDiagnostic> {
    let Some(section) = snapshot.raw_section(NAMESPACE) else {
        return Ok(());
    };
    let object = section.as_object().ok_or_else(section_type_diagnostic)?;
    if object
        .keys()
        .any(|key| !DECLARED_FIELDS.contains(&key.as_str()))
    {
        return Err(unknown_field_diagnostic());
    }
    Ok(())
}

pub(crate) fn check_section_shape(snapshot: &ConfigSnapshot) -> CoreResult<()> {
    check_section_shape_diagnostic(snapshot)
        .map_err(|diagnostic| CoreError::Config(format!("{diagnostic} ({})", diagnostic.code())))
}

pub(crate) fn parse_bool(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<bool, ConfigDiagnostic> {
    value
        .as_bool()
        .ok_or_else(|| field_type_diagnostic(field, "use true or false"))
}

pub(crate) fn parse_backend(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<String, ConfigDiagnostic> {
    let Some(text) = value.as_str() else {
        return Err(field_type_diagnostic(field, "use the managed shell backend"));
    };
    if text != DEFAULT_BACKEND && text != RESERVED_BACKEND {
        return Err(field_value_diagnostic(field, "use the managed shell backend"));
    }
    Ok(text.to_owned())
}

pub(crate) fn parse_native_executable(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<Option<PathBuf>, ConfigDiagnostic> {
    let Some(text) = value.as_str() else {
        return Err(field_type_diagnostic(field, "use a path string"));
    };
    Ok(Some(PathBuf::from(text)))
}

pub(crate) fn parse_default_action(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<ShellAction, ConfigDiagnostic> {
    let Some(text) = value.as_str() else {
        return Err(field_type_diagnostic(field, "use allow, deny, or ask"));
    };
    parse_action_text(text).ok_or_else(|| field_value_diagnostic(field, "use allow, deny, or ask"))
}

pub(crate) fn parse_execute_policy(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<Vec<ShellRule>, ConfigDiagnostic> {
    let Some(items) = value.as_array() else {
        return Err(field_type_diagnostic(
            field,
            "use an array of execute_policy rule tables",
        ));
    };
    items.iter().map(parse_rule).collect()
}

fn parse_rule(rule: &Value) -> Result<ShellRule, ConfigDiagnostic> {
    const RULE_GUIDANCE: &str =
        "use rule tables with kind, target, optional args, match, and action";
    const ALLOWED_KEYS: [&str; 5] = ["kind", "target", "args", "match", "action"];
    let object = rule
        .as_object()
        .ok_or_else(|| field_type_diagnostic(EXECUTE_POLICY, RULE_GUIDANCE))?;
    if object
        .keys()
        .any(|key| !ALLOWED_KEYS.contains(&key.as_str()))
    {
        return Err(ConfigDiagnostic::new(
            NAMESPACE,
            EXECUTE_POLICY,
            "unknown_field",
            "remove unknown keys from execute_policy rules",
        ));
    }
    let kind = object
        .get("kind")
        .ok_or_else(|| field_value_diagnostic(EXECUTE_POLICY, RULE_GUIDANCE))?;
    let kind = parse_kind(kind)?;
    let target = object
        .get("target")
        .ok_or_else(|| field_value_diagnostic(EXECUTE_POLICY, RULE_GUIDANCE))?;
    let Some(target) = target.as_str() else {
        return Err(field_type_diagnostic(
            EXECUTE_POLICY,
            "use a string target in execute_policy rules",
        ));
    };
    if target.is_empty() {
        return Err(field_value_diagnostic(
            EXECUTE_POLICY,
            "use a non-empty target in execute_policy rules",
        ));
    }
    let args = match object.get("args") {
        None => None,
        Some(value) => {
            let Some(items) = value.as_array() else {
                return Err(field_type_diagnostic(
                    EXECUTE_POLICY,
                    "use an array of string arguments or omit args",
                ));
            };
            let mut args = Vec::with_capacity(items.len());
            for item in items {
                let Some(argument) = item.as_str() else {
                    return Err(field_type_diagnostic(
                        EXECUTE_POLICY,
                        "use an array of string arguments or omit args",
                    ));
                };
                args.push(argument.to_owned());
            }
            Some(args)
        }
    };
    let match_mode = match object.get("match") {
        None => ShellMatch::Exact,
        Some(value) => parse_match_mode(value)?,
    };
    let action = object
        .get("action")
        .ok_or_else(|| field_value_diagnostic(EXECUTE_POLICY, RULE_GUIDANCE))?;
    let action = parse_action(action, EXECUTE_POLICY)?;
    Ok(ShellRule {
        kind,
        target: target.to_owned(),
        args,
        match_mode,
        action,
    })
}

fn parse_kind(value: &Value) -> Result<ShellOperationKind, ConfigDiagnostic> {
    let Some(text) = value.as_str() else {
        return Err(field_type_diagnostic(
            EXECUTE_POLICY,
            "use kind external, builtin, function, source, or redirect",
        ));
    };
    match text {
        "external" => Ok(ShellOperationKind::External),
        "builtin" => Ok(ShellOperationKind::Builtin),
        "function" => Ok(ShellOperationKind::Function),
        "source" => Ok(ShellOperationKind::Source),
        "redirect" => Ok(ShellOperationKind::Redirect),
        _ => Err(field_value_diagnostic(
            EXECUTE_POLICY,
            "use kind external, builtin, function, source, or redirect",
        )),
    }
}

fn parse_match_mode(value: &Value) -> Result<ShellMatch, ConfigDiagnostic> {
    let Some(text) = value.as_str() else {
        return Err(field_type_diagnostic(
            EXECUTE_POLICY,
            "use match exact or glob",
        ));
    };
    match text {
        "exact" => Ok(ShellMatch::Exact),
        "glob" => Ok(ShellMatch::Glob),
        _ => Err(field_value_diagnostic(
            EXECUTE_POLICY,
            "use match exact or glob",
        )),
    }
}

fn parse_action(
    value: &Value,
    field: &'static str,
) -> Result<ShellAction, ConfigDiagnostic> {
    let Some(text) = value.as_str() else {
        return Err(field_type_diagnostic(field, "use allow, deny, or ask"));
    };
    parse_action_text(text).ok_or_else(|| field_value_diagnostic(field, "use allow, deny, or ask"))
}

fn parse_action_text(text: &str) -> Option<ShellAction> {
    match text {
        "allow" => Some(ShellAction::Allow),
        "deny" => Some(ShellAction::Deny),
        "ask" => Some(ShellAction::Ask),
        _ => None,
    }
}

/// Reads one raw `"shell"` section into typed settings with the same diagnostics as the owner.
pub(crate) fn parse_section_diagnostic(
    section: &Value,
    context: &ConfigResolutionContext,
) -> Result<ShellConfig, ConfigDiagnostic> {
    let object = section.as_object().ok_or_else(section_type_diagnostic)?;
    if object
        .keys()
        .any(|key| !DECLARED_FIELDS.contains(&key.as_str()))
    {
        return Err(unknown_field_diagnostic());
    }
    let mut configuration = ShellConfig::default();
    if let Some(value) = object.get(ENABLED) {
        configuration.enabled = parse_bool(value, context, ENABLED)?;
    }
    if let Some(value) = object.get(BACKEND) {
        configuration.backend = parse_backend(value, context, BACKEND)?;
    }
    if let Some(value) = object.get(NATIVE_EXECUTABLE) {
        configuration.native_executable = parse_native_executable(value, context, NATIVE_EXECUTABLE)?;
    }
    if let Some(value) = object.get(LOAD_PROFILE) {
        configuration.load_profile = parse_bool(value, context, LOAD_PROFILE)?;
    }
    if let Some(value) = object.get(LOAD_BASHRC) {
        configuration.load_bashrc = parse_bool(value, context, LOAD_BASHRC)?;
    }
    if let Some(value) = object.get(DEFAULT_ACTION) {
        configuration.default_action = parse_default_action(value, context, DEFAULT_ACTION)?;
    }
    if let Some(value) = object.get(EXECUTE_POLICY) {
        configuration.execute_policy = parse_execute_policy(value, context, EXECUTE_POLICY)?;
    }
    Ok(configuration)
}

pub(crate) fn action_name(action: &ShellAction) -> &'static str {
    match action {
        ShellAction::Allow => "allow",
        ShellAction::Deny => "deny",
        ShellAction::Ask => "ask",
    }
}

pub(crate) fn operation_kind_name(kind: &ShellOperationKind) -> &'static str {
    match kind {
        ShellOperationKind::External => "external",
        ShellOperationKind::Builtin => "builtin",
        ShellOperationKind::Function => "function",
        ShellOperationKind::Source => "source",
        ShellOperationKind::Redirect => "redirect",
    }
}

pub(crate) fn match_mode_name(mode: &ShellMatch) -> &'static str {
    match mode {
        ShellMatch::Exact => "exact",
        ShellMatch::Glob => "glob",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use serde_json::json;

    fn context() -> ConfigResolutionContext {
        ConfigResolutionContext::new(None)
    }

    fn parse(section: Value) -> Result<ShellConfig, ConfigDiagnostic> {
        parse_section_diagnostic(&section, &context())
    }

    #[test]
    fn absent_and_partial_sections_fill_the_owner_defaults() {
        let sections = [
            None,
            Some(json!({})),
            Some(json!({ "enabled": false })),
        ];
        let configurations: Vec<ShellConfig> = sections
            .iter()
            .map(|section| match section {
                None => ShellConfig::default(),
                Some(section) => parse(section.clone()).expect("section parses"),
            })
            .collect();
        let defaults = &configurations[1];
        assert!(defaults.enabled);
        assert_eq!(defaults.backend, "managed");
        assert_eq!(defaults.native_executable, None);
        assert!(defaults.load_profile);
        assert!(defaults.load_bashrc);
        assert_eq!(defaults.default_action, ShellAction::Ask);
        assert!(defaults.execute_policy.is_empty());
        assert!(defaults.validate().is_ok());
        assert_eq!(configurations[0], *defaults);
        assert!(!configurations[2].enabled);
        assert_eq!(configurations[2].load_profile, true);

        let policy = defaults.to_policy();
        assert_eq!(&policy, &ShellPolicy::default());

        let typed: ShellConfig =
            serde_json::from_value(json!({ "load_profile": false })).expect("typed partial");
        assert!(!typed.load_profile);
        assert!(typed.load_bashrc);
        assert_eq!(typed.backend, "managed");
        assert!(
            serde_json::from_value::<ShellConfig>(json!({ "unexpected": 1 })).is_err()
        );
    }

    #[test]
    fn valid_rules_preserve_kind_target_args_match_and_action() {
        let configuration = parse(json!({
            "backend": "managed",
            "native_executable": "/opt/shell",
            "load_profile": false,
            "load_bashrc": false,
            "default_action": "deny",
            "execute_policy": [
                { "kind": "external", "target": "/usr/bin/git", "args": ["status", "--short"], "action": "allow" },
                { "kind": "builtin", "target": "cd", "args": [], "match": "exact", "action": "ask" },
                { "kind": "function", "target": "deploy-*", "match": "glob", "action": "deny" },
                { "kind": "source", "target": "*.sh", "match": "glob", "action": "ask" },
                { "kind": "redirect", "target": ">>", "args": [], "action": "allow" }
            ]
        }))
        .expect("valid shell section parses");
        assert_eq!(configuration.backend, "managed");
        assert_eq!(
            configuration.native_executable,
            Some(PathBuf::from("/opt/shell"))
        );
        assert!(!configuration.load_profile);
        assert!(!configuration.load_bashrc);
        assert_eq!(configuration.default_action, ShellAction::Deny);
        assert_eq!(configuration.execute_policy.len(), 5);
        assert_eq!(
            configuration.execute_policy[0],
            ShellRule {
                kind: ShellOperationKind::External,
                target: "/usr/bin/git".to_string(),
                args: Some(vec!["status".to_string(), "--short".to_string()]),
                match_mode: ShellMatch::Exact,
                action: ShellAction::Allow,
            }
        );
        assert_eq!(configuration.execute_policy[1].args, Some(Vec::new()));
        assert_eq!(configuration.execute_policy[2].args, None);
        assert_eq!(configuration.execute_policy[2].match_mode, ShellMatch::Glob);
        assert_eq!(configuration.execute_policy[3].kind, ShellOperationKind::Source);
        assert_eq!(configuration.execute_policy[4].kind, ShellOperationKind::Redirect);
        assert!(configuration.validate().is_ok());
    }

    #[test]
    fn malformed_sections_and_rules_are_rejected() {
        let cases = [
            (json!(null), "", "invalid_type"),
            (json!([]), "", "invalid_type"),
            (json!({ "unexpected": true }), "", "unknown_field"),
            (json!({ "enabled": "true" }), "enabled", "invalid_type"),
            (json!({ "backend": 1 }), "backend", "invalid_type"),
            (json!({ "backend": "other" }), "backend", "invalid_value"),
            (json!({ "native_executable": null }), "native_executable", "invalid_type"),
            (json!({ "load_profile": 1 }), "load_profile", "invalid_type"),
            (json!({ "load_bashrc": "yes" }), "load_bashrc", "invalid_type"),
            (json!({ "default_action": "permit" }), "default_action", "invalid_value"),
            (json!({ "execute_policy": {} }), "execute_policy", "invalid_type"),
            (json!({ "execute_policy": [1] }), "execute_policy", "invalid_type"),
            (json!({ "execute_policy": [{ "kind": "external" }] }), "execute_policy", "invalid_value"),
            (json!({ "execute_policy": [{ "kind": "external", "target": "ls" }] }), "execute_policy", "invalid_value"),
            (json!({ "execute_policy": [{ "target": "ls", "action": "allow" }] }), "execute_policy", "invalid_value"),
            (json!({ "execute_policy": [{ "kind": "alias", "target": "ls", "action": "allow" }] }), "execute_policy", "invalid_value"),
            (json!({ "execute_policy": [{ "kind": "external", "target": "ls", "action": "permit" }] }), "execute_policy", "invalid_value"),
            (json!({ "execute_policy": [{ "kind": "external", "target": "ls", "action": "allow", "match": "regex" }] }), "execute_policy", "invalid_value"),
            (json!({ "execute_policy": [{ "kind": "external", "target": "ls", "action": "allow", "args": null }] }), "execute_policy", "invalid_type"),
            (json!({ "execute_policy": [{ "kind": "external", "target": "ls", "action": "allow", "args": [1] }] }), "execute_policy", "invalid_type"),
            (json!({ "execute_policy": [{ "kind": "external", "target": "", "action": "allow" }] }), "execute_policy", "invalid_value"),
            (json!({ "execute_policy": [{ "kind": "external", "target": "ls", "action": "allow", "extra": true }] }), "execute_policy", "unknown_field"),
        ];
        for (section, field, code) in cases {
            let error = parse(section.clone()).expect_err(&format!("section must reject: {section}"));
            assert_eq!(error.owner(), NAMESPACE, "{section}");
            assert_eq!(error.field(), field, "{section}");
            assert_eq!(error.code(), code, "{section}");
            assert!(!error.guidance().is_empty(), "{section}");
        }
    }

    #[test]
    fn native_backend_and_invalid_native_executable_reject_validation() {
        let native = parse(json!({ "backend": "native" })).expect("native parses");
        let error = native.validate().expect_err("native backend rejects");
        assert_eq!(error.owner(), NAMESPACE);
        assert_eq!(error.field(), "backend");
        assert_eq!(error.code(), "unsupported");

        for spelling in ["", "a\u{0}b"] {
            let configuration = parse(json!({ "native_executable": spelling }))
                .expect("path parses before validation");
            let error = configuration
                .validate()
                .expect_err("invalid executable path rejects");
            assert_eq!(error.owner(), NAMESPACE);
            assert_eq!(error.field(), "native_executable");
            assert_eq!(error.code(), "invalid_value");
        }

        let relative_external = parse(json!({
            "execute_policy": [
                { "kind": "external", "target": "git", "action": "allow" }
            ]
        }))
        .expect("rule parses before policy validation");
        let error = relative_external
            .validate()
            .expect_err("external rules require absolute targets");
        assert_eq!(error.owner(), NAMESPACE);
        assert_eq!(error.field(), "execute_policy");
        assert_eq!(error.code(), "invalid_value");
    }

    #[test]
    fn raw_section_shape_rejects_null_and_unknown_keys_before_evaluation() {
        let mut document = ConfigDocument::new();
        document.insert(NAMESPACE.to_string(), json!(null));
        let snapshot = rcode_core::Scope::new_root(document).config();
        assert_eq!(
            check_section_shape_diagnostic(&snapshot)
                .expect_err("null section rejects")
                .code(),
            "invalid_type"
        );

        let mut document = ConfigDocument::new();
        document.insert(NAMESPACE.to_string(), json!({ "unexpected": true }));
        let snapshot = rcode_core::Scope::new_root(document).config();
        assert_eq!(
            check_section_shape_diagnostic(&snapshot)
                .expect_err("unknown field rejects")
                .code(),
            "unknown_field"
        );

        let mut document = ConfigDocument::new();
        document.insert(NAMESPACE.to_string(), json!({ "enabled": false }));
        let snapshot = rcode_core::Scope::new_root(document).config();
        check_section_shape_diagnostic(&snapshot).expect("valid shape");
    }

}
