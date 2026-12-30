//! Owner-static `rcode-config-contract` bindings for the separate `"shell"` configuration owner.
//!
//! Registers the `"shell"` candidate evaluation and dependencies, safe presentation rows, and the
//! `HOOK_CONFIG_VALIDATE` owner validator without activating any runtime behavior.
//!
//! Spec: TOOL-API-01, TOOL-API-02, CQC-API-01, CQC-API-02

use crate::bindings::{
    copy_context, field_declaration, project_field, register_field, register_presentation,
    resolve_field,
};
use crate::shell_config::{self, ShellConfig, NAMESPACE};
use rcode_config_contract::{
    ArraySyntax, BindingGraph, BindingGraphError, BindingRegistry, Candidate, ConfigPresentationPayload,
    DeclaredInputs, FactKey, FieldAbsent, FieldKey, FieldPath, InputSyntax, ObjectFieldSyntax,
    ObjectSyntax, OwnerDeclaration, OwnerRegistration, PartialSection, PresentationBatch,
    PresentationKey, SafeDisplayValue, SectionAbsent, SectionNull, UnknownFields, CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::{
    ConfigDiagnostic, ConfigSnapshot, ConfigValidationPayload, CoreError, CoreResult, HookOutcome,
    Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::{ShellAction, ShellRule};
use std::path::PathBuf;
use std::sync::Arc;

const ENABLED_FIELD: FieldKey = FieldKey::new("enabled");
const BACKEND_FIELD: FieldKey = FieldKey::new("backend");
const NATIVE_EXECUTABLE_FIELD: FieldKey = FieldKey::new("native_executable");
const LOAD_PROFILE_FIELD: FieldKey = FieldKey::new("load_profile");
const LOAD_BASHRC_FIELD: FieldKey = FieldKey::new("load_bashrc");
const DEFAULT_ACTION_FIELD: FieldKey = FieldKey::new("default_action");
const EXECUTE_POLICY_FIELD: FieldKey = FieldKey::new("execute_policy");

const ENABLED_PATH: FieldPath = FieldPath::new(&["shell", "enabled"]);
const BACKEND_PATH: FieldPath = FieldPath::new(&["shell", "backend"]);
const NATIVE_EXECUTABLE_PATH: FieldPath = FieldPath::new(&["shell", "native_executable"]);
const LOAD_PROFILE_PATH: FieldPath = FieldPath::new(&["shell", "load_profile"]);
const LOAD_BASHRC_PATH: FieldPath = FieldPath::new(&["shell", "load_bashrc"]);
const DEFAULT_ACTION_PATH: FieldPath = FieldPath::new(&["shell", "default_action"]);
const EXECUTE_POLICY_PATH: FieldPath = FieldPath::new(&["shell", "execute_policy"]);

const ENABLED_DEFAULT: FactKey<bool> = FactKey::new("shell.owner_default.enabled");
const BACKEND_DEFAULT: FactKey<String> = FactKey::new("shell.owner_default.backend");
const NATIVE_EXECUTABLE_DEFAULT: FactKey<Option<PathBuf>> =
    FactKey::new("shell.owner_default.native_executable");
const LOAD_PROFILE_DEFAULT: FactKey<bool> = FactKey::new("shell.owner_default.load_profile");
const LOAD_BASHRC_DEFAULT: FactKey<bool> = FactKey::new("shell.owner_default.load_bashrc");
const DEFAULT_ACTION_DEFAULT: FactKey<ShellAction> =
    FactKey::new("shell.owner_default.default_action");
const EXECUTE_POLICY_DEFAULT: FactKey<Vec<ShellRule>> =
    FactKey::new("shell.owner_default.execute_policy");

const ENABLED_FINAL: FactKey<bool> = FactKey::new("shell.owner_value.enabled");
const BACKEND_FINAL: FactKey<String> = FactKey::new("shell.owner_value.backend");
const NATIVE_EXECUTABLE_FINAL: FactKey<Option<PathBuf>> =
    FactKey::new("shell.owner_value.native_executable");
const LOAD_PROFILE_FINAL: FactKey<bool> = FactKey::new("shell.owner_value.load_profile");
const LOAD_BASHRC_FINAL: FactKey<bool> = FactKey::new("shell.owner_value.load_bashrc");
const DEFAULT_ACTION_FINAL: FactKey<ShellAction> =
    FactKey::new("shell.owner_value.default_action");
const EXECUTE_POLICY_FINAL: FactKey<Vec<ShellRule>> =
    FactKey::new("shell.owner_value.execute_policy");

const ENABLED_PRESENTATION: PresentationKey =
    PresentationKey::new("shell.enabled", ENABLED_PATH);
const BACKEND_PRESENTATION: PresentationKey =
    PresentationKey::new("shell.backend", BACKEND_PATH);
const NATIVE_EXECUTABLE_PRESENTATION: PresentationKey =
    PresentationKey::new("shell.native_executable", NATIVE_EXECUTABLE_PATH);
const LOAD_PROFILE_PRESENTATION: PresentationKey =
    PresentationKey::new("shell.load_profile", LOAD_PROFILE_PATH);
const LOAD_BASHRC_PRESENTATION: PresentationKey =
    PresentationKey::new("shell.load_bashrc", LOAD_BASHRC_PATH);
const DEFAULT_ACTION_PRESENTATION: PresentationKey =
    PresentationKey::new("shell.default_action", DEFAULT_ACTION_PATH);
const EXECUTE_POLICY_PRESENTATION: PresentationKey =
    PresentationKey::new("shell.execute_policy", EXECUTE_POLICY_PATH);

const BACKEND_SYNTAX: &[&str] = &["managed"];
const ACTION_SYNTAX: &[&str] = &["allow", "deny", "ask"];

// Spec: TOOL-API-02, CQC-API-02
const EXECUTE_POLICY_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::Object(&ObjectSyntax {
        fields: &[
            ObjectFieldSyntax { name: "kind", required: true, syntax: InputSyntax::Enum(&["external", "builtin", "function", "source", "redirect"]) },
            ObjectFieldSyntax { name: "target", required: true, syntax: InputSyntax::ConstrainedString("nonempty command or file target") },
            ObjectFieldSyntax { name: "args", required: false, syntax: InputSyntax::Array(&ArraySyntax { items: InputSyntax::String, min_items: None, max_items: None, unique: false, rule: Some("omitted matches any arguments; an empty array matches zero arguments") }) },
            ObjectFieldSyntax { name: "match", required: false, syntax: InputSyntax::Enum(&["exact", "glob"]) },
            ObjectFieldSyntax { name: "action", required: true, syntax: InputSyntax::Enum(ACTION_SYNTAX) },
        ],
        unknown_fields: UnknownFields::Reject,
        rule: Some("first match wins; omitted args matches any arguments, empty args matches none; match defaults to exact; glob uses * and ? within tokens and final ** for remaining arguments"),
    }),
    min_items: None, max_items: None, unique: false, rule: None,
});

const ENABLED_GUIDE: &str = r#"`shell.enabled` controls visibility of the built-in shell tool. A committed change applies to future tool lookups; a call that already resolved the tool keeps its handle. Disabling hides the tool but leaves its reserved name and does not change backend, startup loading, or execution policy.

Synthetic example (illustrative only):

```toml
[shell]
enabled = false
```"#;

const BACKEND_GUIDE: &str = r#"`shell.backend` currently accepts only `managed`, which starts a fresh noninteractive Bash-compatible managed interpreter for each call. `native` is reserved and rejected during validation; configuration never silently substitutes another backend. The backend is validated and hot-reloaded with the rest of `[shell]`."#;

const NATIVE_EXECUTABLE_GUIDE: &str = r#"`shell.native_executable` is an optional executable path for the reserved native backend. It must be a nonempty string without NUL. The `native` backend is not accepted today, so this value is validated but has no effect with the `managed` backend and does not trigger a fallback or substitution. It is not home-expanded."#;

const PROFILE_GUIDE: &str = r#"`load_profile` loads trusted system and user login profiles before agent input; `load_bashrc` loads the user bashrc before agent input. Both settle before the agent command runs, using trusted home paths independent of the agent's working directory.

Startup scripts run as user code without per-operation approval. That exemption never extends to functions, aliases, traps, or sourced code invoked by agent input, which are authorized as shell operations. A call keeps the startup policy captured when it starts; reloads affect later calls.

Synthetic example (illustrative only), disabling both startup sources for a minimal environment:

```toml
[shell]
load_profile = false
load_bashrc = false
```"#;

const POLICY_GUIDE: &str = r#"Shell operations are authorized in order: user `execute_policy` rules first, then conservative built-in allow rules, then `default_action` for unmatched operations. The first matching rule wins at each stage. Rules match expanded operation tokens case-sensitively, not concatenated shell source. Nested commands, substitutions, pipelines, and redirects are evaluated independently.

`default_action` is the fallback `allow`, `deny`, or `ask`. To deny or ask for a built-in-allowed operation, add a matching user rule: all user rules are evaluated before the built-in allows, so an explicit user rule overrides a built-in allow. Built-in allows cover simple builtins `pwd`, `echo`, `true`, `false`, workspace-local `cd`, ordinary variable exports, and no-argument `ls`, `uname`, and `whoami` at fixed trusted system paths; they never match arbitrary PATH entries or same-named functions.

Each `execute_policy` rule accepts only:
- `kind` (required): `external`, `builtin`, `function`, `source`, or `redirect`
- `target` (required nonempty string): expanded command name, resolved external path, or file target
- `args` (optional array of strings): omitted matches any arguments; empty matches only zero arguments; in glob mode a final standalone `**` matches the remaining arguments
- `match` (optional): `exact` (default) or `glob`; glob supports `*` and `?` within one token
- `action` (required): `allow`, `deny`, or `ask`

An `exact` external target must be an absolute resolved path. No rule can bypass workspace boundaries, cancellation, or scope limits.

Synthetic example (illustrative only), allowing one external command family while overriding the built-in allow for `cd`:

```toml
[shell]
default_action = "deny"

[[shell.execute_policy]]
kind = "external"
target = "/opt/example/bin/example-tool"
args = ["status", "**"]
match = "glob"
action = "allow"

[[shell.execute_policy]]
kind = "builtin"
target = "cd"
action = "ask"
```"#;

/// Owner-bound shell configuration registration and exact-candidate evaluation.
#[derive(Clone)]
pub(crate) struct ShellOwnerBindings {
    registry: Arc<BindingRegistry>,
    registration: OwnerRegistration,
    context: Arc<rcode_core::ConfigResolutionContext>,
}

impl ShellOwnerBindings {
    pub(crate) fn verify(&self) -> Result<BindingGraph, BindingGraphError> {
        self.registry.verify()
    }

    pub(crate) fn evaluate(
        &self,
        graph: &BindingGraph,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<ShellConfig> {
        shell_config::check_section_shape(&snapshot)?;
        let evaluation = self.registration.evaluation(graph, snapshot)?;
        Ok(ShellConfig {
            enabled: *evaluation.get(&ENABLED_FINAL)?,
            backend: (*evaluation.get(&BACKEND_FINAL)?).clone(),
            native_executable: (*evaluation.get(&NATIVE_EXECUTABLE_FINAL)?).clone(),
            load_profile: *evaluation.get(&LOAD_PROFILE_FINAL)?,
            load_bashrc: *evaluation.get(&LOAD_BASHRC_FINAL)?,
            default_action: *evaluation.get(&DEFAULT_ACTION_FINAL)?,
            execute_policy: (*evaluation.get(&EXECUTE_POLICY_FINAL)?).clone(),
        })
    }

    /// Resolves the raw candidate into typed configuration using the same parsers as evaluation,
    /// reporting the first independently actionable field diagnostic.
    pub(crate) fn diagnose(
        &self,
        snapshot: &ConfigSnapshot,
    ) -> Result<ShellConfig, ConfigDiagnostic> {
        match snapshot.raw_section(NAMESPACE) {
            None => Ok(ShellConfig::default()),
            Some(section) => {
                shell_config::parse_section_diagnostic(section, self.context.as_ref())
            }
        }
    }

    pub(crate) fn evaluate_snapshot(
        &self,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<ShellConfig> {
        let graph = self.verify().map_err(|error| {
            let diagnostic = error.diagnostic(NAMESPACE);
            CoreError::Config(format!("{diagnostic} ({})", diagnostic.code()))
        })?;
        self.evaluate(&graph, snapshot)
    }
}

pub(crate) fn register(
    scope: &Scope,
    context: &rcode_core::ConfigResolutionContext,
) -> CoreResult<ShellOwnerBindings> {
    let registry = scope
        .get_or_init_service::<BindingRegistry, _>(|| Arc::new(BindingRegistry::new()));
    let registration = registry.register_owner(declaration());

    register_field(
        &registration,
        context,
        ENABLED_FIELD,
        ENABLED_DEFAULT,
        ENABLED_FINAL,
        default_enabled,
        resolve_enabled,
    )?;
    register_field(
        &registration,
        context,
        BACKEND_FIELD,
        BACKEND_DEFAULT,
        BACKEND_FINAL,
        default_backend,
        resolve_backend,
    )?;
    register_field(
        &registration,
        context,
        NATIVE_EXECUTABLE_FIELD,
        NATIVE_EXECUTABLE_DEFAULT,
        NATIVE_EXECUTABLE_FINAL,
        default_native_executable,
        resolve_native_executable,
    )?;
    register_field(
        &registration,
        context,
        LOAD_PROFILE_FIELD,
        LOAD_PROFILE_DEFAULT,
        LOAD_PROFILE_FINAL,
        default_load_profile,
        resolve_load_profile,
    )?;
    register_field(
        &registration,
        context,
        LOAD_BASHRC_FIELD,
        LOAD_BASHRC_DEFAULT,
        LOAD_BASHRC_FINAL,
        default_load_bashrc,
        resolve_load_bashrc,
    )?;
    register_field(
        &registration,
        context,
        DEFAULT_ACTION_FIELD,
        DEFAULT_ACTION_DEFAULT,
        DEFAULT_ACTION_FINAL,
        default_default_action,
        resolve_default_action,
    )?;
    register_field(
        &registration,
        context,
        EXECUTE_POLICY_FIELD,
        EXECUTE_POLICY_DEFAULT,
        EXECUTE_POLICY_FINAL,
        default_execute_policy,
        resolve_execute_policy,
    )?;

    register_presentations(&registration)?;
    register_presentation_hook(scope, Arc::clone(&registry), registration.clone())?;

    Ok(ShellOwnerBindings {
        registry,
        registration,
        context: Arc::new(copy_context(context)),
    })
}

fn declaration() -> OwnerDeclaration {
    OwnerDeclaration::new(
        "shell",
        NAMESPACE,
        "shell.config.validate",
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Reject,
        vec![
            field_declaration(
                ENABLED_FIELD,
                ENABLED_PATH,
                ENABLED_FINAL,
                ENABLED_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                BACKEND_FIELD,
                BACKEND_PATH,
                BACKEND_FINAL,
                BACKEND_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                NATIVE_EXECUTABLE_FIELD,
                NATIVE_EXECUTABLE_PATH,
                NATIVE_EXECUTABLE_FINAL,
                NATIVE_EXECUTABLE_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                LOAD_PROFILE_FIELD,
                LOAD_PROFILE_PATH,
                LOAD_PROFILE_FINAL,
                LOAD_PROFILE_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                LOAD_BASHRC_FIELD,
                LOAD_BASHRC_PATH,
                LOAD_BASHRC_FINAL,
                LOAD_BASHRC_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                DEFAULT_ACTION_FIELD,
                DEFAULT_ACTION_PATH,
                DEFAULT_ACTION_FINAL,
                DEFAULT_ACTION_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                EXECUTE_POLICY_FIELD,
                EXECUTE_POLICY_PATH,
                EXECUTE_POLICY_FINAL,
                EXECUTE_POLICY_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
        ],
    )
}

fn default_enabled(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(ShellConfig::default().enabled)
}

fn default_backend(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<String> {
    Ok(ShellConfig::default().backend)
}

fn default_native_executable(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<Option<PathBuf>> {
    Ok(ShellConfig::default().native_executable)
}

fn default_load_profile(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(ShellConfig::default().load_profile)
}

fn default_load_bashrc(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(ShellConfig::default().load_bashrc)
}

fn default_default_action(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<ShellAction> {
    Ok(ShellConfig::default().default_action)
}

fn default_execute_policy(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<Vec<ShellRule>> {
    Ok(ShellConfig::default().execute_policy)
}

fn resolve_enabled(candidate: &Candidate<'_>, inputs: &DeclaredInputs<'_>) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &ENABLED_FIELD,
        &ENABLED_DEFAULT,
        shell_config::parse_bool,
    )
}

fn resolve_backend(candidate: &Candidate<'_>, inputs: &DeclaredInputs<'_>) -> CoreResult<String> {
    resolve_field(
        candidate,
        inputs,
        &BACKEND_FIELD,
        &BACKEND_DEFAULT,
        shell_config::parse_backend,
    )
}

fn resolve_native_executable(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<PathBuf>> {
    resolve_field(
        candidate,
        inputs,
        &NATIVE_EXECUTABLE_FIELD,
        &NATIVE_EXECUTABLE_DEFAULT,
        shell_config::parse_native_executable,
    )
}

fn resolve_load_profile(candidate: &Candidate<'_>, inputs: &DeclaredInputs<'_>) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &LOAD_PROFILE_FIELD,
        &LOAD_PROFILE_DEFAULT,
        shell_config::parse_bool,
    )
}

fn resolve_load_bashrc(candidate: &Candidate<'_>, inputs: &DeclaredInputs<'_>) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &LOAD_BASHRC_FIELD,
        &LOAD_BASHRC_DEFAULT,
        shell_config::parse_bool,
    )
}

fn resolve_default_action(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<ShellAction> {
    resolve_field(
        candidate,
        inputs,
        &DEFAULT_ACTION_FIELD,
        &DEFAULT_ACTION_DEFAULT,
        shell_config::parse_default_action,
    )
}

fn resolve_execute_policy(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Vec<ShellRule>> {
    resolve_field(
        candidate,
        inputs,
        &EXECUTE_POLICY_FIELD,
        &EXECUTE_POLICY_DEFAULT,
        shell_config::parse_execute_policy,
    )
}

fn register_presentations(registration: &OwnerRegistration) -> CoreResult<()> {
    register_presentation(
        registration,
        ENABLED_PRESENTATION,
        "enable the built-in shell tool",
        Some(ENABLED_GUIDE),
        Some(InputSyntax::Bool),
        ENABLED_FIELD,
        ENABLED_DEFAULT,
        ENABLED_FINAL,
    )?;
    register_presentation(
        registration,
        BACKEND_PRESENTATION,
        "select the shell execution backend",
        Some(BACKEND_GUIDE),
        Some(InputSyntax::Enum(BACKEND_SYNTAX)),
        BACKEND_FIELD,
        BACKEND_DEFAULT,
        BACKEND_FINAL,
    )?;
    register_presentation(
        registration,
        NATIVE_EXECUTABLE_PRESENTATION,
        "select the executable for the native shell backend",
        Some(NATIVE_EXECUTABLE_GUIDE),
        Some(InputSyntax::ConstrainedString("nonempty executable path without NUL")),
        NATIVE_EXECUTABLE_FIELD,
        NATIVE_EXECUTABLE_DEFAULT,
        NATIVE_EXECUTABLE_FINAL,
    )?;
    register_presentation(
        registration,
        LOAD_PROFILE_PRESENTATION,
        "load trusted login profiles before agent input",
        Some(PROFILE_GUIDE),
        Some(InputSyntax::Bool),
        LOAD_PROFILE_FIELD,
        LOAD_PROFILE_DEFAULT,
        LOAD_PROFILE_FINAL,
    )?;
    register_presentation(
        registration,
        LOAD_BASHRC_PRESENTATION,
        "load the user bashrc before agent input",
        Some(PROFILE_GUIDE),
        Some(InputSyntax::Bool),
        LOAD_BASHRC_FIELD,
        LOAD_BASHRC_DEFAULT,
        LOAD_BASHRC_FINAL,
    )?;
    register_presentation(
        registration,
        DEFAULT_ACTION_PRESENTATION,
        "choose the action for shell operations without a matching rule",
        Some(POLICY_GUIDE),
        Some(InputSyntax::Enum(ACTION_SYNTAX)),
        DEFAULT_ACTION_FIELD,
        DEFAULT_ACTION_DEFAULT,
        DEFAULT_ACTION_FINAL,
    )?;
    register_presentation(
        registration,
        EXECUTE_POLICY_PRESENTATION,
        "allow, deny, or ask shell operations by ordered rule",
        Some(POLICY_GUIDE),
        Some(EXECUTE_POLICY_SYNTAX),
        EXECUTE_POLICY_FIELD,
        EXECUTE_POLICY_DEFAULT,
        EXECUTE_POLICY_FINAL,
    )
}

fn register_presentation_hook(
    scope: &Scope,
    registry: Arc<BindingRegistry>,
    owner: OwnerRegistration,
) -> CoreResult<()> {
    scope.hooks().register(
        &CONFIG_CONTRACT_PRESENTATION,
        1,
        move |_scope, batch: &mut PresentationBatch| {
            let registry = Arc::clone(&registry);
            let owner = owner.clone();
            Box::pin(async move {
                registry
                    .verify()
                    .map_err(|error| CoreError::Config(error.diagnostic(NAMESPACE).to_string()))?;
                batch.for_owner(&owner, |payload: &mut ConfigPresentationPayload| {
                    present(payload, &owner)
                })?;
                Ok(HookOutcome::Continue)
            })
        },
    )
}

fn present(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
) -> CoreResult<()> {
    let selected = *payload.request().metadata.key();
    if selected == ENABLED_PRESENTATION {
        return project_field(
            payload,
            owner,
            ENABLED_PRESENTATION,
            ENABLED_FIELD,
            ENABLED_DEFAULT,
            ENABLED_FINAL,
            project_bool,
        );
    }
    if selected == BACKEND_PRESENTATION {
        return project_field(
            payload,
            owner,
            BACKEND_PRESENTATION,
            BACKEND_FIELD,
            BACKEND_DEFAULT,
            BACKEND_FINAL,
            project_string,
        );
    }
    if selected == NATIVE_EXECUTABLE_PRESENTATION {
        return project_field(
            payload,
            owner,
            NATIVE_EXECUTABLE_PRESENTATION,
            NATIVE_EXECUTABLE_FIELD,
            NATIVE_EXECUTABLE_DEFAULT,
            NATIVE_EXECUTABLE_FINAL,
            project_optional_path,
        );
    }
    if selected == LOAD_PROFILE_PRESENTATION {
        return project_field(
            payload,
            owner,
            LOAD_PROFILE_PRESENTATION,
            LOAD_PROFILE_FIELD,
            LOAD_PROFILE_DEFAULT,
            LOAD_PROFILE_FINAL,
            project_bool,
        );
    }
    if selected == LOAD_BASHRC_PRESENTATION {
        return project_field(
            payload,
            owner,
            LOAD_BASHRC_PRESENTATION,
            LOAD_BASHRC_FIELD,
            LOAD_BASHRC_DEFAULT,
            LOAD_BASHRC_FINAL,
            project_bool,
        );
    }
    if selected == DEFAULT_ACTION_PRESENTATION {
        return project_field(
            payload,
            owner,
            DEFAULT_ACTION_PRESENTATION,
            DEFAULT_ACTION_FIELD,
            DEFAULT_ACTION_DEFAULT,
            DEFAULT_ACTION_FINAL,
            project_action,
        );
    }
    if selected == EXECUTE_POLICY_PRESENTATION {
        return project_field(
            payload,
            owner,
            EXECUTE_POLICY_PRESENTATION,
            EXECUTE_POLICY_FIELD,
            EXECUTE_POLICY_DEFAULT,
            EXECUTE_POLICY_FINAL,
            project_rules,
        );
    }
    Ok(())
}

fn project_bool(value: &bool) -> SafeDisplayValue {
    SafeDisplayValue::boolean(*value)
}

fn project_string(value: &String) -> SafeDisplayValue {
    SafeDisplayValue::string(value.clone())
}

fn project_optional_path(value: &Option<PathBuf>) -> SafeDisplayValue {
    value.as_ref().map_or_else(SafeDisplayValue::absent, |path| {
        SafeDisplayValue::string(path.to_string_lossy().into_owned())
    })
}

fn project_action(value: &ShellAction) -> SafeDisplayValue {
    SafeDisplayValue::string(shell_config::action_name(value))
}

fn project_rules(value: &Vec<ShellRule>) -> SafeDisplayValue {
    SafeDisplayValue::array(value.iter().map(project_rule).collect())
}

fn project_rule(rule: &ShellRule) -> SafeDisplayValue {
    let args = match &rule.args {
        Some(args) => SafeDisplayValue::array(
            args.iter()
                .map(|argument| SafeDisplayValue::string(argument.clone()))
                .collect(),
        ),
        None => SafeDisplayValue::absent(),
    };
    SafeDisplayValue::inline_table(vec![
        (
            "kind".to_string(),
            SafeDisplayValue::string(shell_config::operation_kind_name(&rule.kind)),
        ),
        (
            "target".to_string(),
            SafeDisplayValue::string(rule.target.clone()),
        ),
        ("args".to_string(), args),
        (
            "match".to_string(),
            SafeDisplayValue::string(shell_config::match_mode_name(&rule.match_mode)),
        ),
        (
            "action".to_string(),
            SafeDisplayValue::string(shell_config::action_name(&rule.action)),
        ),
    ])
}

/// Registers the atomic hot-reload validation gate for the `"shell"` namespace.
///
/// Spec: TOOL-API-02, CTR-INV-04
pub(crate) fn register_validation(
    scope: &Scope,
    owner: ShellOwnerBindings,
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
    owner: &ShellOwnerBindings,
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
                    "check the shell configuration bindings",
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

/// Loads the active `"shell"` section, falling back to built-in defaults.
///
/// Spec: TOOL-API-01, TOOL-API-02
pub(crate) fn load(
    owner: &ShellOwnerBindings,
    snapshot: Arc<ConfigSnapshot>,
) -> CoreResult<ShellConfig> {
    owner.evaluate_snapshot(snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_config_contract::{
        ApplyTiming, DisclosurePolicy, PersistenceSensitivity,
    };
    use rcode_core::{ConfigDocument, Scope};
    use rcode_protocol::{ShellMatch, ShellOperationKind};
    use serde_json::{json, Value};

    fn scope(section: Option<Value>) -> Scope {
        let mut document = ConfigDocument::new();
        if let Some(section) = section {
            document.insert(NAMESPACE.to_string(), section);
        }
        Scope::new_root(document)
    }

    fn owner(scope: &Scope) -> ShellOwnerBindings {
        register(scope, &rcode_core::ConfigResolutionContext::new(None))
            .expect("shell owner bindings register")
    }

    fn complete_section() -> Value {
        json!({
            "enabled": true,
            "backend": "managed",
            "load_profile": true,
            "load_bashrc": true,
            "default_action": "ask",
            "execute_policy": [],
        })
    }

    #[test]
    fn owner_facts_resolve_defaults_and_typed_rule_lists() {
        let absent_scope = scope(None);
        let owner = owner(&absent_scope);
        let defaults = owner
            .evaluate_snapshot(absent_scope.config())
            .expect("absent section resolves owner defaults");
        assert!(defaults.enabled);
        assert_eq!(defaults.backend, "managed");
        assert_eq!(defaults.native_executable, None);
        assert!(defaults.load_profile);
        assert!(defaults.load_bashrc);
        assert_eq!(defaults.default_action, ShellAction::Ask);
        assert!(defaults.execute_policy.is_empty());
        assert!(defaults.validate().is_ok());

        let configured_scope = scope(Some(json!({
            "enabled": false,
            "native_executable": "/opt/bash",
            "load_profile": false,
            "load_bashrc": false,
            "default_action": "deny",
            "execute_policy": [
                { "kind": "external", "target": "/bin/echo", "args": ["hi"], "action": "allow" },
                { "kind": "builtin", "target": "cd", "match": "glob", "action": "ask" }
            ]
        })));
        let configured = owner
            .evaluate_snapshot(configured_scope.config())
            .expect("configured shell section resolves");
        assert!(!configured.enabled);
        assert_eq!(configured.backend, "managed");
        assert_eq!(configured.native_executable, Some(PathBuf::from("/opt/bash")));
        assert!(!configured.load_profile);
        assert!(!configured.load_bashrc);
        assert_eq!(configured.default_action, ShellAction::Deny);
        assert_eq!(configured.execute_policy.len(), 2);
        assert_eq!(configured.execute_policy[0].kind, ShellOperationKind::External);
        assert_eq!(
            configured.execute_policy[0].args,
            Some(vec!["hi".to_string()])
        );
        assert_eq!(configured.execute_policy[1].kind, ShellOperationKind::Builtin);
        assert_eq!(configured.execute_policy[1].match_mode, ShellMatch::Glob);
        assert!(configured.validate().is_ok());

        let minimal_scope = scope(Some(json!({ "enabled": true })));
        let minimal = owner
            .evaluate_snapshot(minimal_scope.config())
            .expect("partial section fills defaults");
        assert_eq!(minimal.backend, "managed");
        assert!(minimal.load_profile);
        assert_eq!(minimal.default_action, ShellAction::Ask);

        for unknown in [
            json!({ "enabled": true, "unexpected": 1 }),
            json!({ "unexpected": 1 }),
        ] {
            let unknown_scope = scope(Some(unknown));
            assert!(owner.evaluate_snapshot(unknown_scope.config()).is_err());
        }
        let null_scope = scope(Some(Value::Null));
        assert!(owner.evaluate_snapshot(null_scope.config()).is_err());
    }

    #[test]
    fn owner_facts_keep_defaults_for_complete_section() {
        let complete_scope = scope(Some(complete_section()));
        let owner = owner(&complete_scope);
        let complete = owner
            .evaluate_snapshot(complete_scope.config())
            .expect("complete section resolves");
        assert_eq!(complete, ShellConfig::default());
    }

    #[tokio::test]
    async fn hook_reports_owner_diagnostics_for_invalid_candidates() {
        let hook_scope = Scope::new_root(ConfigDocument::new());
        let owner = owner(&hook_scope);
        let invalid_cases = [
            (json!({ "enabled": "true" }), "enabled", "invalid_type"),
            (json!({ "backend": "native" }), "backend", "unsupported"),
            (json!({ "backend": "other" }), "backend", "invalid_value"),
            (json!({ "native_executable": "" }), "native_executable", "invalid_value"),
            (json!({ "default_action": "permit" }), "default_action", "invalid_value"),
            (json!({ "execute_policy": [{ "kind": "external", "target": "/bin/echo" }] }), "execute_policy", "invalid_value"),
            (json!({ "execute_policy": [{ "kind": "bogus", "target": "x", "action": "allow" }] }), "execute_policy", "invalid_value"),
            (json!({ "execute_policy": [{ "kind": "external", "target": "/bin/echo", "action": "allow", "extra": 1 }] }), "execute_policy", "unknown_field"),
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
            json!({
                "enabled": false,
                "execute_policy": [
                    { "kind": "external", "target": "/bin/echo", "args": [], "action": "allow" }
                ]
            }),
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
    fn shell_policy_syntax_distinguishes_optional_arguments_and_required_fields() {
        // Spec: TOOL-API-02, CQC-API-02
        let scope = scope(None);
        let owner = owner(&scope);
        let metadata = owner.registry.presentation_metadata().expect("verified metadata");
        let syntax = metadata.iter().find(|item| item.key().name() == "shell.execute_policy").unwrap().syntax();
        let Some(InputSyntax::Array(array)) = syntax else { panic!("expected array"); };
        let InputSyntax::Object(object) = array.items else { panic!("expected object"); };
        assert_eq!(object.unknown_fields, UnknownFields::Reject);
        assert_eq!(object.fields.iter().filter(|field| field.required).map(|field| field.name).collect::<Vec<_>>(), ["kind", "target", "action"]);
        assert!(object.fields.iter().any(|field| field.name == "args" && !field.required && matches!(field.syntax, InputSyntax::Array(array) if array.items == InputSyntax::String)));
        assert_eq!(metadata.iter().find(|item| item.key().name() == "shell.backend").unwrap().syntax(), Some(InputSyntax::Enum(&["managed"])));
    }

    #[test]
    fn shell_owner_fields_and_presentation_metadata_are_stable() {
        let declaration = declaration();
        assert_eq!(declaration.owner, "shell");
        assert_eq!(declaration.namespace, NAMESPACE);
        assert_eq!(declaration.validator_id, "shell.config.validate");
        assert_eq!(declaration.fields.len(), 7);
        assert_eq!(declaration.partial_section, PartialSection::FillFieldDefaults);
        assert_eq!(declaration.unknown_fields, UnknownFields::Reject);
        assert!(declaration.fields.iter().all(|field| {
            field.apply == ApplyTiming::NextUse
                && field.absent == FieldAbsent::DefaultFact
                && field.restart.is_none()
                && field.disclosure == DisclosurePolicy::OwnerSafeProjection
                && field.persistence_sensitivity == PersistenceSensitivity::Ordinary
        }));

        let scope = scope(None);
        let owner = owner(&scope);
        let metadata = owner
            .registry
            .presentation_metadata()
            .expect("verified safe presentation metadata");
        assert_eq!(metadata.len(), declaration.fields.len());
        assert!(metadata.iter().all(|item| item.restart_paths().is_empty()));
        let syntax = |name: &str| {
            metadata
                .iter()
                .find(|item| item.key().name() == name)
                .expect("presentation metadata")
                .syntax()
        };
        assert!(matches!(syntax("shell.enabled"), Some(InputSyntax::Bool)));
        assert!(matches!(
            syntax("shell.backend"),
            Some(InputSyntax::Enum(values)) if values == BACKEND_SYNTAX
        ));
        assert!(matches!(
            syntax("shell.native_executable"),
            Some(InputSyntax::ConstrainedString(_))
        ));
        assert!(matches!(syntax("shell.load_profile"), Some(InputSyntax::Bool)));
        assert!(matches!(syntax("shell.load_bashrc"), Some(InputSyntax::Bool)));
        assert!(matches!(
            syntax("shell.default_action"),
            Some(InputSyntax::Enum(values)) if values == ACTION_SYNTAX
        ));
        assert_eq!(syntax("shell.execute_policy"), Some(EXECUTE_POLICY_SYNTAX));
    }

    #[tokio::test]
    async fn default_only_presentation_uses_shell_owner_defaults() {
        use rcode_config_contract::{
            Disclosure, PresentationEvidence, PresentationInput, PresentationRequest,
            PresentationView,
        };

        let root_scope = scope(None);
        let owner = owner(&root_scope);
        let snapshot = root_scope.config();
        let metadata = owner
            .registry
            .presentation_metadata()
            .expect("verified presentation metadata");
        let entries = [
            "shell.enabled",
            "shell.backend",
            "shell.native_executable",
            "shell.load_profile",
            "shell.load_bashrc",
            "shell.default_action",
            "shell.execute_policy",
        ]
        .into_iter()
        .map(|name| {
            let metadata = metadata
                .iter()
                .find(|metadata| metadata.key().name() == name)
                .expect("selected metadata")
                .clone();
            (
                PresentationRequest {
                    view: PresentationView::Effective,
                    metadata,
                },
                PresentationInput::from_selected_view(
                    PresentationView::Effective,
                    snapshot.clone(),
                    PresentationEvidence::unknown(),
                ),
            )
        })
        .collect();
        let rows = PresentationBatch::new(entries, owner.registry.verify().unwrap())
            .expect("default-only batch")
            .dispatch(&root_scope)
            .await
            .expect("default-only dispatch");
        assert_eq!(rows.len(), 7);
        let row = |name: &str| {
            rows.iter()
                .find(|row| row.key.name() == name)
                .expect("default-only row")
        };
        assert_eq!(
            row("shell.enabled").default,
            Disclosure::Known(Some(SafeDisplayValue::boolean(true)))
        );
        assert_eq!(
            row("shell.backend").default,
            Disclosure::Known(Some(SafeDisplayValue::string("managed")))
        );
        assert_eq!(
            row("shell.native_executable").default,
            Disclosure::Known(Some(SafeDisplayValue::absent()))
        );
        assert_eq!(
            row("shell.load_profile").default,
            Disclosure::Known(Some(SafeDisplayValue::boolean(true)))
        );
        assert_eq!(
            row("shell.load_bashrc").default,
            Disclosure::Known(Some(SafeDisplayValue::boolean(true)))
        );
        assert_eq!(
            row("shell.default_action").default,
            Disclosure::Known(Some(SafeDisplayValue::string("ask")))
        );
        assert_eq!(
            row("shell.execute_policy").default,
            Disclosure::Known(Some(SafeDisplayValue::array(Vec::new())))
        );
        for row in &rows {
            assert_eq!(row.effective, Disclosure::Withheld);
            assert_eq!(row.apply, Disclosure::Withheld);
            assert_eq!(row.pending, Disclosure::Withheld);
            assert_eq!(row.origin, Disclosure::Withheld);
            assert_eq!(row.source, Disclosure::Withheld);
        }
    }

    #[test]
    fn rule_presentation_keeps_token_fields_and_absent_args_marker() {
        let rule = ShellRule {
            kind: ShellOperationKind::External,
            target: "/bin/echo".to_string(),
            args: None,
            match_mode: ShellMatch::Exact,
            action: ShellAction::Allow,
        };
        let rendered = project_rule(&rule);
        let entries = rendered.table_entries().expect("inline table");
        let entry = |key: &str| {
            entries
                .iter()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value.as_str().to_string())
                .expect("rule field")
        };
        assert_eq!(entry("kind"), "\"external\"");
        assert_eq!(entry("target"), "\"/bin/echo\"");
        assert_eq!(entry("args"), "absent");
        assert_eq!(entry("match"), "\"exact\"");
        assert_eq!(entry("action"), "\"allow\"");
    }
}
