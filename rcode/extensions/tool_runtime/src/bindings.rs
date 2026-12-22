use crate::config::{self, ToolRuntimeConfig, NAMESPACE};
use rcode_config_contract::{
    ApplyTiming, BindingGraph, BindingGraphError, BindingRegistry, Candidate, Compute,
    ConfigPresentationPayload, DeclaredInputs, Disclosure, DisclosurePolicy, FactDeclaration,
    FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, InputDeclaration,
    InputSyntax, OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity,
    PresentationBatch, PresentationDeclaration, PresentationKey, PresentationRow,
    SafeDisplayValue, SectionAbsent,
    SectionNull, UnknownFields, CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigResolutionContext, ConfigSnapshot, CoreError,
    CoreResult, HookOutcome, Scope,
};
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;

const WORKSPACE_ROOT_FIELD: FieldKey = FieldKey::new("workspace_root");
const DEFAULT_TIMEOUT_MS_FIELD: FieldKey = FieldKey::new("default_timeout_ms");
const BGTASK_AUTO_AFTER_MS_FIELD: FieldKey = FieldKey::new("bgtask_auto_after_ms");
const BGTASK_WAKE_DELAY_MS_FIELD: FieldKey = FieldKey::new("bgtask_wake_delay_ms");
const MAX_OUTPUT_BYTES_FIELD: FieldKey = FieldKey::new("max_output_bytes");
const ALLOWED_COMMANDS_FIELD: FieldKey = FieldKey::new("allowed_commands");
const MAX_PARALLEL_CALLS_FIELD: FieldKey = FieldKey::new("max_parallel_calls");
const ENABLE_BUILTIN_FS_FIELD: FieldKey = FieldKey::new("enable_builtin_fs");
const ENABLE_BUILTIN_COMMAND_FIELD: FieldKey = FieldKey::new("enable_builtin_command");
const ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD: FieldKey =
    FieldKey::new("enable_builtin_subagent_tool");
const ENABLE_CUSTOM_SUBAGENT_FIELD: FieldKey = FieldKey::new("enable_custom_subagent");

const DECLARED_FIELDS: [FieldKey; 11] = [
    WORKSPACE_ROOT_FIELD,
    DEFAULT_TIMEOUT_MS_FIELD,
    BGTASK_AUTO_AFTER_MS_FIELD,
    BGTASK_WAKE_DELAY_MS_FIELD,
    MAX_OUTPUT_BYTES_FIELD,
    ALLOWED_COMMANDS_FIELD,
    MAX_PARALLEL_CALLS_FIELD,
    ENABLE_BUILTIN_FS_FIELD,
    ENABLE_BUILTIN_COMMAND_FIELD,
    ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD,
    ENABLE_CUSTOM_SUBAGENT_FIELD,
];

const WORKSPACE_ROOT_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "workspace_root"]);
const DEFAULT_TIMEOUT_MS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "default_timeout_ms"]);
const BGTASK_AUTO_AFTER_MS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "bgtask_auto_after_ms"]);
const BGTASK_WAKE_DELAY_MS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "bgtask_wake_delay_ms"]);
const MAX_OUTPUT_BYTES_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "max_output_bytes"]);
const ALLOWED_COMMANDS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "allowed_commands"]);
const MAX_PARALLEL_CALLS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "max_parallel_calls"]);
const ENABLE_BUILTIN_FS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "enable_builtin_fs"]);
const ENABLE_BUILTIN_COMMAND_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "enable_builtin_command"]);
const ENABLE_BUILTIN_SUBAGENT_TOOL_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "enable_builtin_subagent_tool"]);
const ENABLE_CUSTOM_SUBAGENT_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "enable_custom_subagent"]);

const WORKSPACE_ROOT_DEFAULT: FactKey<PathBuf> =
    FactKey::new("tool_runtime.owner_default.workspace_root");
const DEFAULT_TIMEOUT_MS_DEFAULT: FactKey<u64> =
    FactKey::new("tool_runtime.owner_default.default_timeout_ms");
const BGTASK_AUTO_AFTER_MS_DEFAULT: FactKey<u64> =
    FactKey::new("tool_runtime.owner_default.bgtask_auto_after_ms");
const BGTASK_WAKE_DELAY_MS_DEFAULT: FactKey<u64> =
    FactKey::new("tool_runtime.owner_default.bgtask_wake_delay_ms");
const MAX_OUTPUT_BYTES_DEFAULT: FactKey<usize> =
    FactKey::new("tool_runtime.owner_default.max_output_bytes");
const ALLOWED_COMMANDS_DEFAULT: FactKey<Vec<String>> =
    FactKey::new("tool_runtime.owner_default.allowed_commands");
const MAX_PARALLEL_CALLS_DEFAULT: FactKey<usize> =
    FactKey::new("tool_runtime.owner_default.max_parallel_calls");
const ENABLE_BUILTIN_FS_DEFAULT: FactKey<bool> =
    FactKey::new("tool_runtime.owner_default.enable_builtin_fs");
const ENABLE_BUILTIN_COMMAND_DEFAULT: FactKey<bool> =
    FactKey::new("tool_runtime.owner_default.enable_builtin_command");
const ENABLE_BUILTIN_SUBAGENT_TOOL_DEFAULT: FactKey<bool> =
    FactKey::new("tool_runtime.owner_default.enable_builtin_subagent_tool");
const ENABLE_CUSTOM_SUBAGENT_DEFAULT: FactKey<bool> =
    FactKey::new("tool_runtime.owner_default.enable_custom_subagent");

const WORKSPACE_ROOT_FINAL: FactKey<PathBuf> =
    FactKey::new("tool_runtime.owner_value.workspace_root");
const DEFAULT_TIMEOUT_MS_FINAL: FactKey<u64> =
    FactKey::new("tool_runtime.owner_value.default_timeout_ms");
const BGTASK_AUTO_AFTER_MS_FINAL: FactKey<u64> =
    FactKey::new("tool_runtime.owner_value.bgtask_auto_after_ms");
const BGTASK_WAKE_DELAY_MS_FINAL: FactKey<u64> =
    FactKey::new("tool_runtime.owner_value.bgtask_wake_delay_ms");
const MAX_OUTPUT_BYTES_FINAL: FactKey<usize> =
    FactKey::new("tool_runtime.owner_value.max_output_bytes");
const ALLOWED_COMMANDS_FINAL: FactKey<Vec<String>> =
    FactKey::new("tool_runtime.owner_value.allowed_commands");
const MAX_PARALLEL_CALLS_FINAL: FactKey<usize> =
    FactKey::new("tool_runtime.owner_value.max_parallel_calls");
const ENABLE_BUILTIN_FS_FINAL: FactKey<bool> =
    FactKey::new("tool_runtime.owner_value.enable_builtin_fs");
const ENABLE_BUILTIN_COMMAND_FINAL: FactKey<bool> =
    FactKey::new("tool_runtime.owner_value.enable_builtin_command");
const ENABLE_BUILTIN_SUBAGENT_TOOL_FINAL: FactKey<bool> =
    FactKey::new("tool_runtime.owner_value.enable_builtin_subagent_tool");
const ENABLE_CUSTOM_SUBAGENT_FINAL: FactKey<bool> =
    FactKey::new("tool_runtime.owner_value.enable_custom_subagent");

const WORKSPACE_ROOT_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.workspace_root", WORKSPACE_ROOT_PATH);
const DEFAULT_TIMEOUT_MS_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.default_timeout_ms", DEFAULT_TIMEOUT_MS_PATH);
const BGTASK_AUTO_AFTER_MS_PRESENTATION: PresentationKey = PresentationKey::new(
    "tool_runtime.bgtask_auto_after_ms",
    BGTASK_AUTO_AFTER_MS_PATH,
);
const BGTASK_WAKE_DELAY_MS_PRESENTATION: PresentationKey = PresentationKey::new(
    "tool_runtime.bgtask_wake_delay_ms",
    BGTASK_WAKE_DELAY_MS_PATH,
);
const MAX_OUTPUT_BYTES_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.max_output_bytes", MAX_OUTPUT_BYTES_PATH);
const ALLOWED_COMMANDS_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.allowed_commands", ALLOWED_COMMANDS_PATH);
const MAX_PARALLEL_CALLS_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.max_parallel_calls", MAX_PARALLEL_CALLS_PATH);
const ENABLE_BUILTIN_FS_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.enable_builtin_fs", ENABLE_BUILTIN_FS_PATH);
const ENABLE_BUILTIN_COMMAND_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.enable_builtin_command", ENABLE_BUILTIN_COMMAND_PATH);
const ENABLE_BUILTIN_SUBAGENT_TOOL_PRESENTATION: PresentationKey = PresentationKey::new(
    "tool_runtime.enable_builtin_subagent_tool",
    ENABLE_BUILTIN_SUBAGENT_TOOL_PATH,
);
const ENABLE_CUSTOM_SUBAGENT_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.enable_custom_subagent", ENABLE_CUSTOM_SUBAGENT_PATH);

#[derive(Clone)]
pub(crate) struct OwnerBindings {
    registry: Arc<BindingRegistry>,
    registration: OwnerRegistration,
    context: Arc<ConfigResolutionContext>,
}

impl OwnerBindings {
    pub(crate) fn verify(&self) -> Result<BindingGraph, BindingGraphError> {
        self.registry.verify()
    }

    pub(crate) fn evaluate(
        &self,
        graph: &BindingGraph,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<ToolRuntimeConfig> {
        check_section_shape(&snapshot)?;
        let evaluation = self.registration.evaluation(graph, snapshot)?;
        Ok(ToolRuntimeConfig {
            workspace_root: (*evaluation.get(&WORKSPACE_ROOT_FINAL)?).clone(),
            default_timeout_ms: *evaluation.get(&DEFAULT_TIMEOUT_MS_FINAL)?,
            bgtask_auto_after_ms: *evaluation.get(&BGTASK_AUTO_AFTER_MS_FINAL)?,
            bgtask_wake_delay_ms: *evaluation.get(&BGTASK_WAKE_DELAY_MS_FINAL)?,
            max_output_bytes: *evaluation.get(&MAX_OUTPUT_BYTES_FINAL)?,
            allowed_commands: (*evaluation.get(&ALLOWED_COMMANDS_FINAL)?).clone(),
            max_parallel_calls: *evaluation.get(&MAX_PARALLEL_CALLS_FINAL)?,
            enable_builtin_fs: *evaluation.get(&ENABLE_BUILTIN_FS_FINAL)?,
            enable_builtin_command: *evaluation.get(&ENABLE_BUILTIN_COMMAND_FINAL)?,
            enable_builtin_subagent_tool: *evaluation.get(&ENABLE_BUILTIN_SUBAGENT_TOOL_FINAL)?,
            enable_custom_subagent: *evaluation.get(&ENABLE_CUSTOM_SUBAGENT_FINAL)?,
        })
    }

    /// Resolves the raw candidate into typed configuration using the same field parsers as
    /// evaluation, reporting the first independently actionable field diagnostic.
    pub(crate) fn diagnose(
        &self,
        snapshot: &ConfigSnapshot,
    ) -> Result<ToolRuntimeConfig, ConfigDiagnostic> {
        check_section_shape_diagnostic(snapshot)?;
        let Some(section) = snapshot.raw_section(NAMESPACE) else {
            return Ok(ToolRuntimeConfig::default());
        };
        let object = section
            .as_object()
            .ok_or_else(section_type_diagnostic)?;
        let context = self.context.as_ref();
        let mut configuration = ToolRuntimeConfig::default();
        if let Some(value) = object.get(WORKSPACE_ROOT_FIELD.name()) {
            configuration.workspace_root =
                resolve_workspace_root(value, context, WORKSPACE_ROOT_FIELD.name())?;
        }
        if let Some(value) = object.get(DEFAULT_TIMEOUT_MS_FIELD.name()) {
            configuration.default_timeout_ms =
                resolve_default_timeout_ms(value, context, DEFAULT_TIMEOUT_MS_FIELD.name())?;
        }
        if let Some(value) = object.get(BGTASK_AUTO_AFTER_MS_FIELD.name()) {
            configuration.bgtask_auto_after_ms =
                resolve_bgtask_auto_after_ms(value, context, BGTASK_AUTO_AFTER_MS_FIELD.name())?;
        }
        if let Some(value) = object.get(BGTASK_WAKE_DELAY_MS_FIELD.name()) {
            configuration.bgtask_wake_delay_ms =
                resolve_bgtask_wake_delay_ms(value, context, BGTASK_WAKE_DELAY_MS_FIELD.name())?;
        }
        if let Some(value) = object.get(MAX_OUTPUT_BYTES_FIELD.name()) {
            configuration.max_output_bytes =
                resolve_max_output_bytes(value, context, MAX_OUTPUT_BYTES_FIELD.name())?;
        }
        if let Some(value) = object.get(ALLOWED_COMMANDS_FIELD.name()) {
            configuration.allowed_commands =
                parse_allowed_commands(value, context, ALLOWED_COMMANDS_FIELD.name())?;
        }
        if let Some(value) = object.get(MAX_PARALLEL_CALLS_FIELD.name()) {
            configuration.max_parallel_calls =
                parse_usize(value, context, MAX_PARALLEL_CALLS_FIELD.name())?;
        }
        if let Some(value) = object.get(ENABLE_BUILTIN_FS_FIELD.name()) {
            configuration.enable_builtin_fs =
                parse_bool(value, context, ENABLE_BUILTIN_FS_FIELD.name())?;
        }
        if let Some(value) = object.get(ENABLE_BUILTIN_COMMAND_FIELD.name()) {
            configuration.enable_builtin_command =
                parse_bool(value, context, ENABLE_BUILTIN_COMMAND_FIELD.name())?;
        }
        if let Some(value) = object.get(ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD.name()) {
            configuration.enable_builtin_subagent_tool = parse_bool(
                value,
                context,
                ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD.name(),
            )?;
        }
        if let Some(value) = object.get(ENABLE_CUSTOM_SUBAGENT_FIELD.name()) {
            configuration.enable_custom_subagent =
                parse_bool(value, context, ENABLE_CUSTOM_SUBAGENT_FIELD.name())?;
        }
        Ok(configuration)
    }

    pub(crate) fn evaluate_snapshot(
        &self,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<ToolRuntimeConfig> {
        let graph = self
            .verify()
            .map_err(|error| CoreError::Config(error.diagnostic(NAMESPACE).to_string()))?;
        self.evaluate(&graph, snapshot)
    }
}

pub(crate) fn register(
    scope: &Scope,
    context: &ConfigResolutionContext,
) -> CoreResult<OwnerBindings> {
    let registry = scope
        .get_or_init_service::<BindingRegistry, _>(|| Arc::new(BindingRegistry::new()));
    let registration = registry.register_owner(declaration());

    register_field(
        &registration,
        context,
        WORKSPACE_ROOT_FIELD,
        WORKSPACE_ROOT_DEFAULT,
        WORKSPACE_ROOT_FINAL,
        default_workspace_root,
        workspace_root,
    )?;
    register_field(
        &registration,
        context,
        DEFAULT_TIMEOUT_MS_FIELD,
        DEFAULT_TIMEOUT_MS_DEFAULT,
        DEFAULT_TIMEOUT_MS_FINAL,
        compute_default_timeout_ms,
        default_timeout_ms,
    )?;
    register_field(
        &registration,
        context,
        BGTASK_AUTO_AFTER_MS_FIELD,
        BGTASK_AUTO_AFTER_MS_DEFAULT,
        BGTASK_AUTO_AFTER_MS_FINAL,
        compute_default_bgtask_auto_after_ms,
        bgtask_auto_after_ms,
    )?;
    register_field(
        &registration,
        context,
        BGTASK_WAKE_DELAY_MS_FIELD,
        BGTASK_WAKE_DELAY_MS_DEFAULT,
        BGTASK_WAKE_DELAY_MS_FINAL,
        compute_default_bgtask_wake_delay_ms,
        bgtask_wake_delay_ms,
    )?;
    register_field(
        &registration,
        context,
        MAX_OUTPUT_BYTES_FIELD,
        MAX_OUTPUT_BYTES_DEFAULT,
        MAX_OUTPUT_BYTES_FINAL,
        default_max_output_bytes,
        max_output_bytes,
    )?;
    register_field(
        &registration,
        context,
        ALLOWED_COMMANDS_FIELD,
        ALLOWED_COMMANDS_DEFAULT,
        ALLOWED_COMMANDS_FINAL,
        default_allowed_commands,
        allowed_commands,
    )?;
    register_field(
        &registration,
        context,
        MAX_PARALLEL_CALLS_FIELD,
        MAX_PARALLEL_CALLS_DEFAULT,
        MAX_PARALLEL_CALLS_FINAL,
        default_max_parallel_calls,
        max_parallel_calls,
    )?;
    register_field(
        &registration,
        context,
        ENABLE_BUILTIN_FS_FIELD,
        ENABLE_BUILTIN_FS_DEFAULT,
        ENABLE_BUILTIN_FS_FINAL,
        default_enable_builtin_fs,
        enable_builtin_fs,
    )?;
    register_field(
        &registration,
        context,
        ENABLE_BUILTIN_COMMAND_FIELD,
        ENABLE_BUILTIN_COMMAND_DEFAULT,
        ENABLE_BUILTIN_COMMAND_FINAL,
        default_enable_builtin_command,
        enable_builtin_command,
    )?;
    register_field(
        &registration,
        context,
        ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD,
        ENABLE_BUILTIN_SUBAGENT_TOOL_DEFAULT,
        ENABLE_BUILTIN_SUBAGENT_TOOL_FINAL,
        default_enable_builtin_subagent_tool,
        enable_builtin_subagent_tool,
    )?;
    register_field(
        &registration,
        context,
        ENABLE_CUSTOM_SUBAGENT_FIELD,
        ENABLE_CUSTOM_SUBAGENT_DEFAULT,
        ENABLE_CUSTOM_SUBAGENT_FINAL,
        default_enable_custom_subagent,
        enable_custom_subagent,
    )?;

    register_presentations(&registration)?;
    register_presentation_hook(
        scope,
        Arc::clone(&registry),
        registration.clone(),
    )?;

    Ok(OwnerBindings {
        registry,
        registration,
        context: Arc::new(copy_context(context)),
    })
}

fn declaration() -> OwnerDeclaration {
    OwnerDeclaration::new(
        "tool_runtime",
        NAMESPACE,
        "tool_runtime.config.validate",
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Reject,
        vec![
            field_declaration(
                WORKSPACE_ROOT_FIELD,
                WORKSPACE_ROOT_PATH,
                WORKSPACE_ROOT_FINAL,
                WORKSPACE_ROOT_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                DEFAULT_TIMEOUT_MS_FIELD,
                DEFAULT_TIMEOUT_MS_PATH,
                DEFAULT_TIMEOUT_MS_FINAL,
                DEFAULT_TIMEOUT_MS_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                BGTASK_AUTO_AFTER_MS_FIELD,
                BGTASK_AUTO_AFTER_MS_PATH,
                BGTASK_AUTO_AFTER_MS_FINAL,
                BGTASK_AUTO_AFTER_MS_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                BGTASK_WAKE_DELAY_MS_FIELD,
                BGTASK_WAKE_DELAY_MS_PATH,
                BGTASK_WAKE_DELAY_MS_FINAL,
                BGTASK_WAKE_DELAY_MS_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                MAX_OUTPUT_BYTES_FIELD,
                MAX_OUTPUT_BYTES_PATH,
                MAX_OUTPUT_BYTES_FINAL,
                MAX_OUTPUT_BYTES_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                ALLOWED_COMMANDS_FIELD,
                ALLOWED_COMMANDS_PATH,
                ALLOWED_COMMANDS_FINAL,
                ALLOWED_COMMANDS_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                MAX_PARALLEL_CALLS_FIELD,
                MAX_PARALLEL_CALLS_PATH,
                MAX_PARALLEL_CALLS_FINAL,
                MAX_PARALLEL_CALLS_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                ENABLE_BUILTIN_FS_FIELD,
                ENABLE_BUILTIN_FS_PATH,
                ENABLE_BUILTIN_FS_FINAL,
                ENABLE_BUILTIN_FS_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                ENABLE_BUILTIN_COMMAND_FIELD,
                ENABLE_BUILTIN_COMMAND_PATH,
                ENABLE_BUILTIN_COMMAND_FINAL,
                ENABLE_BUILTIN_COMMAND_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD,
                ENABLE_BUILTIN_SUBAGENT_TOOL_PATH,
                ENABLE_BUILTIN_SUBAGENT_TOOL_FINAL,
                ENABLE_BUILTIN_SUBAGENT_TOOL_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                ENABLE_CUSTOM_SUBAGENT_FIELD,
                ENABLE_CUSTOM_SUBAGENT_PATH,
                ENABLE_CUSTOM_SUBAGENT_FINAL,
                ENABLE_CUSTOM_SUBAGENT_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
        ],
    )
}

fn field_declaration<T>(
    key: FieldKey,
    path: FieldPath,
    final_fact: FactKey<T>,
    default_fact: FactKey<T>,
    absent: FieldAbsent,
) -> FieldDeclaration {
    FieldDeclaration::new(
        key,
        path,
        final_fact.id(),
        Some(default_fact.id()),
        absent,
        FieldNull::Reject,
        ApplyTiming::NextUse,
        None,
        DisclosurePolicy::OwnerSafeProjection,
        PersistenceSensitivity::Ordinary,
    )
}

fn register_field<T: Send + Sync + 'static>(
    registration: &OwnerRegistration,
    context: &ConfigResolutionContext,
    field: FieldKey,
    default_fact: FactKey<T>,
    final_fact: FactKey<T>,
    default_compute: Compute<T>,
    final_compute: Compute<T>,
) -> CoreResult<()> {
    registration.register_fact(FactDeclaration::new(
        default_fact,
        copy_context(context),
        [],
        [],
        default_compute,
    ))?;
    registration.register_fact(FactDeclaration::new(
        final_fact,
        copy_context(context),
        [field],
        [InputDeclaration::required(default_fact)],
        final_compute,
    ))
}

fn copy_context(context: &ConfigResolutionContext) -> ConfigResolutionContext {
    ConfigResolutionContext::new(context.home_dir().map(PathBuf::from))
}

fn register_presentations(registration: &OwnerRegistration) -> CoreResult<()> {
    register_presentation(
        registration,
        WORKSPACE_ROOT_PRESENTATION,
        "set the workspace boundary for file and command access",
        Some(InputSyntax::String),
        WORKSPACE_ROOT_FIELD,
        WORKSPACE_ROOT_DEFAULT,
        WORKSPACE_ROOT_FINAL,
    )?;
    register_presentation(
        registration,
        DEFAULT_TIMEOUT_MS_PRESENTATION,
        "limit the duration of each tool call",
        None,
        DEFAULT_TIMEOUT_MS_FIELD,
        DEFAULT_TIMEOUT_MS_DEFAULT,
        DEFAULT_TIMEOUT_MS_FINAL,
    )?;
    register_presentation(
        registration,
        BGTASK_AUTO_AFTER_MS_PRESENTATION,
        "move long-running tool calls to background execution after this delay",
        None,
        BGTASK_AUTO_AFTER_MS_FIELD,
        BGTASK_AUTO_AFTER_MS_DEFAULT,
        BGTASK_AUTO_AFTER_MS_FINAL,
    )?;
    register_presentation(
        registration,
        BGTASK_WAKE_DELAY_MS_PRESENTATION,
        "wait for quiet before waking an owner for background task completion",
        None,
        BGTASK_WAKE_DELAY_MS_FIELD,
        BGTASK_WAKE_DELAY_MS_DEFAULT,
        BGTASK_WAKE_DELAY_MS_FINAL,
    )?;
    register_presentation(
        registration,
        MAX_OUTPUT_BYTES_PRESENTATION,
        "limit returned output bytes for each tool call",
        None,
        MAX_OUTPUT_BYTES_FIELD,
        MAX_OUTPUT_BYTES_DEFAULT,
        MAX_OUTPUT_BYTES_FINAL,
    )?;
    register_presentation(
        registration,
        ALLOWED_COMMANDS_PRESENTATION,
        "allow exact executable strings for command calls",
        Some(InputSyntax::StringArray),
        ALLOWED_COMMANDS_FIELD,
        ALLOWED_COMMANDS_DEFAULT,
        ALLOWED_COMMANDS_FINAL,
    )?;
    register_presentation(
        registration,
        MAX_PARALLEL_CALLS_PRESENTATION,
        "limit concurrent tool calls in a batch",
        None,
        MAX_PARALLEL_CALLS_FIELD,
        MAX_PARALLEL_CALLS_DEFAULT,
        MAX_PARALLEL_CALLS_FINAL,
    )?;
    register_presentation(
        registration,
        ENABLE_BUILTIN_FS_PRESENTATION,
        "enable built-in file reading and writing",
        Some(InputSyntax::Bool),
        ENABLE_BUILTIN_FS_FIELD,
        ENABLE_BUILTIN_FS_DEFAULT,
        ENABLE_BUILTIN_FS_FINAL,
    )?;
    register_presentation(
        registration,
        ENABLE_BUILTIN_COMMAND_PRESENTATION,
        "enable external command execution",
        Some(InputSyntax::Bool),
        ENABLE_BUILTIN_COMMAND_FIELD,
        ENABLE_BUILTIN_COMMAND_DEFAULT,
        ENABLE_BUILTIN_COMMAND_FINAL,
    )?;
    register_presentation(
        registration,
        ENABLE_BUILTIN_SUBAGENT_TOOL_PRESENTATION,
        "enable spawning configured subagents",
        Some(InputSyntax::Bool),
        ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD,
        ENABLE_BUILTIN_SUBAGENT_TOOL_DEFAULT,
        ENABLE_BUILTIN_SUBAGENT_TOOL_FINAL,
    )?;
    register_presentation(
        registration,
        ENABLE_CUSTOM_SUBAGENT_PRESENTATION,
        "enable custom subagent model and prompt overrides",
        Some(InputSyntax::Bool),
        ENABLE_CUSTOM_SUBAGENT_FIELD,
        ENABLE_CUSTOM_SUBAGENT_DEFAULT,
        ENABLE_CUSTOM_SUBAGENT_FINAL,
    )
}

fn register_presentation<T>(
    registration: &OwnerRegistration,
    key: PresentationKey,
    description: &'static str,
    syntax: Option<InputSyntax>,
    field: FieldKey,
    default_fact: FactKey<T>,
    final_fact: FactKey<T>,
) -> CoreResult<()> {
    let declaration = PresentationDeclaration::new(
        key,
        description,
        [default_fact.id(), final_fact.id()],
        [field],
    );
    let declaration = match syntax {
        Some(syntax) => declaration.with_syntax(syntax),
        None => declaration,
    };
    registration.register_presentation(declaration)
}

fn register_presentation_hook(
    scope: &Scope,
    registry: Arc<BindingRegistry>,
    owner: OwnerRegistration,
) -> CoreResult<()> {
    scope.hooks().register(
        &CONFIG_CONTRACT_PRESENTATION,
        0,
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
    if selected == WORKSPACE_ROOT_PRESENTATION {
        return project_field(
            payload,
            owner,
            WORKSPACE_ROOT_PRESENTATION,
            WORKSPACE_ROOT_FIELD,
            WORKSPACE_ROOT_DEFAULT,
            WORKSPACE_ROOT_FINAL,
            project_path,
        );
    }
    if selected == DEFAULT_TIMEOUT_MS_PRESENTATION {
        return project_field(
            payload,
            owner,
            DEFAULT_TIMEOUT_MS_PRESENTATION,
            DEFAULT_TIMEOUT_MS_FIELD,
            DEFAULT_TIMEOUT_MS_DEFAULT,
            DEFAULT_TIMEOUT_MS_FINAL,
            project_u64,
        );
    }
    if selected == BGTASK_AUTO_AFTER_MS_PRESENTATION {
        return project_field(
            payload,
            owner,
            BGTASK_AUTO_AFTER_MS_PRESENTATION,
            BGTASK_AUTO_AFTER_MS_FIELD,
            BGTASK_AUTO_AFTER_MS_DEFAULT,
            BGTASK_AUTO_AFTER_MS_FINAL,
            project_u64,
        );
    }
    if selected == BGTASK_WAKE_DELAY_MS_PRESENTATION {
        return project_field(
            payload,
            owner,
            BGTASK_WAKE_DELAY_MS_PRESENTATION,
            BGTASK_WAKE_DELAY_MS_FIELD,
            BGTASK_WAKE_DELAY_MS_DEFAULT,
            BGTASK_WAKE_DELAY_MS_FINAL,
            project_u64,
        );
    }
    if selected == MAX_OUTPUT_BYTES_PRESENTATION {
        return project_field(
            payload,
            owner,
            MAX_OUTPUT_BYTES_PRESENTATION,
            MAX_OUTPUT_BYTES_FIELD,
            MAX_OUTPUT_BYTES_DEFAULT,
            MAX_OUTPUT_BYTES_FINAL,
            project_usize,
        );
    }
    if selected == ALLOWED_COMMANDS_PRESENTATION {
        return project_field(
            payload,
            owner,
            ALLOWED_COMMANDS_PRESENTATION,
            ALLOWED_COMMANDS_FIELD,
            ALLOWED_COMMANDS_DEFAULT,
            ALLOWED_COMMANDS_FINAL,
            project_string_array,
        );
    }
    if selected == MAX_PARALLEL_CALLS_PRESENTATION {
        return project_field(
            payload,
            owner,
            MAX_PARALLEL_CALLS_PRESENTATION,
            MAX_PARALLEL_CALLS_FIELD,
            MAX_PARALLEL_CALLS_DEFAULT,
            MAX_PARALLEL_CALLS_FINAL,
            project_usize,
        );
    }
    if selected == ENABLE_BUILTIN_FS_PRESENTATION {
        return project_field(
            payload,
            owner,
            ENABLE_BUILTIN_FS_PRESENTATION,
            ENABLE_BUILTIN_FS_FIELD,
            ENABLE_BUILTIN_FS_DEFAULT,
            ENABLE_BUILTIN_FS_FINAL,
            project_bool,
        );
    }
    if selected == ENABLE_BUILTIN_COMMAND_PRESENTATION {
        return project_field(
            payload,
            owner,
            ENABLE_BUILTIN_COMMAND_PRESENTATION,
            ENABLE_BUILTIN_COMMAND_FIELD,
            ENABLE_BUILTIN_COMMAND_DEFAULT,
            ENABLE_BUILTIN_COMMAND_FINAL,
            project_bool,
        );
    }
    if selected == ENABLE_BUILTIN_SUBAGENT_TOOL_PRESENTATION {
        return project_field(
            payload,
            owner,
            ENABLE_BUILTIN_SUBAGENT_TOOL_PRESENTATION,
            ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD,
            ENABLE_BUILTIN_SUBAGENT_TOOL_DEFAULT,
            ENABLE_BUILTIN_SUBAGENT_TOOL_FINAL,
            project_bool,
        );
    }
    if selected == ENABLE_CUSTOM_SUBAGENT_PRESENTATION {
        return project_field(
            payload,
            owner,
            ENABLE_CUSTOM_SUBAGENT_PRESENTATION,
            ENABLE_CUSTOM_SUBAGENT_FIELD,
            ENABLE_CUSTOM_SUBAGENT_DEFAULT,
            ENABLE_CUSTOM_SUBAGENT_FINAL,
            project_bool,
        );
    }
    Ok(())
}

fn project_field<T: Send + Sync + 'static>(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
    field_key: FieldKey,
    default_fact: FactKey<T>,
    final_fact: FactKey<T>,
    project: fn(&T) -> SafeDisplayValue,
) -> CoreResult<()> {
    if payload.is_default_only() {
        if let Some(default) = payload.evaluation(owner, &key, &default_fact)? {
            payload.push(
                owner,
                PresentationRow::default_only(key, Some(project(default.as_ref()))),
            )?;
        }
        return Ok(());
    }
    let Some(effective) = payload.evaluation(owner, &key, &final_fact)? else {
        return Ok(());
    };
    let Some(default) = payload.evaluation(owner, &key, &default_fact)? else {
        return Ok(());
    };
    let source = payload
        .request()
        .metadata
        .field_closure()
        .iter()
        .find(|field| *field.key() == field_key)
        .map_or(Disclosure::Withheld, |field| payload.evidence().source(field));
    payload.push(
        owner,
        PresentationRow::new(
            key,
            Disclosure::Known(Some(project(default.as_ref()))),
            Disclosure::Known(project(effective.as_ref())),
            Disclosure::Known(ApplyTiming::NextUse),
            source,
        ),
    )?;
    Ok(())
}

fn project_path(value: &PathBuf) -> SafeDisplayValue {
    SafeDisplayValue::string(value.to_string_lossy().into_owned())
}

fn project_string_array(value: &Vec<String>) -> SafeDisplayValue {
    SafeDisplayValue::array(
        value
            .iter()
            .map(|item| SafeDisplayValue::string(item.clone()))
            .collect(),
    )
}

fn project_u64(value: &u64) -> SafeDisplayValue {
    SafeDisplayValue::integer(*value)
}

fn project_usize(value: &usize) -> SafeDisplayValue {
    SafeDisplayValue::integer(*value as u64)
}

fn project_bool(value: &bool) -> SafeDisplayValue {
    SafeDisplayValue::boolean(*value)
}

fn default_workspace_root(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<PathBuf> {
    Ok(ToolRuntimeConfig::default().workspace_root)
}


fn compute_default_timeout_ms(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<u64> {
    Ok(ToolRuntimeConfig::default().default_timeout_ms)
}

fn compute_default_bgtask_auto_after_ms(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<u64> {
    Ok(ToolRuntimeConfig::default().bgtask_auto_after_ms)
}

fn compute_default_bgtask_wake_delay_ms(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<u64> {
    Ok(ToolRuntimeConfig::default().bgtask_wake_delay_ms)
}

fn default_max_output_bytes(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<usize> {
    Ok(ToolRuntimeConfig::default().max_output_bytes)
}

fn default_allowed_commands(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<Vec<String>> {
    Ok(ToolRuntimeConfig::default().allowed_commands)
}

fn default_max_parallel_calls(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<usize> {
    Ok(ToolRuntimeConfig::default().max_parallel_calls)
}

fn default_enable_builtin_fs(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(ToolRuntimeConfig::default().enable_builtin_fs)
}

fn default_enable_builtin_command(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(ToolRuntimeConfig::default().enable_builtin_command)
}

fn default_enable_builtin_subagent_tool(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    Ok(ToolRuntimeConfig::default().enable_builtin_subagent_tool)
}

fn default_enable_custom_subagent(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(ToolRuntimeConfig::default().enable_custom_subagent)
}

fn workspace_root(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<PathBuf> {
    resolve_field(
        candidate,
        inputs,
        &WORKSPACE_ROOT_FIELD,
        &WORKSPACE_ROOT_DEFAULT,
        resolve_workspace_root,
    )
}

fn default_timeout_ms(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<u64> {
    resolve_field(
        candidate,
        inputs,
        &DEFAULT_TIMEOUT_MS_FIELD,
        &DEFAULT_TIMEOUT_MS_DEFAULT,
        resolve_default_timeout_ms,
    )
}

fn bgtask_auto_after_ms(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<u64> {
    resolve_field(
        candidate,
        inputs,
        &BGTASK_AUTO_AFTER_MS_FIELD,
        &BGTASK_AUTO_AFTER_MS_DEFAULT,
        resolve_bgtask_auto_after_ms,
    )
}

fn bgtask_wake_delay_ms(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<u64> {
    resolve_field(
        candidate,
        inputs,
        &BGTASK_WAKE_DELAY_MS_FIELD,
        &BGTASK_WAKE_DELAY_MS_DEFAULT,
        resolve_bgtask_wake_delay_ms,
    )
}

fn max_output_bytes(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<usize> {
    resolve_field(
        candidate,
        inputs,
        &MAX_OUTPUT_BYTES_FIELD,
        &MAX_OUTPUT_BYTES_DEFAULT,
        resolve_max_output_bytes,
    )
}

fn allowed_commands(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Vec<String>> {
    resolve_field(
        candidate,
        inputs,
        &ALLOWED_COMMANDS_FIELD,
        &ALLOWED_COMMANDS_DEFAULT,
        parse_allowed_commands,
    )
}

fn max_parallel_calls(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<usize> {
    resolve_field(
        candidate,
        inputs,
        &MAX_PARALLEL_CALLS_FIELD,
        &MAX_PARALLEL_CALLS_DEFAULT,
        parse_usize,
    )
}

fn enable_builtin_fs(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &ENABLE_BUILTIN_FS_FIELD,
        &ENABLE_BUILTIN_FS_DEFAULT,
        parse_bool,
    )
}

fn enable_builtin_command(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &ENABLE_BUILTIN_COMMAND_FIELD,
        &ENABLE_BUILTIN_COMMAND_DEFAULT,
        parse_bool,
    )
}

fn enable_builtin_subagent_tool(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD,
        &ENABLE_BUILTIN_SUBAGENT_TOOL_DEFAULT,
        parse_bool,
    )
}

fn enable_custom_subagent(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &ENABLE_CUSTOM_SUBAGENT_FIELD,
        &ENABLE_CUSTOM_SUBAGENT_DEFAULT,
        parse_bool,
    )
}

enum RawField<'a> {
    SectionAbsent,
    Missing,
    Value(&'a Value),
}

enum ResolvedField<T> {
    SectionAbsent,
    Missing,
    Value(T),
}

fn resolve_field<T: Clone + Send + Sync + 'static>(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
    field: &FieldKey,
    default_fact: &FactKey<T>,
    parse: fn(&Value, &ConfigResolutionContext, &'static str) -> Result<T, ConfigDiagnostic>,
) -> CoreResult<T> {
    let context = candidate.context();
    let value = candidate.with_raw_field(field, |document, path| {
        match raw_field(document, path)? {
            RawField::SectionAbsent => Ok(ResolvedField::SectionAbsent),
            RawField::Missing => Ok(ResolvedField::Missing),
            RawField::Value(value) => parse(value, context, field.name())
                .map(ResolvedField::Value)
                .map_err(|diagnostic| CoreError::Config(diagnostic.to_string())),
        }
    })?;
    match value {
        ResolvedField::SectionAbsent | ResolvedField::Missing => {
            inputs.get(default_fact).map(|value| value.as_ref().clone())
        }
        ResolvedField::Value(value) => Ok(value),
    }
}

const WORKSPACE_ROOT_GUIDANCE: &str =
    "use a path string; a leading '~' expands only when a home directory is configured";
const DURATION_GUIDANCE: &str =
    "use whole milliseconds or a duration string ending in 'ms', 's', 'm', 'h', or 'd'";
const BYTE_SIZE_GUIDANCE: &str =
    "use bytes or a byte-size string ending in 'B', 'KB', 'MB', 'GB', 'TB', 'KiB', 'MiB', 'GiB', or 'TiB'";

fn section_type_diagnostic() -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        NAMESPACE,
        "",
        "invalid_type",
        "configure the tool_runtime section as a table",
    )
}

fn unknown_field_diagnostic() -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        NAMESPACE,
        "",
        "unknown_field",
        "remove unknown keys from the tool_runtime section",
    )
}

fn field_type_diagnostic(field: &'static str, guidance: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new(NAMESPACE, field, "invalid_type", guidance)
}

fn check_section_shape_diagnostic(snapshot: &ConfigSnapshot) -> Result<(), ConfigDiagnostic> {
    let Some(section) = snapshot.raw_section(NAMESPACE) else {
        return Ok(());
    };
    let object = section.as_object().ok_or_else(section_type_diagnostic)?;
    if object
        .keys()
        .any(|key| !DECLARED_FIELDS.iter().any(|field| (*field).name() == key.as_str()))
    {
        return Err(unknown_field_diagnostic());
    }
    Ok(())
}

fn check_section_shape(snapshot: &ConfigSnapshot) -> CoreResult<()> {
    check_section_shape_diagnostic(snapshot)
        .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
}

fn raw_field<'a>(document: &'a ConfigDocument, path: &FieldPath) -> CoreResult<RawField<'a>> {
    let mut segments = path.segments().iter();
    let Some(first) = segments.next() else {
        return Err(invalid_section());
    };
    let Some(mut value) = document.get(*first) else {
        return Ok(RawField::SectionAbsent);
    };
    for segment in segments {
        let Some(object) = value.as_object() else {
            return Err(invalid_section());
        };
        let Some(next) = object.get(*segment) else {
            return Ok(RawField::Missing);
        };
        value = next;
    }
    Ok(RawField::Value(value))
}

fn resolve_workspace_root(
    value: &Value,
    context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<PathBuf, ConfigDiagnostic> {
    config::resolve_workspace_root(value, context).map_err(|error| {
        ConfigDiagnostic::new(
            NAMESPACE,
            field,
            error.kind().code(),
            WORKSPACE_ROOT_GUIDANCE,
        )
    })
}

fn resolve_default_timeout_ms(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<u64, ConfigDiagnostic> {
    config::resolve_default_timeout_ms(value).map_err(|error| {
        ConfigDiagnostic::new(NAMESPACE, field, error.kind().code(), DURATION_GUIDANCE)
    })
}

fn resolve_bgtask_auto_after_ms(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<u64, ConfigDiagnostic> {
    config::resolve_bgtask_auto_after_ms(value).map_err(|error| {
        ConfigDiagnostic::new(NAMESPACE, field, error.kind().code(), DURATION_GUIDANCE)
    })
}

fn resolve_bgtask_wake_delay_ms(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<u64, ConfigDiagnostic> {
    config::resolve_bgtask_wake_delay_ms(value).map_err(|error| {
        ConfigDiagnostic::new(NAMESPACE, field, error.kind().code(), DURATION_GUIDANCE)
    })
}

fn resolve_max_output_bytes(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<usize, ConfigDiagnostic> {
    config::resolve_max_output_bytes(value).map_err(|error| {
        ConfigDiagnostic::new(NAMESPACE, field, error.kind().code(), BYTE_SIZE_GUIDANCE)
    })
}

fn parse_allowed_commands(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<Vec<String>, ConfigDiagnostic> {
    let values = value
        .as_array()
        .ok_or_else(|| field_type_diagnostic(field, "use an array of command strings"))?;
    values
        .iter()
        .map(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| field_type_diagnostic(field, "use an array of command strings"))
        })
        .collect()
}

fn parse_usize(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<usize, ConfigDiagnostic> {
    value
        .as_u64()
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(|| field_type_diagnostic(field, "use a non-negative integer"))
}

fn parse_bool(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<bool, ConfigDiagnostic> {
    value
        .as_bool()
        .ok_or_else(|| field_type_diagnostic(field, "use true or false"))
}

fn invalid_section() -> CoreError {
    CoreError::Config(format!("invalid '{NAMESPACE}' configuration section"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::Scope;
    use serde_json::json;

    fn scope(section: Option<Value>) -> Scope {
        let mut document = ConfigDocument::new();
        if let Some(section) = section {
            document.insert(NAMESPACE.to_string(), section);
        }
        Scope::new_root(document)
    }

    fn owner(scope: &Scope) -> OwnerBindings {
        register(
            scope,
            &ConfigResolutionContext::new(Some(PathBuf::from("/home/user"))),
        )
        .expect("owner bindings register")
    }

    fn complete_section() -> Value {
        json!({
            "workspace_root": ".",
            "default_timeout_ms": 5_000,
            "bgtask_auto_after_ms": 120_000,
            "bgtask_wake_delay_ms": 5_000,
            "max_output_bytes": 4_096,
            "allowed_commands": [],
            "max_parallel_calls": 4,
            "enable_builtin_fs": true,
            "enable_builtin_command": true,
            "enable_builtin_subagent_tool": true,
        })
    }

    #[test]
    fn owner_facts_preserve_absent_and_present_partial_defaults() {
        let absent_scope = scope(None);
        let owner = owner(&absent_scope);
        let defaults = owner
            .evaluate_snapshot(absent_scope.config())
            .expect("absent section resolves owner defaults");
        assert_eq!(defaults.workspace_root, PathBuf::from("."));
        assert_eq!(defaults.default_timeout_ms, 1_800_000);
        assert_eq!(defaults.bgtask_auto_after_ms, 120_000);
        assert_eq!(defaults.bgtask_wake_delay_ms, 5_000);
        assert_eq!(defaults.max_output_bytes, 64 * 1024);
        assert!(defaults.enable_builtin_fs);
        assert!(!defaults.enable_custom_subagent);

        let partial_scope = scope(Some(complete_section()));
        let partial = owner
            .evaluate_snapshot(partial_scope.config())
            .expect("omitted fields fill defaults");
        assert!(!partial.enable_custom_subagent);

        let minimal_scope = scope(Some(json!({
            "bgtask_auto_after_ms": "2s",
            "enable_builtin_fs": false,
        })));
        let minimal = owner
            .evaluate_snapshot(minimal_scope.config())
            .expect("partial section fills every omitted default");
        assert_eq!(minimal.workspace_root, PathBuf::from("."));
        assert_eq!(minimal.default_timeout_ms, 1_800_000);
        assert_eq!(minimal.bgtask_auto_after_ms, 2_000);
        assert_eq!(minimal.bgtask_wake_delay_ms, 5_000);
        assert_eq!(minimal.max_output_bytes, 64 * 1024);
        assert!(minimal.allowed_commands.is_empty());
        assert_eq!(minimal.max_parallel_calls, 8);
        assert!(!minimal.enable_builtin_fs);
        assert!(minimal.enable_builtin_command);
        assert!(minimal.enable_builtin_subagent_tool);
        assert!(!minimal.enable_custom_subagent);

        for unknown in [
            json!({ "enable_builtin_fs": false, "unexpected": 1 }),
            json!({ "unexpected": 1 }),
        ] {
            let unknown_scope = scope(Some(unknown));
            assert!(owner.evaluate_snapshot(unknown_scope.config()).is_err());
        }

        let null_scope = scope(Some(Value::Null));
        assert!(owner.evaluate_snapshot(null_scope.config()).is_err());
    }

    #[test]
    fn owner_facts_reject_invalid_field_types_and_keep_existing_bounds() {
        let root_scope = scope(None);
        let owner = owner(&root_scope);
        for (field, invalid) in [
            ("workspace_root", json!(false)),
            ("default_timeout_ms", json!(-1)),
            ("bgtask_auto_after_ms", json!("1.5s")),
            ("bgtask_wake_delay_ms", json!(false)),
            ("max_output_bytes", json!("not-a-size")),
            ("allowed_commands", json!([1])),
            ("max_parallel_calls", json!(1.5)),
            ("enable_builtin_fs", json!(1)),
            ("enable_builtin_command", json!(null)),
            ("enable_builtin_subagent_tool", json!("true")),
            ("enable_custom_subagent", json!(null)),
        ] {
            let mut section = complete_section();
            section
                .as_object_mut()
                .expect("section object")
                .insert(field.to_string(), invalid);
            let candidate = scope(Some(section));
            assert!(
                owner.evaluate_snapshot(candidate.config()).is_err(),
                "invalid field type must reject: {field}"
            );
        }

        for (field, invalid) in [
            ("default_timeout_ms", json!("49ms")),
            ("max_output_bytes", json!("255B")),
            ("max_parallel_calls", json!(0)),
            ("workspace_root", json!("")),
        ] {
            let mut section = complete_section();
            section
                .as_object_mut()
                .expect("section object")
                .insert(field.to_string(), invalid);
            let candidate = scope(Some(section));
            let configuration = owner
                .evaluate_snapshot(candidate.config())
                .expect("typed conversion succeeds before owner bounds");
            assert!(
                configuration.validate().is_err(),
                "existing bounds must reject: {field}"
            );
        }
    }

    #[test]
    fn owner_facts_convert_bgtask_durations_from_strings() {
        let root_scope = scope(None);
        let owner = owner(&root_scope);
        let mut section = complete_section();
        let object = section.as_object_mut().expect("section object");
        object.insert("bgtask_auto_after_ms".to_string(), json!("2s"));
        object.insert("bgtask_wake_delay_ms".to_string(), json!("250ms"));
        let candidate = scope(Some(section));
        let configuration = owner
            .evaluate_snapshot(candidate.config())
            .expect("duration strings resolve");
        assert_eq!(configuration.bgtask_auto_after_ms, 2_000);
        assert_eq!(configuration.bgtask_wake_delay_ms, 250);
        assert!(configuration.validate().is_ok());

        let mut invalid = complete_section();
        invalid
            .as_object_mut()
            .expect("section object")
            .insert("bgtask_wake_delay_ms".to_string(), json!("1ms2s"));
        let candidate = scope(Some(invalid));
        assert!(owner.evaluate_snapshot(candidate.config()).is_err());
    }

    #[test]
    fn all_static_process_fields_are_next_use_and_have_safe_metadata() {
        let declaration = declaration();
        assert_eq!(declaration.fields.len(), 11);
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
        assert!(matches!(
            syntax("tool_runtime.workspace_root"),
            Some(InputSyntax::String)
        ));
        assert!(matches!(
            syntax("tool_runtime.allowed_commands"),
            Some(InputSyntax::StringArray)
        ));
        for name in [
            "tool_runtime.enable_builtin_fs",
            "tool_runtime.enable_builtin_command",
            "tool_runtime.enable_builtin_subagent_tool",
            "tool_runtime.enable_custom_subagent",
        ] {
            assert!(matches!(syntax(name), Some(InputSyntax::Bool)));
        }
        assert!(syntax("tool_runtime.default_timeout_ms").is_none());
        assert!(syntax("tool_runtime.bgtask_auto_after_ms").is_none());
        assert!(syntax("tool_runtime.bgtask_wake_delay_ms").is_none());
        assert!(syntax("tool_runtime.max_output_bytes").is_none());
        assert!(syntax("tool_runtime.max_parallel_calls").is_none());
    }

    #[tokio::test]
    async fn default_only_presentation_uses_typed_source_free_defaults() {
        use rcode_config_contract::{
            PresentationEvidence, PresentationInput, PresentationRequest, PresentationView,
        };

        let root_scope = scope(None);
        let owner = owner(&root_scope);
        let snapshot = root_scope.config();
        let metadata = owner
            .registry
            .presentation_metadata()
            .expect("verified presentation metadata");
        let entries = [
            "tool_runtime.workspace_root",
            "tool_runtime.default_timeout_ms",
            "tool_runtime.bgtask_auto_after_ms",
            "tool_runtime.bgtask_wake_delay_ms",
            "tool_runtime.allowed_commands",
            "tool_runtime.enable_builtin_fs",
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
        assert_eq!(rows.len(), 6);
        let row = |name: &str| {
            rows.iter()
                .find(|row| row.key.name() == name)
                .expect("default-only row")
        };
        assert_eq!(
            row("tool_runtime.workspace_root").default,
            Disclosure::Known(Some(SafeDisplayValue::string(".")))
        );
        assert_eq!(
            row("tool_runtime.default_timeout_ms").default,
            Disclosure::Known(Some(SafeDisplayValue::integer(1_800_000)))
        );
        assert_eq!(
            row("tool_runtime.bgtask_auto_after_ms").default,
            Disclosure::Known(Some(SafeDisplayValue::integer(120_000)))
        );
        assert_eq!(
            row("tool_runtime.bgtask_wake_delay_ms").default,
            Disclosure::Known(Some(SafeDisplayValue::integer(5_000)))
        );
        assert_eq!(
            row("tool_runtime.allowed_commands").default,
            Disclosure::Known(Some(SafeDisplayValue::array(Vec::new())))
        );
        assert_eq!(
            row("tool_runtime.enable_builtin_fs").default,
            Disclosure::Known(Some(SafeDisplayValue::boolean(true)))
        );
        for row in &rows {
            assert_eq!(row.effective, Disclosure::Withheld);
            assert_eq!(row.apply, Disclosure::Withheld);
            assert_eq!(row.pending, Disclosure::Withheld);
            assert_eq!(row.origin, Disclosure::Withheld);
            assert_eq!(row.source, Disclosure::Withheld);
        }
    }
}
