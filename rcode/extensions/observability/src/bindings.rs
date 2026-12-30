//! Owner-local CQC declarations and projections for observability configuration.
//!
//! Spec: CQC-API-01..02, OBS-API-02, OBS-API-04

use crate::config::{
    is_file_shaped_path, resolve_log_file, ConfigReadError, LogFormat, ObservabilityConfig,
    FORMAT_COMPARATOR_ID, LOG_FILE_COMPARATOR_ID, NAMESPACE,
};
use rcode_config_contract::{
    ApplyTiming, BindingGraph, BindingRegistry, Candidate, ConfigPresentationPayload, Disclosure,
    DisclosurePolicy, FactDeclaration, FactId, FactKey, FieldAbsent, FieldDeclaration, FieldKey,
    FieldNull, FieldPath, InputDeclaration, InputSyntax, OwnerDeclaration, OwnerEvaluation,
    OwnerRegistration, PartialSection, PersistenceSensitivity, PresentationBatch,
    PresentationDeclaration, PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent,
    SectionNull, SourceFlags, UnknownFields, CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::{
    ConfigDocument, ConfigResolutionContext, ConfigSnapshot, CoreError, CoreResult, HookOutcome,
    Scope,
};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const LOG_FILTER_FIELD: FieldKey = FieldKey::new("log_filter");
const FORMAT_FIELD: FieldKey = FieldKey::new("format");
const LOG_FILE_FIELD: FieldKey = FieldKey::new("log_file");
const TRACK_TOKEN_USAGE_FIELD: FieldKey = FieldKey::new("track_token_usage");
const TRACK_TOOL_LATENCY_FIELD: FieldKey = FieldKey::new("track_tool_latency");
const TRACK_SUBAGENT_TREE_FIELD: FieldKey = FieldKey::new("track_subagent_tree");

const LOG_FILTER_PATH: FieldPath = FieldPath::new(&[NAMESPACE, "log_filter"]);
const FORMAT_PATH: FieldPath = FieldPath::new(&[NAMESPACE, "format"]);
const LOG_FILE_PATH: FieldPath = FieldPath::new(&[NAMESPACE, "log_file"]);
const TRACK_TOKEN_USAGE_PATH: FieldPath = FieldPath::new(&[NAMESPACE, "track_token_usage"]);
const TRACK_TOOL_LATENCY_PATH: FieldPath = FieldPath::new(&[NAMESPACE, "track_tool_latency"]);
const TRACK_SUBAGENT_TREE_PATH: FieldPath = FieldPath::new(&[NAMESPACE, "track_subagent_tree"]);

const DEFAULT_LOG_FILTER: FactKey<String> = FactKey::new("observability.log_filter.default");
const LOG_FILTER: FactKey<String> = FactKey::new("observability.log_filter.final");
const DEFAULT_FORMAT: FactKey<LogFormat> = FactKey::new("observability.format.default");
const FORMAT: FactKey<LogFormat> = FactKey::new("observability.format.final");
const DEFAULT_LOG_FILE: FactKey<Option<PathBuf>> =
    FactKey::new("observability.log_file.default");
const LOG_FILE: FactKey<Option<PathBuf>> = FactKey::new("observability.log_file.final");
const DEFAULT_TRACK_TOKEN_USAGE: FactKey<bool> =
    FactKey::new("observability.track_token_usage.default");
const TRACK_TOKEN_USAGE: FactKey<bool> =
    FactKey::new("observability.track_token_usage.final");
const DEFAULT_TRACK_TOOL_LATENCY: FactKey<bool> =
    FactKey::new("observability.track_tool_latency.default");
const TRACK_TOOL_LATENCY: FactKey<bool> =
    FactKey::new("observability.track_tool_latency.final");
const DEFAULT_TRACK_SUBAGENT_TREE: FactKey<bool> =
    FactKey::new("observability.track_subagent_tree.default");
const TRACK_SUBAGENT_TREE: FactKey<bool> =
    FactKey::new("observability.track_subagent_tree.final");

const LOG_FILTER_PRESENTATION: PresentationKey =
    PresentationKey::new("observability.log_filter", LOG_FILTER_PATH);
const FORMAT_PRESENTATION: PresentationKey =
    PresentationKey::new("observability.format", FORMAT_PATH);
const LOG_FILE_PRESENTATION: PresentationKey =
    PresentationKey::new("observability.log_file", LOG_FILE_PATH);
const TRACK_TOKEN_USAGE_PRESENTATION: PresentationKey =
    PresentationKey::new("observability.track_token_usage", TRACK_TOKEN_USAGE_PATH);
const TRACK_TOOL_LATENCY_PRESENTATION: PresentationKey =
    PresentationKey::new("observability.track_tool_latency", TRACK_TOOL_LATENCY_PATH);
const TRACK_SUBAGENT_TREE_PRESENTATION: PresentationKey =
    PresentationKey::new("observability.track_subagent_tree", TRACK_SUBAGENT_TREE_PATH);

// Spec: OBS-API-02, OBS-API-04, CQC-API-02
const LOG_FILTER_GUIDE: &str = r#"Sets the tracing `EnvFilter` directive string for diagnostic log output, for example `info,rcode_core=debug`. Invalid directive syntax is rejected during validation.

`log_filter` is live: a committed change is applied immediately to the installed subscriber without restart. It does not alter the restart-required log format or sink. Omitted uses the built-in default; `null` is rejected.

Synthetic TOML example (illustrative values, not defaults):

```toml
[observability]
log_filter = "warn,example_module=debug"
```
"#;
const FORMAT_GUIDE: &str = r#"Chooses the format of the installed diagnostic log subscriber: `compact`, `pretty`, or `json` (exact lowercase values). `json` emits structured JSON records; `compact` and `pretty` are text formats. Omitted uses the built-in default; `null` is rejected.

`format` is restart-required: a valid change is validated and reported as pending, while the active subscriber keeps its current format until restart or until the desired value is equivalent to the active value again. A pending change never swaps the subscriber and is independent of `log_file` and `log_filter`.

Synthetic TOML example (illustrative values, not defaults):

```toml
[observability]
format = "json"
```
"#;
const LOG_FILE_GUIDE: &str = r#"Sets an optional file path for diagnostic logs. When omitted or set to `null`, logs go to stderr (never stdout, to avoid corrupting CLI or NDJSON output).

A configured value must be file-shaped rather than directory-shaped: bare `~`, a trailing path separator, and a final `.` or `..` component are rejected. A leading `~` expands through the injected home directory before use; validation is lexical and does not probe the filesystem. Parent directories are created only when the sink opens at startup.

`log_file` is restart-required: a valid change is validated and reported as pending, while the active sink and format stay unchanged until restart. A pending path is never opened, created, truncated, or written, and its parent directories are not created; pending remains until restart or until the desired path is equivalent to the active path again. Omitted and `null` are equivalent, and lexical spellings that resolve to the same path are restart-equivalent.

Synthetic TOML example (illustrative values, not defaults):

```toml
[observability]
log_file = "~/example/logs/rcode.log"
```
"#;

const FORMAT_RESTART: rcode_config_contract::RestartDeclaration =
    rcode_config_contract::RestartDeclaration {
        path: FORMAT_PATH,
        comparator_id: FORMAT_COMPARATOR_ID,
        comparator: crate::config::format_comparator,
    };
const LOG_FILE_RESTART: rcode_config_contract::RestartDeclaration =
    rcode_config_contract::RestartDeclaration {
        path: LOG_FILE_PATH,
        comparator_id: LOG_FILE_COMPARATOR_ID,
        comparator: crate::config::log_file_comparator,
    };

/// Registers the exact observability fields and their pure typed facts (`CQC-API-01`).
pub(crate) fn register_owner(
    registry: &BindingRegistry,
    context: &ConfigResolutionContext,
) -> CoreResult<OwnerRegistration> {
    let owner = registry.register_owner(OwnerDeclaration::new(
        "observability",
        NAMESPACE,
        "observability.config.validate",
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Ignore,
        vec![
            field(
                LOG_FILTER_FIELD,
                LOG_FILTER_PATH,
                LOG_FILTER.id(),
                DEFAULT_LOG_FILTER.id(),
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
            ),
            field(
                FORMAT_FIELD,
                FORMAT_PATH,
                FORMAT.id(),
                DEFAULT_FORMAT.id(),
                FieldNull::Reject,
                ApplyTiming::Restart,
                Some(FORMAT_RESTART),
            ),
            field(
                LOG_FILE_FIELD,
                LOG_FILE_PATH,
                LOG_FILE.id(),
                DEFAULT_LOG_FILE.id(),
                FieldNull::ExplicitNone,
                ApplyTiming::Restart,
                Some(LOG_FILE_RESTART),
            ),
            field(
                TRACK_TOKEN_USAGE_FIELD,
                TRACK_TOKEN_USAGE_PATH,
                TRACK_TOKEN_USAGE.id(),
                DEFAULT_TRACK_TOKEN_USAGE.id(),
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
            ),
            field(
                TRACK_TOOL_LATENCY_FIELD,
                TRACK_TOOL_LATENCY_PATH,
                TRACK_TOOL_LATENCY.id(),
                DEFAULT_TRACK_TOOL_LATENCY.id(),
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
            ),
            field(
                TRACK_SUBAGENT_TREE_FIELD,
                TRACK_SUBAGENT_TREE_PATH,
                TRACK_SUBAGENT_TREE.id(),
                DEFAULT_TRACK_SUBAGENT_TREE.id(),
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
            ),
        ],
    ));

    register_facts(&owner, context)?;
    register_presentation(&owner)?;
    Ok(owner)
}

fn field(
    key: FieldKey,
    path: FieldPath,
    final_value: FactId,
    default_value: FactId,
    null: FieldNull,
    apply: ApplyTiming,
    restart: Option<rcode_config_contract::RestartDeclaration>,
) -> FieldDeclaration {
    FieldDeclaration::new(
        key,
        path,
        final_value,
        Some(default_value),
        FieldAbsent::DefaultFact,
        null,
        apply,
        restart,
        DisclosurePolicy::OwnerSafeProjection,
        PersistenceSensitivity::Ordinary,
    )
}

fn context_copy(context: &ConfigResolutionContext) -> ConfigResolutionContext {
    ConfigResolutionContext::new(context.home_dir().map(Path::to_path_buf))
}

fn register_facts(
    owner: &OwnerRegistration,
    context: &ConfigResolutionContext,
) -> CoreResult<()> {
    owner.register_fact(FactDeclaration::new(
        DEFAULT_LOG_FILTER,
        context_copy(context),
        [],
        [],
        default_log_filter,
    ))?;
    owner.register_fact(FactDeclaration::new(
        LOG_FILTER,
        context_copy(context),
        [LOG_FILTER_FIELD],
        [InputDeclaration::required(DEFAULT_LOG_FILTER)],
        log_filter,
    ))?;
    owner.register_fact(FactDeclaration::new(
        DEFAULT_FORMAT,
        context_copy(context),
        [],
        [],
        default_format,
    ))?;
    owner.register_fact(FactDeclaration::new(
        FORMAT,
        context_copy(context),
        [FORMAT_FIELD],
        [InputDeclaration::required(DEFAULT_FORMAT)],
        format,
    ))?;
    owner.register_fact(FactDeclaration::new(
        DEFAULT_LOG_FILE,
        context_copy(context),
        [],
        [],
        default_log_file,
    ))?;
    owner.register_fact(FactDeclaration::new(
        LOG_FILE,
        context_copy(context),
        [LOG_FILE_FIELD],
        [InputDeclaration::required(DEFAULT_LOG_FILE)],
        log_file,
    ))?;
    owner.register_fact(FactDeclaration::new(
        DEFAULT_TRACK_TOKEN_USAGE,
        context_copy(context),
        [],
        [],
        default_track_token_usage,
    ))?;
    owner.register_fact(FactDeclaration::new(
        TRACK_TOKEN_USAGE,
        context_copy(context),
        [TRACK_TOKEN_USAGE_FIELD],
        [InputDeclaration::required(DEFAULT_TRACK_TOKEN_USAGE)],
        track_token_usage,
    ))?;
    owner.register_fact(FactDeclaration::new(
        DEFAULT_TRACK_TOOL_LATENCY,
        context_copy(context),
        [],
        [],
        default_track_tool_latency,
    ))?;
    owner.register_fact(FactDeclaration::new(
        TRACK_TOOL_LATENCY,
        context_copy(context),
        [TRACK_TOOL_LATENCY_FIELD],
        [InputDeclaration::required(DEFAULT_TRACK_TOOL_LATENCY)],
        track_tool_latency,
    ))?;
    owner.register_fact(FactDeclaration::new(
        DEFAULT_TRACK_SUBAGENT_TREE,
        context_copy(context),
        [],
        [],
        default_track_subagent_tree,
    ))?;
    owner.register_fact(FactDeclaration::new(
        TRACK_SUBAGENT_TREE,
        context_copy(context),
        [TRACK_SUBAGENT_TREE_FIELD],
        [InputDeclaration::required(DEFAULT_TRACK_SUBAGENT_TREE)],
        track_subagent_tree,
    ))?;
    Ok(())
}

fn register_presentation(owner: &OwnerRegistration) -> CoreResult<()> {
    for (key, description, syntax, final_value, default_value, field, guide) in [
        (
            LOG_FILTER_PRESENTATION,
            "filter diagnostic log output",
            InputSyntax::ConstrainedString("valid EnvFilter directive syntax"),
            LOG_FILTER.id(),
            DEFAULT_LOG_FILTER.id(),
            LOG_FILTER_FIELD,
            Some(LOG_FILTER_GUIDE),
        ),
        (
            FORMAT_PRESENTATION,
            "choose the format for diagnostic log output",
            InputSyntax::Enum(&["compact", "pretty", "json"]),
            FORMAT.id(),
            DEFAULT_FORMAT.id(),
            FORMAT_FIELD,
            Some(FORMAT_GUIDE),
        ),
        (
            LOG_FILE_PRESENTATION,
            "write diagnostic logs to a file",
            InputSyntax::ConstrainedString("file path; expands home; no trailing separator or final . or .."),
            LOG_FILE.id(),
            DEFAULT_LOG_FILE.id(),
            LOG_FILE_FIELD,
            Some(LOG_FILE_GUIDE),
        ),
        (
            TRACK_TOKEN_USAGE_PRESENTATION,
            "track token-usage metrics",
            InputSyntax::Bool,
            TRACK_TOKEN_USAGE.id(),
            DEFAULT_TRACK_TOKEN_USAGE.id(),
            TRACK_TOKEN_USAGE_FIELD,
            None,
        ),
        (
            TRACK_TOOL_LATENCY_PRESENTATION,
            "track tool-latency metrics",
            InputSyntax::Bool,
            TRACK_TOOL_LATENCY.id(),
            DEFAULT_TRACK_TOOL_LATENCY.id(),
            TRACK_TOOL_LATENCY_FIELD,
            None,
        ),
        (
            TRACK_SUBAGENT_TREE_PRESENTATION,
            "track subagent-tree metrics",
            InputSyntax::Bool,
            TRACK_SUBAGENT_TREE.id(),
            DEFAULT_TRACK_SUBAGENT_TREE.id(),
            TRACK_SUBAGENT_TREE_FIELD,
            None,
        ),
    ] {
        let declaration = PresentationDeclaration::new(
            key,
            description,
            [final_value, default_value],
            [field],
        )
        .with_syntax(syntax);
        let declaration = match guide {
            Some(guide) => declaration.with_guide(guide),
            None => declaration,
        };
        owner.register_presentation(declaration)?;
    }
    Ok(())
}

/// Evaluates typed facts against one caller-selected snapshot (`CQC-API-01`).
pub(crate) fn evaluate_config(
    owner: &OwnerRegistration,
    graph: &BindingGraph,
    snapshot: Arc<ConfigSnapshot>,
) -> CoreResult<ObservabilityConfig> {
    let evaluation = owner.evaluation(graph, snapshot)?;
    config_from_evaluation(&evaluation)
}

pub(crate) fn config_from_evaluation(
    evaluation: &OwnerEvaluation,
) -> CoreResult<ObservabilityConfig> {
    Ok(ObservabilityConfig {
        log_filter: evaluation.get(&LOG_FILTER)?.as_ref().clone(),
        format: evaluation.get(&FORMAT)?.as_ref().clone(),
        log_file: evaluation.get(&LOG_FILE)?.as_ref().clone(),
        track_token_usage: *evaluation.get(&TRACK_TOKEN_USAGE)?,
        track_tool_latency: *evaluation.get(&TRACK_TOOL_LATENCY)?,
        track_subagent_tree: *evaluation.get(&TRACK_SUBAGENT_TREE)?,
    })
}

pub(crate) fn tracking_from_evaluation(
    evaluation: &OwnerEvaluation,
) -> CoreResult<crate::metrics::TrackingConfig> {
    Ok(crate::metrics::TrackingConfig {
        token_usage: *evaluation.get(&TRACK_TOKEN_USAGE)?,
        tool_latency: *evaluation.get(&TRACK_TOOL_LATENCY)?,
        subagent_tree: *evaluation.get(&TRACK_SUBAGENT_TREE)?,
    })
}

fn default_log_filter(_: &Candidate<'_>, _: &rcode_config_contract::DeclaredInputs<'_>) -> CoreResult<String> {
    Ok(ObservabilityConfig::default().log_filter)
}

fn log_filter(
    candidate: &Candidate<'_>,
    inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<String> {
    field_or_default(candidate, inputs, &LOG_FILTER_FIELD, &DEFAULT_LOG_FILTER, parse_value)
}

fn default_format(_: &Candidate<'_>, _: &rcode_config_contract::DeclaredInputs<'_>) -> CoreResult<LogFormat> {
    Ok(ObservabilityConfig::default().format)
}

fn format(
    candidate: &Candidate<'_>,
    inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<LogFormat> {
    field_or_default(candidate, inputs, &FORMAT_FIELD, &DEFAULT_FORMAT, parse_value)
}

fn default_log_file(_: &Candidate<'_>, _: &rcode_config_contract::DeclaredInputs<'_>) -> CoreResult<Option<PathBuf>> {
    Ok(ObservabilityConfig::default().log_file)
}

fn log_file(
    candidate: &Candidate<'_>,
    inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<Option<PathBuf>> {
    field_or_default(
        candidate,
        inputs,
        &LOG_FILE_FIELD,
        &DEFAULT_LOG_FILE,
        parse_log_file,
    )
}

fn default_track_token_usage(
    _: &Candidate<'_>,
    _: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<bool> {
    Ok(ObservabilityConfig::default().track_token_usage)
}

fn track_token_usage(
    candidate: &Candidate<'_>,
    inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<bool> {
    field_or_default(
        candidate,
        inputs,
        &TRACK_TOKEN_USAGE_FIELD,
        &DEFAULT_TRACK_TOKEN_USAGE,
        parse_value,
    )
}

fn default_track_tool_latency(
    _: &Candidate<'_>,
    _: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<bool> {
    Ok(ObservabilityConfig::default().track_tool_latency)
}

fn track_tool_latency(
    candidate: &Candidate<'_>,
    inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<bool> {
    field_or_default(
        candidate,
        inputs,
        &TRACK_TOOL_LATENCY_FIELD,
        &DEFAULT_TRACK_TOOL_LATENCY,
        parse_value,
    )
}

fn default_track_subagent_tree(
    _: &Candidate<'_>,
    _: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<bool> {
    Ok(ObservabilityConfig::default().track_subagent_tree)
}

fn track_subagent_tree(
    candidate: &Candidate<'_>,
    inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<bool> {
    field_or_default(
        candidate,
        inputs,
        &TRACK_SUBAGENT_TREE_FIELD,
        &DEFAULT_TRACK_SUBAGENT_TREE,
        parse_value,
    )
}

fn field_or_default<T: Clone + Send + Sync + 'static>(
    candidate: &Candidate<'_>,
    inputs: &rcode_config_contract::DeclaredInputs<'_>,
    field: &FieldKey,
    default: &FactKey<T>,
    parse: fn(Value, &ConfigResolutionContext) -> CoreResult<T>,
) -> CoreResult<T> {
    match candidate.with_raw_field(field, |document, path| raw_field(document, path))? {
        Some(value) => parse(value, candidate.context()),
        None => Ok(inputs.get(default)?.as_ref().clone()),
    }
}

fn raw_field(document: &ConfigDocument, path: &FieldPath) -> CoreResult<Option<Value>> {
    let [namespace, field] = path.segments() else {
        return Err(CoreError::Config("invalid observability configuration field".to_string()));
    };
    match document.get(*namespace) {
        None => Ok(None),
        Some(Value::Object(section)) => Ok(section.get(*field).cloned()),
        Some(_) => Err(ConfigReadError::Section.into()),
    }
}

fn parse_value<T: DeserializeOwned + Send + Sync + 'static>(
    value: Value,
    _: &ConfigResolutionContext,
) -> CoreResult<T> {
    serde_json::from_value(value).map_err(|_| ConfigReadError::Section.into())
}

fn parse_log_file(
    value: Value,
    context: &ConfigResolutionContext,
) -> CoreResult<Option<PathBuf>> {
    match &value {
        Value::Null => Ok(None),
        Value::String(path) if !is_file_shaped_path(path) => {
            Err(ConfigReadError::DirectoryShapedPath.into())
        }
        Value::String(_) => resolve_log_file(Some(&value), context)
            .map_err(|error| CoreError::from(ConfigReadError::Value(error))),
        _ => Err(ConfigReadError::Section.into()),
    }
}

/// Registers the canonical fail-fast owner projection hook (`CQC-API-02`).
pub(crate) fn register_presentation_hook(
    scope: &Scope,
    owner: OwnerRegistration,
) -> CoreResult<()> {
    scope.hooks().register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_scope, batch: &mut PresentationBatch| {
        let owner = owner.clone();
        Box::pin(async move {
            batch.for_owner(&owner, |payload: &mut ConfigPresentationPayload| {
                project_presentation(payload, &owner)
            })?;
            Ok(HookOutcome::Continue)
        })
    })
}

fn project_presentation(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
) -> CoreResult<()> {
    let key = *payload.request().metadata.key();
    if payload.is_default_only() {
        match key {
            k if k == LOG_FILTER_PRESENTATION => {
                push_default_only(payload, owner, k, &DEFAULT_LOG_FILTER, project_log_filter_value)?;
            }
            k if k == FORMAT_PRESENTATION => {
                push_default_only(payload, owner, k, &DEFAULT_FORMAT, project_format_value)?;
            }
            k if k == LOG_FILE_PRESENTATION => {
                push_default_only(payload, owner, k, &DEFAULT_LOG_FILE, project_log_file_option)?;
            }
            k if k == TRACK_TOKEN_USAGE_PRESENTATION => {
                push_default_only(payload, owner, k, &DEFAULT_TRACK_TOKEN_USAGE, project_bool_value)?;
            }
            k if k == TRACK_TOOL_LATENCY_PRESENTATION => {
                push_default_only(payload, owner, k, &DEFAULT_TRACK_TOOL_LATENCY, project_bool_value)?;
            }
            k if k == TRACK_SUBAGENT_TREE_PRESENTATION => {
                push_default_only(payload, owner, k, &DEFAULT_TRACK_SUBAGENT_TREE, project_bool_value)?;
            }
            _ => {}
        }
        return Ok(());
    }
    if key == LOG_FILTER_PRESENTATION {
        project_string(payload, owner, key, &DEFAULT_LOG_FILTER, &LOG_FILTER, ApplyTiming::Immediate)?;
    } else if key == FORMAT_PRESENTATION {
        project_format(payload, owner, key)?;
    } else if key == LOG_FILE_PRESENTATION {
        project_log_file(payload, owner, key)?;
    } else if key == TRACK_TOKEN_USAGE_PRESENTATION {
        project_bool(payload, owner, key, &DEFAULT_TRACK_TOKEN_USAGE, &TRACK_TOKEN_USAGE)?;
    } else if key == TRACK_TOOL_LATENCY_PRESENTATION {
        project_bool(payload, owner, key, &DEFAULT_TRACK_TOOL_LATENCY, &TRACK_TOOL_LATENCY)?;
    } else if key == TRACK_SUBAGENT_TREE_PRESENTATION {
        project_bool(payload, owner, key, &DEFAULT_TRACK_SUBAGENT_TREE, &TRACK_SUBAGENT_TREE)?;
    }
    Ok(())
}

fn push_default_only<T: Send + Sync + 'static>(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
    default_fact: &FactKey<T>,
    project: fn(&T) -> SafeDisplayValue,
) -> CoreResult<()> {
    let Some(value) = payload.evaluation(owner, &key, default_fact)? else {
        return Ok(());
    };
    payload.push(owner, PresentationRow::default_only(key, Some(project(value.as_ref()))))
}

fn project_log_filter_value(value: &String) -> SafeDisplayValue {
    SafeDisplayValue::string(value.as_str())
}

fn project_format_value(value: &LogFormat) -> SafeDisplayValue {
    SafeDisplayValue::string(format_name(value))
}

fn project_log_file_option(value: &Option<PathBuf>) -> SafeDisplayValue {
    value.as_deref().map(display_path).unwrap_or_else(SafeDisplayValue::absent)
}

fn project_bool_value(value: &bool) -> SafeDisplayValue {
    SafeDisplayValue::boolean(*value)
}

fn project_string(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
    default_fact: &FactKey<String>,
    final_fact: &FactKey<String>,
    apply: ApplyTiming,
) -> CoreResult<()> {
    let Some(default) = payload.evaluation(owner, &key, default_fact)? else {
        return Ok(());
    };
    let Some(effective) = payload.evaluation(owner, &key, final_fact)? else {
        return Ok(());
    };
    push_row(
        payload,
        owner,
        key,
        Some(project_log_filter_value(default.as_ref())),
        project_log_filter_value(effective.as_ref()),
        apply,
    )
}

fn project_format(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
) -> CoreResult<()> {
    let Some(default) = payload.evaluation(owner, &key, &DEFAULT_FORMAT)? else {
        return Ok(());
    };
    let Some(effective) = payload.evaluation(owner, &key, &FORMAT)? else {
        return Ok(());
    };
    push_row(
        payload,
        owner,
        key,
        Some(project_format_value(default.as_ref())),
        project_format_value(effective.as_ref()),
        ApplyTiming::Restart,
    )
}

fn project_log_file(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
) -> CoreResult<()> {
    let Some(default) = payload.evaluation(owner, &key, &DEFAULT_LOG_FILE)? else {
        return Ok(());
    };
    let Some(effective) = payload.evaluation(owner, &key, &LOG_FILE)? else {
        return Ok(());
    };
    let default = Some(project_log_file_option(default.as_ref()));
    let effective = project_log_file_option(effective.as_ref());
    push_row(payload, owner, key, default, effective, ApplyTiming::Restart)
}

fn project_bool(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
    default_fact: &FactKey<bool>,
    final_fact: &FactKey<bool>,
) -> CoreResult<()> {
    let Some(default) = payload.evaluation(owner, &key, default_fact)? else {
        return Ok(());
    };
    let Some(effective) = payload.evaluation(owner, &key, final_fact)? else {
        return Ok(());
    };
    push_row(
        payload,
        owner,
        key,
        Some(project_bool_value(default.as_ref())),
        project_bool_value(effective.as_ref()),
        ApplyTiming::Immediate,
    )
}

fn push_row(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
    default: Option<SafeDisplayValue>,
    effective: SafeDisplayValue,
    apply: ApplyTiming,
) -> CoreResult<()> {
    let source = merged_source_flags(payload);
    payload.push(
        owner,
        PresentationRow::new(
            key,
            Disclosure::Known(default),
            Disclosure::Known(effective),
            Disclosure::Known(apply),
            source,
        ),
    )
}

fn merged_source_flags(payload: &ConfigPresentationPayload) -> Disclosure<SourceFlags> {
    let mut merged = SourceFlags::default();
    for field in payload.request().metadata.field_closure() {
        let Disclosure::Known(source) = payload.evidence().source(field) else {
            return Disclosure::Withheld;
        };
        merged.built_in_default |= source.built_in_default;
        merged.preset_default |= source.preset_default;
        merged.file |= source.file;
        merged.preset_override |= source.preset_override;
        merged.environment_override |= source.environment_override;
        merged.extension_override |= source.extension_override;
        merged.temporary_overlay |= source.temporary_overlay;
        merged.session_override |= source.session_override;
        merged.agent_override |= source.agent_override;
    }
    Disclosure::Known(merged)
}


fn format_name(format: &LogFormat) -> &'static str {
    match format {
        LogFormat::Compact => "compact",
        LogFormat::Pretty => "pretty",
        LogFormat::Json => "json",
    }
}

fn display_path(path: &Path) -> SafeDisplayValue {
    SafeDisplayValue::string(path.to_string_lossy().into_owned())
}

#[cfg(test)]
mod guide_tests {
    use super::*;

    #[test]
    fn recommended_keys_have_verified_usage_guides() {
        let registry = BindingRegistry::new();
        let context = ConfigResolutionContext::new(None);
        register_owner(&registry, &context).expect("register observability owner");
        let graph = registry.verify().expect("valid observability binding graph");

        for key in [LOG_FILTER_PRESENTATION, FORMAT_PRESENTATION, LOG_FILE_PRESENTATION] {
            let metadata = graph
                .presentation_metadata_iter()
                .find(|metadata| *metadata.key() == key)
                .expect("presentation metadata");
            let guide = metadata.guide().expect("recommended key has a usage guide");
            assert!(!guide.trim().is_empty());
            assert!(guide.chars().count() <= 8_000);
            assert!(guide
                .chars()
                .all(|character| !character.is_control() || character == '\n' || character == '\t'));
            assert!(guide.contains("```toml"));
        }

        for key in [
            TRACK_TOKEN_USAGE_PRESENTATION,
            TRACK_TOOL_LATENCY_PRESENTATION,
            TRACK_SUBAGENT_TREE_PRESENTATION,
        ] {
            let metadata = graph
                .presentation_metadata_iter()
                .find(|metadata| *metadata.key() == key)
                .expect("tracking presentation metadata");
            assert!(metadata.guide().is_none(), "plain tracking toggles do not need guides");
        }
    }
}
