//! Global `workspace_trust` CQC leaves, safe presentation, live root settings, and
//! `config.validate` last-good participation (`WTR-API-02`, `CQC-API-01..02`).

use rcode_config_contract::{
    ApplyTiming, ArraySyntax, BindingRegistry, Candidate, ConfigPresentationPayload,
    DeclaredInputs, Disclosure, DisclosurePolicy, FactDeclaration, FactId, FactKey, FieldAbsent,
    FieldDeclaration, FieldKey, FieldNull, FieldPath, FieldScope, InputDeclaration, InputSyntax,
    IntegerSyntax, OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity,
    PresentationBatch, PresentationDeclaration, PresentationKey, PresentationRow, SafeDisplayValue,
    SectionAbsent, SectionNull, UnknownFields, CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigResolutionContext, CoreError, CoreResult, HookOutcome,
    Scope, HOOK_CONFIG_VALIDATE,
};
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::Arc;

pub(crate) const SECTION: &str = "workspace_trust";
const INSTRUCTIONS_SECTION: &str = "instructions";
const OWNER: &str = "workspace_trust";
const VALIDATOR_ID: &str = "workspace_trust.validate";

const ENABLED_FIELD: FieldKey = FieldKey::new("enabled");
const ENABLED_PATH: FieldPath = FieldPath::new(&["workspace_trust", "enabled"]);
const INSTRUCTIONS_ENABLED_FIELD: FieldKey = FieldKey::new("instructions.enabled");
const INSTRUCTIONS_ENABLED_PATH: FieldPath =
    FieldPath::new(&["workspace_trust", "instructions", "enabled"]);
const FILENAMES_FIELD: FieldKey = FieldKey::new("instructions.filenames");
const FILENAMES_PATH: FieldPath =
    FieldPath::new(&["workspace_trust", "instructions", "filenames"]);
const MAX_DEPTH_FIELD: FieldKey = FieldKey::new("instructions.max_depth");
const MAX_DEPTH_PATH: FieldPath =
    FieldPath::new(&["workspace_trust", "instructions", "max_depth"]);
const MAX_REFERENCE_DEPTH_FIELD: FieldKey = FieldKey::new("instructions.max_reference_depth");
const MAX_REFERENCE_DEPTH_PATH: FieldPath =
    FieldPath::new(&["workspace_trust", "instructions", "max_reference_depth"]);
const MAX_CHARS_FIELD: FieldKey = FieldKey::new("instructions.max_chars");
const MAX_CHARS_PATH: FieldPath =
    FieldPath::new(&["workspace_trust", "instructions", "max_chars"]);

static ENABLED_DEFAULT: FactKey<bool> = FactKey::new("workspace_trust.enabled.default");
static ENABLED_VALUE: FactKey<bool> = FactKey::new("workspace_trust.enabled.value");
static INSTRUCTIONS_ENABLED_DEFAULT: FactKey<bool> =
    FactKey::new("workspace_trust.instructions.enabled.default");
static INSTRUCTIONS_ENABLED_VALUE: FactKey<bool> =
    FactKey::new("workspace_trust.instructions.enabled.value");
static FILENAMES_DEFAULT: FactKey<Vec<String>> =
    FactKey::new("workspace_trust.instructions.filenames.default");
static FILENAMES_VALUE: FactKey<Vec<String>> =
    FactKey::new("workspace_trust.instructions.filenames.value");
static MAX_DEPTH_DEFAULT: FactKey<usize> =
    FactKey::new("workspace_trust.instructions.max_depth.default");
static MAX_DEPTH_VALUE: FactKey<usize> =
    FactKey::new("workspace_trust.instructions.max_depth.value");
static MAX_REFERENCE_DEPTH_DEFAULT: FactKey<usize> =
    FactKey::new("workspace_trust.instructions.max_reference_depth.default");
static MAX_REFERENCE_DEPTH_VALUE: FactKey<usize> =
    FactKey::new("workspace_trust.instructions.max_reference_depth.value");
static MAX_CHARS_DEFAULT: FactKey<usize> =
    FactKey::new("workspace_trust.instructions.max_chars.default");
static MAX_CHARS_VALUE: FactKey<usize> =
    FactKey::new("workspace_trust.instructions.max_chars.value");

const ENABLED_PRESENTATION: PresentationKey =
    PresentationKey::new("workspace_trust.enabled", ENABLED_PATH);
const INSTRUCTIONS_ENABLED_PRESENTATION: PresentationKey =
    PresentationKey::new("workspace_trust.instructions.enabled", INSTRUCTIONS_ENABLED_PATH);
const FILENAMES_PRESENTATION: PresentationKey =
    PresentationKey::new("workspace_trust.instructions.filenames", FILENAMES_PATH);
const MAX_DEPTH_PRESENTATION: PresentationKey =
    PresentationKey::new("workspace_trust.instructions.max_depth", MAX_DEPTH_PATH);
const MAX_REFERENCE_DEPTH_PRESENTATION: PresentationKey =
    PresentationKey::new("workspace_trust.instructions.max_reference_depth", MAX_REFERENCE_DEPTH_PATH);
const MAX_CHARS_PRESENTATION: PresentationKey =
    PresentationKey::new("workspace_trust.instructions.max_chars", MAX_CHARS_PATH);

const NONNEGATIVE_INTEGER: IntegerSyntax = IntegerSyntax { min: Some(0), max: None, rule: None };
const POSITIVE_INTEGER: IntegerSyntax = IntegerSyntax { min: Some(1), max: None, rule: None };
static FILENAMES_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::ConstrainedString(
        "plain file name (no path separators, control characters, or edge spaces)",
    ),
    min_items: None,
    max_items: None,
    unique: true,
    rule: Some("unique plain file names in probe order"),
});

const DEFAULT_MAX_DEPTH: usize = 8;
const DEFAULT_MAX_REFERENCE_DEPTH: usize = 4;
const DEFAULT_MAX_CHARS: usize = 32768;

/// Validated `workspace_trust.instructions` settings read from root live configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct InstructionSettings {
    pub(crate) enabled: bool,
    pub(crate) filenames: Vec<String>,
    pub(crate) max_depth: usize,
    pub(crate) max_reference_depth: usize,
    pub(crate) max_chars: usize,
}

impl Default for InstructionSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            filenames: default_filenames(),
            max_depth: DEFAULT_MAX_DEPTH,
            max_reference_depth: DEFAULT_MAX_REFERENCE_DEPTH,
            max_chars: DEFAULT_MAX_CHARS,
        }
    }
}

fn default_filenames() -> Vec<String> {
    vec!["AGENTS.md".to_string()]
}

pub(crate) fn enabled_from_document(document: &ConfigDocument) -> bool {
    section_of(document)
        .and_then(|section| section.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(true)
}

/// Reads the live master switch from root `ConfigStore::current()` (never pinned/project views).
pub(crate) fn master_enabled(root: &Scope) -> bool {
    enabled_from_document(root.config_store().current().document())
}

/// Reads `instructions` leaves from a document with per-field defaults for absent/invalid values.
pub(crate) fn instruction_settings_from_document(document: &ConfigDocument) -> InstructionSettings {
    let defaults = InstructionSettings::default();
    let Some(section) = section_of(document)
        .and_then(|map| map.get(INSTRUCTIONS_SECTION))
        .and_then(Value::as_object)
    else {
        return defaults;
    };
    InstructionSettings {
        enabled: section.get("enabled").and_then(Value::as_bool).unwrap_or(defaults.enabled),
        filenames: section
            .get("filenames")
            .and_then(parse_filenames)
            .unwrap_or(defaults.filenames),
        max_depth: section
            .get("max_depth")
            .and_then(parse_nonnegative_usize)
            .unwrap_or(defaults.max_depth),
        max_reference_depth: section
            .get("max_reference_depth")
            .and_then(parse_nonnegative_usize)
            .unwrap_or(defaults.max_reference_depth),
        max_chars: section
            .get("max_chars")
            .and_then(parse_positive_usize)
            .unwrap_or(defaults.max_chars),
    }
}

/// Reads live `instructions` settings from root `ConfigStore::current()` (never pinned/session views).
pub(crate) fn instruction_settings(root: &Scope) -> InstructionSettings {
    instruction_settings_from_document(root.config_store().current().document())
}

fn section_of(document: &ConfigDocument) -> Option<&serde_json::Map<String, Value>> {
    document.get(SECTION).and_then(Value::as_object)
}

fn raw_field<'a>(document: &'a ConfigDocument, path: &FieldPath) -> Option<&'a Value> {
    let mut segments = path.segments().iter();
    let first = segments.next()?;
    let mut value = document.get(*first)?;
    for segment in segments {
        value = value.get(*segment)?;
    }
    Some(value)
}

fn is_plain_filename(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.contains('/')
        && !name.contains('\\')
        && !name.chars().any(char::is_control)
        && name.trim() == name
}

fn parse_filenames(value: &Value) -> Option<Vec<String>> {
    let items = value.as_array()?;
    let mut seen = BTreeSet::new();
    let mut names = Vec::with_capacity(items.len());
    for item in items {
        let name = item.as_str()?;
        if !is_plain_filename(name) || !seen.insert(name.to_string()) {
            return None;
        }
        names.push(name.to_string());
    }
    Some(names)
}

fn parse_nonnegative_usize(value: &Value) -> Option<usize> {
    value.as_u64().and_then(|number| usize::try_from(number).ok())
}

fn parse_positive_usize(value: &Value) -> Option<usize> {
    parse_nonnegative_usize(value).filter(|number| *number > 0)
}

fn leaf_declaration(
    key: FieldKey,
    path: FieldPath,
    final_value: FactId,
    default_value: FactId,
) -> FieldDeclaration {
    FieldDeclaration::new(
        key,
        path,
        final_value,
        Some(default_value),
        FieldAbsent::DefaultFact,
        FieldNull::Reject,
        ApplyTiming::Immediate,
        None,
        DisclosurePolicy::OwnerSafeProjection,
        PersistenceSensitivity::Ordinary,
    )
    .with_scope(FieldScope::Global)
}

fn register_facts(owner: &OwnerRegistration) -> CoreResult<()> {
    let context = || ConfigResolutionContext::new(None);
    owner.register_fact(FactDeclaration::new(
        ENABLED_DEFAULT,
        context(),
        [],
        [],
        |_, _| Ok(true),
    ))?;
    owner.register_fact(FactDeclaration::new(
        ENABLED_VALUE,
        context(),
        [ENABLED_FIELD],
        [InputDeclaration::required(ENABLED_DEFAULT)],
        |candidate, inputs| {
            defaulted_value(candidate, inputs, &ENABLED_FIELD, &ENABLED_DEFAULT, |value| value.as_bool())
        },
    ))?;

    owner.register_fact(FactDeclaration::new(
        INSTRUCTIONS_ENABLED_DEFAULT,
        context(),
        [],
        [],
        |_, _| Ok(InstructionSettings::default().enabled),
    ))?;
    owner.register_fact(FactDeclaration::new(
        INSTRUCTIONS_ENABLED_VALUE,
        context(),
        [INSTRUCTIONS_ENABLED_FIELD],
        [InputDeclaration::required(INSTRUCTIONS_ENABLED_DEFAULT)],
        |candidate, inputs| {
            defaulted_value(
                candidate,
                inputs,
                &INSTRUCTIONS_ENABLED_FIELD,
                &INSTRUCTIONS_ENABLED_DEFAULT,
                |value| value.as_bool(),
            )
        },
    ))?;

    owner.register_fact(FactDeclaration::new(
        FILENAMES_DEFAULT,
        context(),
        [],
        [],
        |_, _| Ok(default_filenames()),
    ))?;
    owner.register_fact(FactDeclaration::new(
        FILENAMES_VALUE,
        context(),
        [FILENAMES_FIELD],
        [InputDeclaration::required(FILENAMES_DEFAULT)],
        |candidate, inputs| {
            defaulted_value(candidate, inputs, &FILENAMES_FIELD, &FILENAMES_DEFAULT, parse_filenames)
        },
    ))?;

    owner.register_fact(FactDeclaration::new(
        MAX_DEPTH_DEFAULT,
        context(),
        [],
        [],
        |_, _| Ok(DEFAULT_MAX_DEPTH),
    ))?;
    owner.register_fact(FactDeclaration::new(
        MAX_DEPTH_VALUE,
        context(),
        [MAX_DEPTH_FIELD],
        [InputDeclaration::required(MAX_DEPTH_DEFAULT)],
        |candidate, inputs| {
            defaulted_value(
                candidate,
                inputs,
                &MAX_DEPTH_FIELD,
                &MAX_DEPTH_DEFAULT,
                parse_nonnegative_usize,
            )
        },
    ))?;

    owner.register_fact(FactDeclaration::new(
        MAX_REFERENCE_DEPTH_DEFAULT,
        context(),
        [],
        [],
        |_, _| Ok(DEFAULT_MAX_REFERENCE_DEPTH),
    ))?;
    owner.register_fact(FactDeclaration::new(
        MAX_REFERENCE_DEPTH_VALUE,
        context(),
        [MAX_REFERENCE_DEPTH_FIELD],
        [InputDeclaration::required(MAX_REFERENCE_DEPTH_DEFAULT)],
        |candidate, inputs| {
            defaulted_value(
                candidate,
                inputs,
                &MAX_REFERENCE_DEPTH_FIELD,
                &MAX_REFERENCE_DEPTH_DEFAULT,
                parse_nonnegative_usize,
            )
        },
    ))?;

    owner.register_fact(FactDeclaration::new(
        MAX_CHARS_DEFAULT,
        context(),
        [],
        [],
        |_, _| Ok(DEFAULT_MAX_CHARS),
    ))?;
    owner.register_fact(FactDeclaration::new(
        MAX_CHARS_VALUE,
        context(),
        [MAX_CHARS_FIELD],
        [InputDeclaration::required(MAX_CHARS_DEFAULT)],
        |candidate, inputs| {
            defaulted_value(
                candidate,
                inputs,
                &MAX_CHARS_FIELD,
                &MAX_CHARS_DEFAULT,
                parse_positive_usize,
            )
        },
    ))?;
    Ok(())
}

fn defaulted_value<T: Clone + Send + Sync + 'static>(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
    field: &FieldKey,
    default: &FactKey<T>,
    parse: fn(&Value) -> Option<T>,
) -> CoreResult<T> {
    let raw = candidate.with_raw_field(field, |document, path| Ok(raw_field(document, path).cloned()))?;
    match raw {
        None => Ok(inputs.get(default)?.as_ref().clone()),
        Some(value) => parse(&value)
            .ok_or_else(|| CoreError::Config("invalid workspace_trust configuration field".to_string())),
    }
}

fn register_presentations(owner: &OwnerRegistration) -> CoreResult<()> {
    owner.register_presentation(
        PresentationDeclaration::new(
            ENABLED_PRESENTATION,
            "enable workspace trust gating and project instructions",
            [ENABLED_VALUE.id(), ENABLED_DEFAULT.id()],
            [ENABLED_FIELD],
        )
        .with_syntax(InputSyntax::Bool),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            INSTRUCTIONS_ENABLED_PRESENTATION,
            "enable loading project instruction files for trusted workspaces",
            [INSTRUCTIONS_ENABLED_VALUE.id(), INSTRUCTIONS_ENABLED_DEFAULT.id()],
            [INSTRUCTIONS_ENABLED_FIELD],
        )
        .with_syntax(InputSyntax::Bool),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            FILENAMES_PRESENTATION,
            "set the ordered plain project instruction filenames to probe",
            [FILENAMES_VALUE.id(), FILENAMES_DEFAULT.id()],
            [FILENAMES_FIELD],
        )
        .with_syntax(FILENAMES_SYNTAX),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            MAX_DEPTH_PRESENTATION,
            "set the maximum directory depth below the workspace root to probe for instructions",
            [MAX_DEPTH_VALUE.id(), MAX_DEPTH_DEFAULT.id()],
            [MAX_DEPTH_FIELD],
        )
        .with_syntax(InputSyntax::Integer(&NONNEGATIVE_INTEGER)),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            MAX_REFERENCE_DEPTH_PRESENTATION,
            "set the maximum reference hop depth for project instruction references (0 disables)",
            [MAX_REFERENCE_DEPTH_VALUE.id(), MAX_REFERENCE_DEPTH_DEFAULT.id()],
            [MAX_REFERENCE_DEPTH_FIELD],
        )
        .with_syntax(InputSyntax::Integer(&NONNEGATIVE_INTEGER)),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            MAX_CHARS_PRESENTATION,
            "set the maximum character budget of rendered project instructions",
            [MAX_CHARS_VALUE.id(), MAX_CHARS_DEFAULT.id()],
            [MAX_CHARS_FIELD],
        )
        .with_syntax(InputSyntax::Integer(&POSITIVE_INTEGER)),
    )?;
    Ok(())
}

fn present(payload: &mut ConfigPresentationPayload, owner: &OwnerRegistration) -> CoreResult<()> {
    let key = *payload.request().metadata.key();
    if key == ENABLED_PRESENTATION {
        project_row(payload, owner, key, &ENABLED_FIELD, &ENABLED_DEFAULT, &ENABLED_VALUE, |value| {
            SafeDisplayValue::boolean(*value)
        })
    } else if key == INSTRUCTIONS_ENABLED_PRESENTATION {
        project_row(
            payload,
            owner,
            key,
            &INSTRUCTIONS_ENABLED_FIELD,
            &INSTRUCTIONS_ENABLED_DEFAULT,
            &INSTRUCTIONS_ENABLED_VALUE,
            |value| SafeDisplayValue::boolean(*value),
        )
    } else if key == FILENAMES_PRESENTATION {
        project_row(payload, owner, key, &FILENAMES_FIELD, &FILENAMES_DEFAULT, &FILENAMES_VALUE, |values| {
            SafeDisplayValue::array(values.iter().map(|name| SafeDisplayValue::string(name.as_str())).collect())
        })
    } else if key == MAX_DEPTH_PRESENTATION {
        project_row(payload, owner, key, &MAX_DEPTH_FIELD, &MAX_DEPTH_DEFAULT, &MAX_DEPTH_VALUE, |value| {
            SafeDisplayValue::integer(*value as i128)
        })
    } else if key == MAX_REFERENCE_DEPTH_PRESENTATION {
        project_row(
            payload,
            owner,
            key,
            &MAX_REFERENCE_DEPTH_FIELD,
            &MAX_REFERENCE_DEPTH_DEFAULT,
            &MAX_REFERENCE_DEPTH_VALUE,
            |value| SafeDisplayValue::integer(*value as i128),
        )
    } else if key == MAX_CHARS_PRESENTATION {
        project_row(payload, owner, key, &MAX_CHARS_FIELD, &MAX_CHARS_DEFAULT, &MAX_CHARS_VALUE, |value| {
            SafeDisplayValue::integer(*value as i128)
        })
    } else {
        Ok(())
    }
}

fn project_row<T: Send + Sync + 'static>(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
    field: &FieldKey,
    default_fact: &FactKey<T>,
    effective_fact: &FactKey<T>,
    project: impl Fn(&T) -> SafeDisplayValue,
) -> CoreResult<()> {
    let default = payload
        .evaluation(owner, &key, default_fact)?
        .map(|value| project(value.as_ref()));
    if payload.is_default_only() {
        return payload.push(owner, PresentationRow::default_only(key, default));
    }
    let Some(effective) = payload.evaluation(owner, &key, effective_fact)? else {
        return Ok(());
    };
    let Some(declared) = payload
        .request()
        .metadata
        .field_closure()
        .iter()
        .find(|declared| declared.key() == field)
    else {
        return Ok(());
    };
    let Disclosure::Known(source) = payload.evidence().source(declared) else {
        return Ok(());
    };
    let row = PresentationRow::new(
        key,
        Disclosure::Known(default),
        Disclosure::Known(project(effective.as_ref())),
        Disclosure::Known(ApplyTiming::Immediate),
        Disclosure::Known(source),
    );
    payload.push(owner, row)
}

fn diagnostic(field: &'static str, code: &'static str, message: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new(OWNER, field, code, message)
}

fn validate_candidate(document: &ConfigDocument) -> Result<(), ConfigDiagnostic> {
    let Some(raw_section) = document.get(SECTION) else {
        return Ok(());
    };
    // Keep the historical master-leaf diagnostic for a non-table/null section.
    let Some(section) = raw_section.as_object() else {
        return Err(diagnostic(
            "workspace_trust.enabled",
            "invalid_boolean",
            "workspace_trust.enabled must be a boolean when present",
        ));
    };
    if section.get("enabled").is_some_and(|value| !value.is_boolean()) {
        return Err(diagnostic(
            "workspace_trust.enabled",
            "invalid_boolean",
            "workspace_trust.enabled must be a boolean when present",
        ));
    }
    let Some(raw_instructions) = section.get(INSTRUCTIONS_SECTION) else {
        return Ok(());
    };
    let Some(instructions) = raw_instructions.as_object() else {
        return Err(diagnostic(
            "workspace_trust.instructions",
            "invalid_table",
            "workspace_trust.instructions must be a table when present",
        ));
    };
    if instructions.get("enabled").is_some_and(|value| !value.is_boolean()) {
        return Err(diagnostic(
            "workspace_trust.instructions.enabled",
            "invalid_boolean",
            "workspace_trust.instructions.enabled must be a boolean when present",
        ));
    }
    if instructions.get("filenames").is_some_and(|value| parse_filenames(value).is_none()) {
        return Err(diagnostic(
            "workspace_trust.instructions.filenames",
            "invalid_filenames",
            "workspace_trust.instructions.filenames must contain unique plain file names",
        ));
    }
    if instructions.get("max_depth").is_some_and(|value| parse_nonnegative_usize(value).is_none()) {
        return Err(diagnostic(
            "workspace_trust.instructions.max_depth",
            "invalid_integer",
            "workspace_trust.instructions.max_depth must be a non-negative integer",
        ));
    }
    if instructions
        .get("max_reference_depth")
        .is_some_and(|value| parse_nonnegative_usize(value).is_none())
    {
        return Err(diagnostic(
            "workspace_trust.instructions.max_reference_depth",
            "invalid_integer",
            "workspace_trust.instructions.max_reference_depth must be a non-negative integer",
        ));
    }
    if instructions.get("max_chars").is_some_and(|value| parse_positive_usize(value).is_none()) {
        return Err(diagnostic(
            "workspace_trust.instructions.max_chars",
            "invalid_integer",
            "workspace_trust.instructions.max_chars must be a positive integer",
        ));
    }
    Ok(())
}

pub(crate) fn register_enabled_config(scope: &Scope) -> CoreResult<()> {
    let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
    let owner = registry.register_owner(OwnerDeclaration::new(
        OWNER,
        SECTION,
        VALIDATOR_ID,
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Ignore,
        vec![
            leaf_declaration(ENABLED_FIELD, ENABLED_PATH, ENABLED_VALUE.id(), ENABLED_DEFAULT.id()),
            leaf_declaration(
                INSTRUCTIONS_ENABLED_FIELD,
                INSTRUCTIONS_ENABLED_PATH,
                INSTRUCTIONS_ENABLED_VALUE.id(),
                INSTRUCTIONS_ENABLED_DEFAULT.id(),
            ),
            leaf_declaration(
                FILENAMES_FIELD,
                FILENAMES_PATH,
                FILENAMES_VALUE.id(),
                FILENAMES_DEFAULT.id(),
            ),
            leaf_declaration(
                MAX_DEPTH_FIELD,
                MAX_DEPTH_PATH,
                MAX_DEPTH_VALUE.id(),
                MAX_DEPTH_DEFAULT.id(),
            ),
            leaf_declaration(
                MAX_REFERENCE_DEPTH_FIELD,
                MAX_REFERENCE_DEPTH_PATH,
                MAX_REFERENCE_DEPTH_VALUE.id(),
                MAX_REFERENCE_DEPTH_DEFAULT.id(),
            ),
            leaf_declaration(
                MAX_CHARS_FIELD,
                MAX_CHARS_PATH,
                MAX_CHARS_VALUE.id(),
                MAX_CHARS_DEFAULT.id(),
            ),
        ],
    ));

    register_facts(&owner)?;
    register_presentations(&owner)?;

    let presentation_owner = owner.clone();
    scope.hooks().register(
        &CONFIG_CONTRACT_PRESENTATION,
        0,
        move |_, batch: &mut PresentationBatch| {
            let owner = presentation_owner.clone();
            Box::pin(async move {
                batch.for_owner(&owner, |payload| present(payload, &owner))?;
                Ok(HookOutcome::Continue)
            })
        },
    )?;

    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
        Box::pin(async move {
            if let Err(error) = validate_candidate(payload.candidate.document()) {
                payload.rejection_reason = Some(error);
                return Ok(HookOutcome::ShortCircuit);
            }
            Ok(HookOutcome::Continue)
        })
    })?;
    Ok(())
}

#[cfg(test)]
mod tests;
