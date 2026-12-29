//! Owner-local CQC declarations and typed checkpoint configuration facts.
//!
//! Spec: CSP-API-02, CSP-ACC-18, CQC-API-01..02

use crate::config::{self, CheckpointConfig};
use rcode_config_contract::{
    ApplyTiming, BindingGraph, BindingRegistry, Candidate, ConfigPresentationPayload,
    DeclaredInputs, Disclosure, DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent,
    FieldDeclaration, FieldKey, FieldNull, FieldPath, InputSyntax, IntegerSyntax, OwnerDeclaration,
    OwnerRegistration, PartialSection, PersistenceSensitivity, PresentationDeclaration,
    PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent, SectionNull, SourceFlags,
    UnknownFields,
};
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigResolutionContext, ConfigSnapshot,
    ConfigValidationPayload, CoreError, CoreResult, HookOutcome,
};
use serde_json::{Map, Value};
use std::path::{Path, PathBuf};
use std::sync::Arc;

// CQC owns each producer context by value; copy only the init-time immutable home snapshot.
fn context_copy(context: &ConfigResolutionContext) -> ConfigResolutionContext {
    ConfigResolutionContext::new(context.home_dir().map(Path::to_path_buf))
}

const OWNER: &str = "checkpoint_support";
const VALIDATOR: &str = "checkpoint_support.config";
const CONFIG_INVALID: &str = "invalid 'checkpoint' configuration";
const BINDINGS_INVALID: &str = "invalid checkpoint configuration bindings";

const DIRECTORY_FIELD: FieldKey = FieldKey::new("directory");
const RETENTION_FIELD: FieldKey = FieldKey::new("retention");
const DIRECTORY_PATH: FieldPath = FieldPath::new(&["checkpoint", "directory"]);
const RETENTION_PATH: FieldPath = FieldPath::new(&["checkpoint", "retention"]);

const DIRECTORY_VALUE: FactKey<PathBuf> = FactKey::new("checkpoint_support.resolved_directory");
const DIRECTORY_DEFAULT: FactKey<PathBuf> =
    FactKey::new("checkpoint_support.default_resolved_directory");
const RETENTION_VALUE: FactKey<usize> = FactKey::new("checkpoint_support.retention");
const RETENTION_DEFAULT: FactKey<usize> = FactKey::new("checkpoint_support.default_retention");

const DIRECTORY_APPLY: ApplyTiming = ApplyTiming::Restart;
const RETENTION_APPLY: ApplyTiming = ApplyTiming::NextUse;

const DIRECTORY_PRESENTATION: PresentationKey =
    PresentationKey::new("checkpoint.directory", DIRECTORY_PATH);
const RETENTION_PRESENTATION: PresentationKey =
    PresentationKey::new("checkpoint.retention", RETENTION_PATH);

pub(crate) fn register(
    registry: &BindingRegistry,
    context: &ConfigResolutionContext,
) -> CoreResult<OwnerRegistration> {
    let owner = registry.register_owner(OwnerDeclaration::new(
        OWNER,
        config::CONFIG_NAMESPACE,
        VALIDATOR,
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Ignore,
        vec![
            FieldDeclaration::new(
                DIRECTORY_FIELD,
                DIRECTORY_PATH,
                DIRECTORY_VALUE.id(),
                Some(DIRECTORY_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::TreatAsAbsent,
                DIRECTORY_APPLY,
                Some(rcode_config_contract::RestartDeclaration {
                    path: DIRECTORY_PATH,
                    comparator_id: config::DIRECTORY_COMPARATOR_ID,
                    comparator: config::compare_directory,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                RETENTION_FIELD,
                RETENTION_PATH,
                RETENTION_VALUE.id(),
                Some(RETENTION_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                RETENTION_APPLY,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
        ],
    ));

    owner.register_fact(FactDeclaration::new(
        DIRECTORY_DEFAULT,
        context_copy(context),
        [],
        [],
        compute_default_directory,
    ))?;
    owner.register_fact(FactDeclaration::new(
        DIRECTORY_VALUE,
        context_copy(context),
        [DIRECTORY_FIELD],
        [],
        compute_directory,
    ))?;
    owner.register_fact(FactDeclaration::new(
        RETENTION_DEFAULT,
        context_copy(context),
        [],
        [],
        compute_default_retention,
    ))?;
    owner.register_fact(FactDeclaration::new(
        RETENTION_VALUE,
        context_copy(context),
        [RETENTION_FIELD],
        [],
        compute_retention,
    ))?;
    owner.register_presentation(
        PresentationDeclaration::new(
            DIRECTORY_PRESENTATION,
            "set the root directory for checkpoint data",
            [DIRECTORY_VALUE.id(), DIRECTORY_DEFAULT.id()],
            [DIRECTORY_FIELD],
        )
        .with_syntax(InputSyntax::ConstrainedString("absolute path or home-relative ~ or ~/ path; expands home")),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            RETENTION_PRESENTATION,
            "set how many complete checkpoint generations to retain",
            [RETENTION_VALUE.id(), RETENTION_DEFAULT.id()],
            [RETENTION_FIELD],
        )
        .with_syntax(InputSyntax::Integer(&IntegerSyntax {
            min: Some(1),
            max: None,
            rule: None,
        })),
    )?;

    Ok(owner)
}

pub(crate) fn verify(registry: &BindingRegistry) -> CoreResult<BindingGraph> {
    registry
        .verify()
        .map_err(|error| CoreError::Config(error.to_string()))
}


pub(crate) fn validate_candidate(
    registry: &BindingRegistry,
    owner: &OwnerRegistration,
    context: &ConfigResolutionContext,
    payload: &mut ConfigValidationPayload,
) -> HookOutcome {
    let graph = match registry.verify() {
        Ok(graph) => graph,
        Err(error) => {
            payload.rejection_reason = Some(error.diagnostic(OWNER));
            return HookOutcome::ShortCircuit;
        }
    };
    let result = (|| -> Result<(), ConfigDiagnostic> {
        let raw_directory = validate_raw_section(payload.candidate.document())?;
        let evaluation = owner
            .evaluation(&graph, Arc::clone(&payload.candidate))
            .map_err(|_| evaluation_diagnostic())?;
        let retention = evaluation
            .get(&RETENTION_VALUE)
            .map_err(|_| evaluation_diagnostic())?;
        config::validate_retention(*retention)?;
        let raw_directory = raw_directory.as_deref().unwrap_or_else(|| {
            Path::new(config::DEFAULT_DIRECTORY_TEMPLATE)
        });
        config::validate_directory(raw_directory)?;
        let _ = config::resolve_directory_diagnostic(raw_directory, context)?;
        let directory = evaluation
            .get(&DIRECTORY_VALUE)
            .map_err(|_| evaluation_diagnostic())?;
        config::validate_resolved_directory(directory.as_path())
    })();
    match result {
        Ok(()) => HookOutcome::Continue,
        Err(diagnostic) => {
            payload.rejection_reason = Some(diagnostic);
            HookOutcome::ShortCircuit
        }
    }
}

fn evaluation_diagnostic() -> ConfigDiagnostic {
    config::diagnostic(
        "bindings",
        "evaluation",
        "check the checkpoint_support binding registration for invalid field declarations",
    )
}

fn validate_raw_section(document: &ConfigDocument) -> Result<Option<PathBuf>, ConfigDiagnostic> {
    let Some(section) = document.get(config::CONFIG_NAMESPACE) else {
        return Ok(None);
    };
    let Some(object) = section.as_object() else {
        return Err(config::diagnostic(
            "section",
            "type",
            "use a [checkpoint] table with optional directory and retention, or omit the section",
        ));
    };
    let directory = match object.get(config::DIRECTORY_FIELD) {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(PathBuf::from(text.as_str())),
        Some(_) => {
            return Err(config::diagnostic(
                "directory",
                "type",
                "use an absolute path string or a path starting with '~/'",
            ));
        }
    };
    if let Some(retention) = object.get(RETENTION_FIELD.name()) {
        let value = match retention {
            Value::Number(number) => {
                if let Some(value) = number.as_u64() {
                    value
                } else if number.is_i64() || number.is_u64() {
                    return Err(config::diagnostic(
                        "retention",
                        "range",
                        "use an integer greater than zero",
                    ));
                } else {
                    return Err(config::diagnostic(
                        "retention",
                        "type",
                        "use an integer greater than zero",
                    ));
                }
            }
            _ => {
                return Err(config::diagnostic(
                    "retention",
                    "type",
                    "use an integer greater than zero",
                ));
            }
        };
        if usize::try_from(value).is_err() {
            return Err(config::diagnostic(
                "retention",
                "range",
                "use an integer greater than zero",
            ));
        }
    }
    Ok(directory)
}

pub(crate) fn runtime_config(
    owner: &OwnerRegistration,
    graph: &BindingGraph,
    snapshot: Arc<ConfigSnapshot>,
) -> CoreResult<CheckpointConfig> {
    let evaluation = owner.evaluation(graph, snapshot)?;
    let directory = evaluation.get(&DIRECTORY_VALUE)?;
    let retention = evaluation.get(&RETENTION_VALUE)?;
    Ok(CheckpointConfig {
        directory: Some(directory.as_ref().clone()),
        retention: *retention,
    })
}

pub(crate) fn retention_value(
    owner: &OwnerRegistration,
    graph: &BindingGraph,
    snapshot: Arc<ConfigSnapshot>,
) -> CoreResult<usize> {
    let evaluation = owner.evaluation(graph, snapshot)?;
    Ok(*evaluation.get(&RETENTION_VALUE)?)
}

pub(crate) fn present(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
) -> CoreResult<()> {
    let selected = *payload.request().metadata.key();
    if payload.is_default_only() {
        if selected == DIRECTORY_PRESENTATION {
            if let Some(default) = payload.evaluation(owner, &selected, &DIRECTORY_DEFAULT)? {
                payload.push(
                    owner,
                    PresentationRow::default_only(
                        DIRECTORY_PRESENTATION,
                        Some(SafeDisplayValue::string(
                            default.to_string_lossy().into_owned(),
                        )),
                    ),
                )?;
            }
        } else if selected == RETENTION_PRESENTATION {
            if let Some(default) = payload.evaluation(owner, &selected, &RETENTION_DEFAULT)? {
                payload.push(
                    owner,
                    PresentationRow::default_only(
                        RETENTION_PRESENTATION,
                        Some(SafeDisplayValue::integer(*default as u64)),
                    ),
                )?;
            }
        }
        return Ok(());
    }
    if selected == DIRECTORY_PRESENTATION {
        let Some(effective) =
            payload.evaluation(owner, &DIRECTORY_PRESENTATION, &DIRECTORY_VALUE)?
        else {
            return Ok(());
        };
        let Some(default) =
            payload.evaluation(owner, &DIRECTORY_PRESENTATION, &DIRECTORY_DEFAULT)?
        else {
            return Ok(());
        };
        let Disclosure::Known(source) = presentation_source(payload, DIRECTORY_FIELD)? else {
            return Ok(());
        };
        payload.push(
            owner,
            PresentationRow::new(
                DIRECTORY_PRESENTATION,
                Disclosure::Known(Some(SafeDisplayValue::string(
                    default.to_string_lossy().into_owned(),
                ))),
                Disclosure::Known(SafeDisplayValue::string(
                    effective.to_string_lossy().into_owned(),
                )),
                Disclosure::Known(DIRECTORY_APPLY),
                Disclosure::Known(source),
            ),
        )?;
    } else if selected == RETENTION_PRESENTATION {
        let Some(effective) =
            payload.evaluation(owner, &RETENTION_PRESENTATION, &RETENTION_VALUE)?
        else {
            return Ok(());
        };
        let Some(default) =
            payload.evaluation(owner, &RETENTION_PRESENTATION, &RETENTION_DEFAULT)?
        else {
            return Ok(());
        };
        let Disclosure::Known(source) = presentation_source(payload, RETENTION_FIELD)? else {
            return Ok(());
        };
        payload.push(
            owner,
            PresentationRow::new(
                RETENTION_PRESENTATION,
                Disclosure::Known(Some(SafeDisplayValue::integer(*default as u64))),
                Disclosure::Known(SafeDisplayValue::integer(*effective as u64)),
                Disclosure::Known(RETENTION_APPLY),
                Disclosure::Known(source),
            ),
        )?;
    }
    Ok(())
}


fn presentation_source(
    payload: &ConfigPresentationPayload,
    key: FieldKey,
) -> CoreResult<Disclosure<SourceFlags>> {
    let field = payload
        .request()
        .metadata
        .field_closure()
        .iter()
        .find(|field| field.key() == &key)
        .ok_or_else(|| CoreError::Config(BINDINGS_INVALID.to_string()))?;
    Ok(payload.evidence().source(field))
}


fn raw_directory(config: &CheckpointConfig) -> &Path {
    config
        .directory
        .as_deref()
        .unwrap_or_else(|| Path::new(config::DEFAULT_DIRECTORY_TEMPLATE))
}

fn compute_default_directory(
    candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<PathBuf> {
    let config = CheckpointConfig::default();
    config::resolve_directory(raw_directory(&config), candidate.context())
}

fn compute_directory(
    candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<PathBuf> {
    let config = candidate.with_raw_field(&DIRECTORY_FIELD, |document, path| {
        parse_field_config(document, path, DIRECTORY_FIELD.name())
    })?;
    config::resolve_directory(raw_directory(&config), candidate.context())
}

fn compute_default_retention(
    _candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<usize> {
    Ok(CheckpointConfig::default().retention)
}

fn compute_retention(
    candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<usize> {
    let config = candidate.with_raw_field(&RETENTION_FIELD, |document, path| {
        parse_field_config(document, path, RETENTION_FIELD.name())
    })?;
    Ok(config.retention)
}

fn parse_field_config(
    document: &ConfigDocument,
    path: &FieldPath,
    field: &str,
) -> CoreResult<CheckpointConfig> {
    let mut object = Map::new();
    if let Some(value) = value_at(document, path.segments()) {
        object.insert(field.to_string(), value.clone());
    }
    serde_json::from_value(Value::Object(object))
        .map_err(|_| CoreError::Config(CONFIG_INVALID.to_string()))
}

fn value_at<'a>(document: &'a ConfigDocument, segments: &[&str]) -> Option<&'a Value> {
    let (first, rest) = segments.split_first()?;
    let mut value = document.get(*first)?;
    for segment in rest {
        value = value.get(*segment)?;
    }
    Some(value)
}
#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::ConfigStore;
    use serde_json::json;

    fn snapshot(directory: Option<&Path>, retention: Option<usize>) -> Arc<ConfigSnapshot> {
        let mut section = serde_json::Map::new();
        if let Some(directory) = directory {
            section.insert(
                "directory".to_string(),
                json!(directory.to_string_lossy().into_owned()),
            );
        }
        if let Some(retention) = retention {
            section.insert("retention".to_string(), json!(retention));
        }
        let mut document = ConfigDocument::new();
        if !section.is_empty() {
            document.insert("checkpoint".to_string(), serde_json::Value::Object(section));
        }
        ConfigStore::new(document).current()
    }

    // Spec: CSP-API-02, CQC-API-02
    #[test]
    fn presentation_syntax_exposes_retention_lower_bound() {
        let registry = BindingRegistry::new();
        register(&registry, &ConfigResolutionContext::new(None)).unwrap();
        let path = rcode_core::ConfigPath::new(["checkpoint", "retention"]).unwrap();
        let metadata = registry.presentation_for_path(&path).unwrap().unwrap();
        assert_eq!(
            metadata.syntax(),
            Some(InputSyntax::Integer(&IntegerSyntax {
                min: Some(1),
                max: None,
                rule: None,
            }))
        );
    }


    #[test]
    fn owner_facts_use_exact_candidates_and_existing_defaults() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("captured-home");
        let context = ConfigResolutionContext::new(Some(home.clone()));
        let registry = BindingRegistry::new();
        let owner = register(&registry, &context).unwrap();
        let graph = verify(&registry).unwrap();

        let first_directory = temp.path().join("first");
        let first_snapshot = snapshot(Some(&first_directory), Some(2));
        let first = owner
            .evaluation(&graph, Arc::clone(&first_snapshot))
            .unwrap();
        assert_eq!(
            first.get(&DIRECTORY_VALUE).unwrap().as_path(),
            first_directory.as_path()
        );
        assert_eq!(*first.get(&RETENTION_VALUE).unwrap(), 2);

        let second_directory = temp.path().join("second");
        let second = owner
            .evaluation(&graph, snapshot(Some(&second_directory), Some(5)))
            .unwrap();
        assert_eq!(
            second.get(&DIRECTORY_VALUE).unwrap().as_path(),
            second_directory.as_path()
        );
        assert_eq!(*second.get(&RETENTION_VALUE).unwrap(), 5);
        assert_eq!(
            first.get(&DIRECTORY_VALUE).unwrap().as_path(),
            first_directory.as_path(),
            "a later candidate evaluation must not replace the earlier candidate's facts"
        );
        assert_eq!(*first.get(&RETENTION_VALUE).unwrap(), 2);

        let absent = owner
            .evaluation(&graph, snapshot(None, None))
            .unwrap();
        assert_eq!(
            absent.get(&DIRECTORY_VALUE).unwrap().as_path(),
            home.join(".rcode/local/checkpoints").as_path()
        );
        assert_eq!(
            absent.get(&DIRECTORY_DEFAULT).unwrap().as_path(),
            home.join(".rcode/local/checkpoints").as_path()
        );
        assert_eq!(*absent.get(&RETENTION_VALUE).unwrap(), crate::default_retention());
        assert_eq!(
            *absent.get(&RETENTION_DEFAULT).unwrap(),
            crate::default_retention()
        );
    }

}
