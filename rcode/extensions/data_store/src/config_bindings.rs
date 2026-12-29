//! Owner-local configuration declarations, validation, restart comparators and safe
//! presentation for `data_store` (`DST-API-02`, `CQC-API-01`, `CQC-API-02`).

use crate::{CONFIG_NAMESPACE, EXTENSION_NAME};
use rcode_config_contract::{
    ApplyTiming, BindingGraph, BindingGraphError, BindingRegistry, Candidate,
    ConfigPresentationPayload, DeclaredInputs, Disclosure, DisclosurePolicy, FactDeclaration,
    FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, InputDeclaration,
    InputSyntax, OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity,
    PresentationBatch, PresentationDeclaration, PresentationKey, PresentationRow,
    RestartDeclaration, SafeDisplayValue, SectionAbsent, SectionNull, SourceFlags, UnknownFields,
};
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigResolutionContext, ConfigSnapshot,
    ConfigValueErrorKind, CoreError, CoreResult, HookOutcome, PathExpansion, PathResolver, Scope,
};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) const SHARED_COMPARATOR_ID: &str = "data_store.shared_dir";
pub(crate) const LOCAL_COMPARATOR_ID: &str = "data_store.local_dir";

pub(crate) const SHARED_DEFAULT_PATH: &str = "~/.rcode/shared";
pub(crate) const LOCAL_DEFAULT_PATH: &str = "~/.rcode/local";

const OWNER_VALIDATOR_ID: &str = "data_store.validate";

const SHARED_FIELD: FieldKey = FieldKey::new("shared_dir");
const LOCAL_FIELD: FieldKey = FieldKey::new("local_dir");

const SHARED_PATH: FieldPath = FieldPath::new(&[CONFIG_NAMESPACE, "shared_dir"]);
const LOCAL_PATH: FieldPath = FieldPath::new(&[CONFIG_NAMESPACE, "local_dir"]);

const SHARED_VALUE: FactKey<PathBuf> = FactKey::new("data_store.shared_dir.final");
const SHARED_DEFAULT: FactKey<PathBuf> = FactKey::new("data_store.shared_dir.default");
const LOCAL_VALUE: FactKey<PathBuf> = FactKey::new("data_store.local_dir.final");
const LOCAL_DEFAULT: FactKey<PathBuf> = FactKey::new("data_store.local_dir.default");

const SHARED_PRESENTATION: PresentationKey =
    PresentationKey::new("data_store.shared_dir", SHARED_PATH);
const LOCAL_PRESENTATION: PresentationKey = PresentationKey::new("data_store.local_dir", LOCAL_PATH);

const SHARED_RESOLVER_LABEL: &str = "data_store.shared_dir";
const LOCAL_RESOLVER_LABEL: &str = "data_store.local_dir";

const PATH_RESOLVER: PathResolver = PathResolver::new(PathExpansion::ExpandHome);

/// Lexically-normalized, lexical-spelling-preserving evaluated root path inputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EvaluatedPaths {
    pub(crate) shared_dir: PathBuf,
    pub(crate) local_dir: PathBuf,
}

/// Fully resolved absolute root paths ready for activation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedRoots {
    pub(crate) shared: PathBuf,
    pub(crate) local: PathBuf,
}

#[derive(Clone)]
pub(crate) struct OwnerBindings {
    registry: Arc<BindingRegistry>,
    registration: OwnerRegistration,
}

impl OwnerBindings {
    pub(crate) fn register(
        scope: &Scope,
        context: &ConfigResolutionContext,
    ) -> CoreResult<Self> {
        let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
        let registration = registry.register_owner(owner_declaration());

        registration.register_fact(FactDeclaration::new(
            SHARED_DEFAULT,
            clone_context(context),
            [],
            [],
            default_shared,
        ))?;
        registration.register_fact(FactDeclaration::new(
            SHARED_VALUE,
            clone_context(context),
            [SHARED_FIELD],
            [InputDeclaration::required(SHARED_DEFAULT)],
            compute_shared,
        ))?;
        registration.register_fact(FactDeclaration::new(
            LOCAL_DEFAULT,
            clone_context(context),
            [],
            [],
            default_local,
        ))?;
        registration.register_fact(FactDeclaration::new(
            LOCAL_VALUE,
            clone_context(context),
            [LOCAL_FIELD],
            [InputDeclaration::required(LOCAL_DEFAULT)],
            compute_local,
        ))?;

        registration.register_presentation(
            PresentationDeclaration::new(
                SHARED_PRESENTATION,
                "set the shared data root directory",
                [SHARED_VALUE.id(), SHARED_DEFAULT.id()],
                [SHARED_FIELD],
            )
            .with_syntax(InputSyntax::ConstrainedString(
                "directory path; a leading ~ expands to the home directory",
            )),
        )?;
        registration.register_presentation(
            PresentationDeclaration::new(
                LOCAL_PRESENTATION,
                "set the local data root directory",
                [LOCAL_VALUE.id(), LOCAL_DEFAULT.id()],
                [LOCAL_FIELD],
            )
            .with_syntax(InputSyntax::ConstrainedString(
                "directory path; a leading ~ expands to the home directory",
            )),
        )?;

        Ok(Self {
            registry,
            registration,
        })
    }

    pub(crate) fn verify(&self) -> Result<BindingGraph, BindingGraphError> {
        self.registry.verify()
    }

    pub(crate) fn evaluate_paths(
        &self,
        graph: &BindingGraph,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<EvaluatedPaths> {
        let evaluation = self.registration.evaluation(graph, snapshot)?;
        Ok(EvaluatedPaths {
            shared_dir: (*evaluation.get(&SHARED_VALUE)?).clone(),
            local_dir: (*evaluation.get(&LOCAL_VALUE)?).clone(),
        })
    }

    pub(crate) fn config_for_snapshot(
        &self,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<EvaluatedPaths> {
        let graph = self
            .verify()
            .map_err(|error| CoreError::Config(error.to_string()))?;
        self.evaluate_paths(&graph, snapshot)
    }

    pub(crate) fn project(&self, batch: &mut PresentationBatch) -> CoreResult<HookOutcome> {
        batch.for_owner(
            &self.registration,
            |payload: &mut ConfigPresentationPayload| self.project_item(payload),
        )?;
        Ok(HookOutcome::Continue)
    }

    fn project_item(&self, payload: &mut ConfigPresentationPayload) -> CoreResult<()> {
        let key = *payload.request().metadata.key();
        if payload.is_default_only() {
            let (key, default_fact) = match key {
                SHARED_PRESENTATION => (SHARED_PRESENTATION, &SHARED_DEFAULT),
                LOCAL_PRESENTATION => (LOCAL_PRESENTATION, &LOCAL_DEFAULT),
                _ => return Ok(()),
            };
            let Some(default) = payload.evaluation(&self.registration, &key, default_fact)? else {
                return Ok(());
            };
            payload.push(
                &self.registration,
                PresentationRow::default_only(key, Some(project_path(default.as_path()))),
            )?;
            return Ok(());
        }
        let (key, value_fact, default_fact, field) = match key {
            SHARED_PRESENTATION => (
                SHARED_PRESENTATION,
                &SHARED_VALUE,
                &SHARED_DEFAULT,
                &SHARED_FIELD,
            ),
            LOCAL_PRESENTATION => (
                LOCAL_PRESENTATION,
                &LOCAL_VALUE,
                &LOCAL_DEFAULT,
                &LOCAL_FIELD,
            ),
            _ => return Ok(()),
        };
        let Some(value) = payload.evaluation(&self.registration, &key, value_fact)? else {
            return Ok(());
        };
        let Some(default) = payload.evaluation(&self.registration, &key, default_fact)? else {
            return Ok(());
        };
        let row = PresentationRow::new(
            key,
            Disclosure::Known(Some(project_path(default.as_path()))),
            Disclosure::Known(project_path(value.as_path())),
            Disclosure::Known(ApplyTiming::Restart),
            source_for(payload, field)?,
        );
        payload.push(&self.registration, row)?;
        Ok(())
    }
}

fn owner_declaration() -> OwnerDeclaration {
    OwnerDeclaration::new(
        EXTENSION_NAME,
        CONFIG_NAMESPACE,
        OWNER_VALIDATOR_ID,
        SectionAbsent::Defaults,
        SectionNull::TreatAsAbsent,
        PartialSection::FillFieldDefaults,
        UnknownFields::Reject,
        vec![
            FieldDeclaration::new(
                SHARED_FIELD,
                SHARED_PATH,
                SHARED_VALUE.id(),
                Some(SHARED_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::TreatAsAbsent,
                ApplyTiming::Restart,
                Some(RestartDeclaration {
                    path: SHARED_PATH,
                    comparator_id: SHARED_COMPARATOR_ID,
                    comparator: shared_dir_comparator,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                LOCAL_FIELD,
                LOCAL_PATH,
                LOCAL_VALUE.id(),
                Some(LOCAL_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::TreatAsAbsent,
                ApplyTiming::Restart,
                Some(RestartDeclaration {
                    path: LOCAL_PATH,
                    comparator_id: LOCAL_COMPARATOR_ID,
                    comparator: local_dir_comparator,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
        ],
    )
}

fn clone_context(context: &ConfigResolutionContext) -> ConfigResolutionContext {
    ConfigResolutionContext::new(context.home_dir().map(Path::to_path_buf))
}

fn default_shared(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<PathBuf> {
    Ok(PathBuf::from(SHARED_DEFAULT_PATH))
}

fn default_local(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<PathBuf> {
    Ok(PathBuf::from(LOCAL_DEFAULT_PATH))
}

fn compute_shared(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<PathBuf> {
    compute_path(
        candidate,
        inputs,
        &SHARED_FIELD,
        &SHARED_DEFAULT,
        SHARED_RESOLVER_LABEL,
    )
}

fn compute_local(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<PathBuf> {
    compute_path(
        candidate,
        inputs,
        &LOCAL_FIELD,
        &LOCAL_DEFAULT,
        LOCAL_RESOLVER_LABEL,
    )
}

fn compute_path(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
    field: &FieldKey,
    default: &FactKey<PathBuf>,
    label: &'static str,
) -> CoreResult<PathBuf> {
    candidate.with_raw_field(field, |document, field_path| {
        let path = field_path.to_core_path()?;
        match config_value_at(document, &path) {
            None | Some(Value::Null) => Ok((*inputs.get(default)?).clone()),
            Some(Value::String(text)) => Ok(PathBuf::from(text)),
            Some(_) => Err(CoreError::Config(format!(
                "configuration value '{label}' is not a path"
            ))),
        }
    })
}

fn source_for(
    payload: &ConfigPresentationPayload,
    key: &FieldKey,
) -> CoreResult<Disclosure<SourceFlags>> {
    let field = payload
        .request()
        .metadata
        .field_closure()
        .iter()
        .find(|field| field.key() == key)
        .ok_or_else(|| CoreError::Config("data_store presentation field is not registered".to_string()))?;
    Ok(payload.evidence().source(field))
}

fn project_path(path: &Path) -> SafeDisplayValue {
    SafeDisplayValue::string(path.to_string_lossy().into_owned())
}

fn config_value_at<'a>(
    document: &'a ConfigDocument,
    path: &ConfigPath,
) -> Option<&'a serde_json::Value> {
    let (namespace, rest) = path.segments().split_first()?;
    let mut value = document.get(namespace.as_str())?;
    for segment in rest {
        value = value.as_object()?.get(segment.as_str())?;
    }
    Some(value)
}

/// Restart equivalence for `["data_store", "shared_dir"]`: omitted/`null` normalize to the
/// default lexical path and explicit values compare as lexical paths without filesystem I/O.
pub(crate) fn shared_dir_comparator(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    normalized_path(active, path, SHARED_DEFAULT_PATH)
        .and_then(|left| Ok(left == normalized_path(desired, path, SHARED_DEFAULT_PATH)?))
}

/// Restart equivalence for `["data_store", "local_dir"]`; same schema/default normalization.
pub(crate) fn local_dir_comparator(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    normalized_path(active, path, LOCAL_DEFAULT_PATH)
        .and_then(|left| Ok(left == normalized_path(desired, path, LOCAL_DEFAULT_PATH)?))
}

fn normalized_path(
    document: &ConfigDocument,
    path: &ConfigPath,
    default: &str,
) -> CoreResult<PathBuf> {
    match config_value_at(document, path) {
        None | Some(Value::Null) => Ok(PathBuf::from(default)),
        Some(Value::String(text)) => Ok(PathBuf::from(text)),
        Some(_) => Err(CoreError::Config(
            "data_store root configuration is not a path".to_string(),
        )),
    }
}

fn diagnostic(field: &'static str, code: &'static str, guidance: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new(EXTENSION_NAME, field, code, guidance)
}

/// Validates the `data_store` section shape side-effect-free without inspecting path values.
pub(crate) fn validate_section_document(
    document: &ConfigDocument,
) -> Result<(), ConfigDiagnostic> {
    let Some(section) = document.get(CONFIG_NAMESPACE) else {
        return Ok(());
    };
    if section.is_null() {
        return Ok(());
    }
    let Some(object) = section.as_object() else {
        return Err(diagnostic(
            "section",
            "type",
            "use a [data_store] table with optional shared_dir and local_dir",
        ));
    };
    for key in object.keys() {
        if key != "shared_dir" && key != "local_dir" {
            return Err(diagnostic(
                "section",
                "unknown_field",
                "remove unsupported keys from [data_store]; only shared_dir and local_dir are allowed",
            ));
        }
    }
    for field in ["shared_dir", "local_dir"] {
        match object.get(field) {
            None | Some(Value::Null) | Some(Value::String(_)) => {}
            Some(_) => {
                let (field, guidance) = if field == "shared_dir" {
                    ("shared_dir", "use a path string or null for shared_dir")
                } else {
                    ("local_dir", "use a path string or null for local_dir")
                };
                return Err(diagnostic(field, "type", guidance));
            }
        }
    }
    Ok(())
}

/// Validates and resolves both root paths with the captured immutable home seam.
pub(crate) fn resolve_paths(
    paths: &EvaluatedPaths,
    context: &ConfigResolutionContext,
) -> Result<ResolvedRoots, ConfigDiagnostic> {
    Ok(ResolvedRoots {
        shared: resolve_path(&paths.shared_dir, "shared_dir", SHARED_RESOLVER_LABEL, context)?,
        local: resolve_path(&paths.local_dir, "local_dir", LOCAL_RESOLVER_LABEL, context)?,
    })
}

fn resolve_path(
    path: &Path,
    field: &'static str,
    label: &'static str,
    context: &ConfigResolutionContext,
) -> Result<PathBuf, ConfigDiagnostic> {
    let text = path
        .to_str()
        .ok_or_else(|| diagnostic(field, "path", "use a valid UTF-8 directory path"))?;
    if !lexical_path_spelling_ok(text) {
        return Err(diagnostic(
            field,
            "path",
            "use an absolute directory path or a leading ~ home path without a trailing separator or final . or .. component",
        ));
    }
    let raw = Value::String(text.to_string());
    let resolved = PATH_RESOLVER
        .resolve(&raw, label, context)
        .map_err(|error| match error.kind() {
            ConfigValueErrorKind::MissingHome => diagnostic(
                field,
                "missing_home",
                "set HOME (Unix) or USERPROFILE (Windows) or use an absolute path",
            ),
            _ => diagnostic(field, "path", "use a valid directory path"),
        })?;
    if !resolved.is_absolute() || resolved.as_os_str().is_empty() {
        return Err(diagnostic(
            field,
            "path",
            "use an absolute directory path or a leading ~ home path",
        ));
    }
    Ok(resolved)
}

fn is_separator(character: char) -> bool {
    if cfg!(windows) {
        character == '/' || character == '\\'
    } else {
        character == '/'
    }
}

fn lexical_path_spelling_ok(raw: &str) -> bool {
    if raw.is_empty() || raw.contains('\0') {
        return false;
    }
    if raw.starts_with('~') {
        let home_prefix = raw == "~"
            || raw.starts_with("~/")
            || (cfg!(windows) && raw.starts_with("~\\"));
        if !home_prefix {
            return false;
        }
    }
    if raw.chars().last().is_some_and(is_separator) {
        return false;
    }
    if let Some(last) = raw.rsplit(is_separator).next() {
        if last == "." || last == ".." {
            return false;
        }
    }
    true
}
