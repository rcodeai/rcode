use super::{
    backend_comparator, config_value_at, data_dir_comparator, normalized_backend,
    normalized_data_dir, SessionStoreConfig, StoreBackend, BACKEND_COMPARATOR_ID,
    CONFIG_NAMESPACE, DATA_DIR_COMPARATOR_ID, EXTENSION_NAME,
};
use rcode_config_contract::{
    ApplyTiming, BindingGraph, BindingGraphError, BindingRegistry, Candidate, ConfigPresentationPayload,
    DeclaredInputs, Disclosure, DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent,
    FieldDeclaration, FieldKey, FieldNull, FieldPath, InputDeclaration, InputSyntax,
    OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity,
    PresentationBatch, PresentationDeclaration, PresentationKey, PresentationRow,
    RestartDeclaration, SafeDisplayValue, SectionAbsent, SectionNull, SourceFlags, UnknownFields,
};
use rcode_core::{ConfigResolutionContext, ConfigSnapshot, CoreError, CoreResult, HookOutcome, Scope};
use serde::de::DeserializeOwned;
use std::path::PathBuf;
use std::sync::Arc;

const OWNER_VALIDATOR_ID: &str = "session_store.validate";

const BACKEND_FIELD: FieldKey = FieldKey::new("backend");
const DATA_DIR_FIELD: FieldKey = FieldKey::new("data_dir");
const MAX_MESSAGES_FIELD: FieldKey = FieldKey::new("max_messages_per_context");
const FSYNC_FIELD: FieldKey = FieldKey::new("fsync_on_append");

const BACKEND_PATH: FieldPath = FieldPath::new(&[CONFIG_NAMESPACE, "backend"]);
const DATA_DIR_PATH: FieldPath = FieldPath::new(&[CONFIG_NAMESPACE, "data_dir"]);
const MAX_MESSAGES_PATH: FieldPath = FieldPath::new(&[CONFIG_NAMESPACE, "max_messages_per_context"]);
const FSYNC_PATH: FieldPath = FieldPath::new(&[CONFIG_NAMESPACE, "fsync_on_append"]);

const BACKEND_VALUE: FactKey<StoreBackend> = FactKey::new("session_store.backend.final");
const DATA_DIR_VALUE: FactKey<Option<PathBuf>> = FactKey::new("session_store.data_dir.final");
const DATA_DIR_DEFAULT: FactKey<Option<PathBuf>> = FactKey::new("session_store.data_dir.default");
const MAX_MESSAGES_VALUE: FactKey<Option<usize>> =
    FactKey::new("session_store.max_messages_per_context.final");
const MAX_MESSAGES_DEFAULT: FactKey<Option<usize>> =
    FactKey::new("session_store.max_messages_per_context.default");
const FSYNC_VALUE: FactKey<bool> = FactKey::new("session_store.fsync_on_append.final");

const BACKEND_PRESENTATION: PresentationKey = PresentationKey::new("session_store.backend", BACKEND_PATH);
const DATA_DIR_PRESENTATION: PresentationKey =
    PresentationKey::new("session_store.data_dir", DATA_DIR_PATH);
const MAX_MESSAGES_PRESENTATION: PresentationKey =
    PresentationKey::new("session_store.max_messages_per_context", MAX_MESSAGES_PATH);
const FSYNC_PRESENTATION: PresentationKey = PresentationKey::new("session_store.fsync_on_append", FSYNC_PATH);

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
            BACKEND_VALUE,
            clone_context(context),
            [BACKEND_FIELD],
            [],
            compute_backend,
        ))?;
        registration.register_fact(FactDeclaration::new(
            DATA_DIR_DEFAULT,
            clone_context(context),
            [],
            [],
            default_data_dir,
        ))?;
        registration.register_fact(FactDeclaration::new(
            DATA_DIR_VALUE,
            clone_context(context),
            [DATA_DIR_FIELD],
            [InputDeclaration::required(DATA_DIR_DEFAULT)],
            compute_data_dir,
        ))?;
        registration.register_fact(FactDeclaration::new(
            MAX_MESSAGES_DEFAULT,
            clone_context(context),
            [],
            [],
            default_max_messages,
        ))?;
        registration.register_fact(FactDeclaration::new(
            MAX_MESSAGES_VALUE,
            clone_context(context),
            [MAX_MESSAGES_FIELD],
            [InputDeclaration::required(MAX_MESSAGES_DEFAULT)],
            compute_max_messages,
        ))?;
        registration.register_fact(FactDeclaration::new(
            FSYNC_VALUE,
            clone_context(context),
            [FSYNC_FIELD],
            [],
            compute_fsync,
        ))?;

        registration.register_presentation(
            PresentationDeclaration::new(
                BACKEND_PRESENTATION,
                "select memory or jsonl session storage",
                [BACKEND_VALUE.id()],
                [BACKEND_FIELD],
            )
            .with_syntax(InputSyntax::Enum(&["memory", "jsonl"])),
        )?;
        registration.register_presentation(
            PresentationDeclaration::new(
                DATA_DIR_PRESENTATION,
                "set the base directory for JSONL session files",
                [DATA_DIR_VALUE.id(), DATA_DIR_DEFAULT.id()],
                [DATA_DIR_FIELD],
            )
            .with_syntax(InputSyntax::String),
        )?;
        registration.register_presentation(PresentationDeclaration::new(
            MAX_MESSAGES_PRESENTATION,
            "limit retained messages in each agent history",
            [MAX_MESSAGES_VALUE.id(), MAX_MESSAGES_DEFAULT.id()],
            [MAX_MESSAGES_FIELD],
        ))?;
        registration.register_presentation(
            PresentationDeclaration::new(
                FSYNC_PRESENTATION,
                "sync jsonl appends and prompt-cache metadata writes",
                [FSYNC_VALUE.id()],
                [FSYNC_FIELD],
            )
            .with_syntax(InputSyntax::Bool),
        )?;

        Ok(Self { registry, registration })
    }

    pub(crate) fn verify(&self) -> Result<BindingGraph, BindingGraphError> {
        self.registry.verify()
    }

    pub(crate) fn evaluate(
        &self,
        graph: &BindingGraph,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<SessionStoreConfig> {
        let evaluation = self.registration.evaluation(graph, snapshot)?;
        Ok(SessionStoreConfig {
            backend: (*evaluation.get(&BACKEND_VALUE)?).clone(),
            data_dir: (*evaluation.get(&DATA_DIR_VALUE)?).clone(),
            max_messages_per_context: *evaluation.get(&MAX_MESSAGES_VALUE)?,
            fsync_on_append: *evaluation.get(&FSYNC_VALUE)?,
        })
    }

    pub(crate) fn config_for_snapshot(
        &self,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<Option<SessionStoreConfig>> {
        let graph = self.verify().map_err(|error| CoreError::Config(error.to_string()))?;
        let parsed = snapshot
            .section::<SessionStoreConfig>(CONFIG_NAMESPACE)
            .map_err(|_| CoreError::Config(super::invalid_section_message()))?;
        match parsed {
            Some(_) => self.evaluate(&graph, snapshot).map(Some),
            None => Ok(None),
        }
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
            if key == DATA_DIR_PRESENTATION {
                let Some(default) = payload.evaluation(
                    &self.registration,
                    &DATA_DIR_PRESENTATION,
                    &DATA_DIR_DEFAULT,
                )? else {
                    return Ok(());
                };
                payload.push(
                    &self.registration,
                    PresentationRow::default_only(
                        DATA_DIR_PRESENTATION,
                        Some(project_data_dir(default.as_ref())),
                    ),
                )?;
            } else if key == MAX_MESSAGES_PRESENTATION {
                let Some(default) = payload.evaluation(
                    &self.registration,
                    &MAX_MESSAGES_PRESENTATION,
                    &MAX_MESSAGES_DEFAULT,
                )? else {
                    return Ok(());
                };
                payload.push(
                    &self.registration,
                    PresentationRow::default_only(
                        MAX_MESSAGES_PRESENTATION,
                        Some(project_limit(*default)),
                    ),
                )?;
            }
            return Ok(());
        }
        if key == BACKEND_PRESENTATION {
            let Some(value) = payload.evaluation(
                &self.registration,
                &BACKEND_PRESENTATION,
                &BACKEND_VALUE,
            )? else {
                return Ok(());
            };
            let text = match value.as_ref() {
                StoreBackend::Memory => "memory",
                StoreBackend::Jsonl => "jsonl",
            };
            let row = PresentationRow::new(
                BACKEND_PRESENTATION,
                Disclosure::Known(None),
                Disclosure::Known(SafeDisplayValue::string(text)),
                Disclosure::Known(ApplyTiming::Restart),
                source_for(payload, &BACKEND_FIELD)?,
            );
            payload.push(&self.registration, row)?;
        } else if key == DATA_DIR_PRESENTATION {
            let Some(value) = payload.evaluation(
                &self.registration,
                &DATA_DIR_PRESENTATION,
                &DATA_DIR_VALUE,
            )? else {
                return Ok(());
            };
            let Some(default) = payload.evaluation(
                &self.registration,
                &DATA_DIR_PRESENTATION,
                &DATA_DIR_DEFAULT,
            )? else {
                return Ok(());
            };
            let row = PresentationRow::new(
                DATA_DIR_PRESENTATION,
                Disclosure::Known(Some(project_data_dir(default.as_ref()))),
                Disclosure::Known(project_data_dir(value.as_ref())),
                Disclosure::Known(ApplyTiming::Restart),
                source_for(payload, &DATA_DIR_FIELD)?,
            );
            payload.push(&self.registration, row)?;
        } else if key == MAX_MESSAGES_PRESENTATION {
            let Some(value) = payload.evaluation(
                &self.registration,
                &MAX_MESSAGES_PRESENTATION,
                &MAX_MESSAGES_VALUE,
            )? else {
                return Ok(());
            };
            let Some(default) = payload.evaluation(
                &self.registration,
                &MAX_MESSAGES_PRESENTATION,
                &MAX_MESSAGES_DEFAULT,
            )? else {
                return Ok(());
            };
            let row = PresentationRow::new(
                MAX_MESSAGES_PRESENTATION,
                Disclosure::Known(Some(project_limit(*default))),
                Disclosure::Known(project_limit(*value)),
                Disclosure::Known(ApplyTiming::NextUse),
                source_for(payload, &MAX_MESSAGES_FIELD)?,
            );
            payload.push(&self.registration, row)?;
        } else if key == FSYNC_PRESENTATION {
            let Some(value) = payload.evaluation(
                &self.registration,
                &FSYNC_PRESENTATION,
                &FSYNC_VALUE,
            )? else {
                return Ok(());
            };
            let row = PresentationRow::new(
                FSYNC_PRESENTATION,
                Disclosure::Known(None),
                Disclosure::Known(SafeDisplayValue::boolean(*value)),
                Disclosure::Known(ApplyTiming::NextUse),
                source_for(payload, &FSYNC_FIELD)?,
            );
            payload.push(&self.registration, row)?;
        }
        Ok(())
    }
}

fn owner_declaration() -> OwnerDeclaration {
    OwnerDeclaration::new(
        EXTENSION_NAME,
        CONFIG_NAMESPACE,
        OWNER_VALIDATOR_ID,
        SectionAbsent::Reject,
        SectionNull::Reject,
        PartialSection::OwnerSpecific("backend and fsync_on_append are required; optional fields use serde defaults"),
        UnknownFields::Ignore,
        vec![
            FieldDeclaration::new(
                BACKEND_FIELD,
                BACKEND_PATH,
                BACKEND_VALUE.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                ApplyTiming::Restart,
                Some(RestartDeclaration {
                    path: BACKEND_PATH,
                    comparator_id: BACKEND_COMPARATOR_ID,
                    comparator: backend_comparator,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                DATA_DIR_FIELD,
                DATA_DIR_PATH,
                DATA_DIR_VALUE.id(),
                Some(DATA_DIR_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::ExplicitNone,
                ApplyTiming::Restart,
                Some(RestartDeclaration {
                    path: DATA_DIR_PATH,
                    comparator_id: DATA_DIR_COMPARATOR_ID,
                    comparator: data_dir_comparator,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Sensitive,
            ),
            FieldDeclaration::new(
                MAX_MESSAGES_FIELD,
                MAX_MESSAGES_PATH,
                MAX_MESSAGES_VALUE.id(),
                Some(MAX_MESSAGES_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::ExplicitNone,
                ApplyTiming::NextUse,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                FSYNC_FIELD,
                FSYNC_PATH,
                FSYNC_VALUE.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                ApplyTiming::NextUse,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
        ],
    )
}

fn clone_context(context: &ConfigResolutionContext) -> ConfigResolutionContext {
    ConfigResolutionContext::new(context.home_dir().map(std::path::Path::to_path_buf))
}

fn compute_backend(candidate: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<StoreBackend> {
    candidate.with_raw_field(&BACKEND_FIELD, |document, path| {
        normalized_backend(document, &path.to_core_path()?)
    })
}

fn default_data_dir(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<Option<PathBuf>> {
    Ok(None)
}

fn compute_data_dir(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<PathBuf>> {
    candidate.with_raw_field(&DATA_DIR_FIELD, |document, field_path| {
        let path = field_path.to_core_path()?;
        if config_value_at(document, &path).is_none() {
            return Ok((*inputs.get(&DATA_DIR_DEFAULT)?).clone());
        }
        normalized_data_dir(document, &path).map(|value| value.map(std::path::Path::to_path_buf))
    })
}

fn default_max_messages(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<Option<usize>> {
    Ok(None)
}

fn compute_max_messages(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<usize>> {
    candidate.with_raw_field(&MAX_MESSAGES_FIELD, |document, field_path| {
        let path = field_path.to_core_path()?;
        let Some(value) = config_value_at(document, &path) else {
            return Ok((*inputs.get(&MAX_MESSAGES_DEFAULT)?).clone());
        };
        serde_json::from_value::<Option<usize>>(value.clone()).map_err(|_| {
            CoreError::Config("configuration value 'session_store.max_messages_per_context' is invalid".to_string())
        })
    })
}

fn compute_fsync(candidate: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    read_required(candidate, &FSYNC_FIELD, "session_store.fsync_on_append")
}

fn read_required<T: DeserializeOwned>(
    candidate: &Candidate<'_>,
    field: &FieldKey,
    label: &'static str,
) -> CoreResult<T> {
    candidate.with_raw_field(field, |document, field_path| {
        let path = field_path.to_core_path()?;
        let value = config_value_at(document, &path).ok_or_else(|| {
            CoreError::Config(format!("required configuration value '{label}' is missing"))
        })?;
        serde_json::from_value(value.clone())
            .map_err(|_| CoreError::Config(format!("configuration value '{label}' is invalid")))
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
        .ok_or_else(|| CoreError::Config("session_store presentation field is not registered".to_string()))?;
    Ok(payload.evidence().source(field))
}

fn project_limit(value: Option<usize>) -> SafeDisplayValue {
    match value {
        Some(limit) => SafeDisplayValue::integer(limit as u64),
        None => SafeDisplayValue::absent(),
    }
}

fn project_data_dir(value: &Option<PathBuf>) -> SafeDisplayValue {
    match value {
        Some(path) => SafeDisplayValue::string(path.to_string_lossy().into_owned()),
        None => SafeDisplayValue::absent(),
    }
}
