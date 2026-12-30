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
const FSYNC_FIELD: FieldKey = FieldKey::new("fsync_on_append");

const BACKEND_PATH: FieldPath = FieldPath::new(&[CONFIG_NAMESPACE, "backend"]);
const DATA_DIR_PATH: FieldPath = FieldPath::new(&[CONFIG_NAMESPACE, "data_dir"]);
const FSYNC_PATH: FieldPath = FieldPath::new(&[CONFIG_NAMESPACE, "fsync_on_append"]);

const BACKEND_VALUE: FactKey<StoreBackend> = FactKey::new("session_store.backend.final");
const DATA_DIR_VALUE: FactKey<Option<PathBuf>> = FactKey::new("session_store.data_dir.final");
const DATA_DIR_DEFAULT: FactKey<Option<PathBuf>> = FactKey::new("session_store.data_dir.default");
const FSYNC_VALUE: FactKey<bool> = FactKey::new("session_store.fsync_on_append.final");

const BACKEND_PRESENTATION: PresentationKey = PresentationKey::new("session_store.backend", BACKEND_PATH);
const DATA_DIR_PRESENTATION: PresentationKey =
    PresentationKey::new("session_store.data_dir", DATA_DIR_PATH);
const FSYNC_PRESENTATION: PresentationKey = PresentationKey::new("session_store.fsync_on_append", FSYNC_PATH);

// Spec: CQC-API-02
const BACKEND_GUIDE: &str = r#"Selects the session store backend. The `session_store` section is required whenever this extension is composed and must supply both `backend` and `fsync_on_append`; neither has a built-in default. A preset default may provide the required section as a lower layer, but TOML and higher configuration layers override it.

- `memory` keeps all session metadata, histories, journals, and session-scoped data in process memory only. Nothing is written to disk and all sessions are lost on restart.
- `jsonl` persists sessions as append-only JSONL files in a shared multiwriter namespace, using the explicit `data_dir` when configured or the root-derived default layout when omitted; sessions survive restart. `fsync_on_append` controls append syncing.

`backend` is restart-required: a valid change is validated and reported as pending, while the active backend and existing paths stay unchanged until restart. Switching backends never migrates stored sessions, and a rejected or pending reload never replaces the active backend. `backend` and `data_dir` are the only restart-required session-store fields; `fsync_on_append` is live.

Synthetic TOML example (illustrative values, not defaults):

```toml
[session_store]
backend = "jsonl"
fsync_on_append = true
```
"#;
const DATA_DIR_GUIDE: &str = r#"Sets the optional base directory for JSONL session files inside the required `session_store` section. The field is accepted for both backends but ignored by `memory`.

When omitted or set to `null`, JSONL uses the default root-derived layout `<DataRoot>/local/sessions/<session>/data/` for each session. The root is the immutable process `DataRoot` service or its injected-home fallback; no configuration field selects or overrides that root. When a directory is set, it replaces the default layout and sessions are stored under `<resolved data_dir>/sessions/<session>/`. A leading `~` expands through the injected home directory; validation is lexical and does not probe the filesystem. Use a directory path, not a file path.

`data_dir` is restart-required: a valid change is validated and reported as pending, while the active directory, open handles, and stored files stay unchanged until restart. Omitted and explicit `null` are equivalent. Explicit path values compare lexically as platform paths without filesystem access: a trailing separator is equivalent, while changing between a `~/...` spelling and its expanded form is a pending change. A pending change never switches paths, moves files, reads the pending directory, or deletes data.

Synthetic TOML example (illustrative values, not defaults):

```toml
[session_store]
backend = "jsonl"
data_dir = "~/example/session-data"
fsync_on_append = true
```
"#;
const FSYNC_GUIDE: &str = r#"Controls durability syncing for JSONL session writes. The field is required in the required `session_store` section and accepted for both backends; `memory` ignores it.

When `true`, JSONL writes flush and sync file contents before success is reported: agent history appends and their presence markers, turn and child journals, recovery records, and prompt-cache metadata staging. This adds per-write durability at a cost. When `false`, those file-content syncs are skipped; already committed data is not rewritten. The setting does not guarantee Windows directory-entry persistence or ordering across an OS crash or power loss, and it never weakens the independent durability barrier of the session-data journal.

`fsync_on_append` is live: a committed change applies to subsequent appends without restart and does not retroactively sync existing files. A rejected change leaves the active setting unchanged. `null` is rejected; the field has no built-in default.

Synthetic TOML example (illustrative values, not defaults):

```toml
[session_store]
backend = "jsonl"
fsync_on_append = true
```
"#;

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
            .with_syntax(InputSyntax::Enum(&["memory", "jsonl"]))
            .with_guide(BACKEND_GUIDE),
        )?;
        registration.register_presentation(
            PresentationDeclaration::new(
                DATA_DIR_PRESENTATION,
                "set the base directory for JSONL session files",
                [DATA_DIR_VALUE.id(), DATA_DIR_DEFAULT.id()],
                [DATA_DIR_FIELD],
            )
            .with_syntax(InputSyntax::ConstrainedString("directory path; expands home"))
            .with_guide(DATA_DIR_GUIDE),
        )?;
        registration.register_presentation(
            PresentationDeclaration::new(
                FSYNC_PRESENTATION,
                "sync jsonl appends and prompt-cache metadata writes",
                [FSYNC_VALUE.id()],
                [FSYNC_FIELD],
            )
            .with_syntax(InputSyntax::Bool)
            .with_guide(FSYNC_GUIDE),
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

fn project_data_dir(value: &Option<PathBuf>) -> SafeDisplayValue {
    match value {
        Some(path) => SafeDisplayValue::string(path.to_string_lossy().into_owned()),
        None => SafeDisplayValue::absent(),
    }
}
