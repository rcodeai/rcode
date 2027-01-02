//! Owner-local CQC declarations, typed vault configuration facts, validation, safe
//! presentation, and validated startup settings capture (`CQC-API-01..02`, `VEX-API-01..05`).

use super::{
    compare_key_path, compare_store_path, compare_system_storage, diagnostic,
    validate_distinct_targets, validate_distinct_targets_diagnostic, validate_path_fields,
    validate_section, validate_section_diagnostic, VaultPath, VaultSettings, CONFIG_NAMESPACE,
    DEFAULT_KEY_PATH, DEFAULT_STORE_PATH, KEY_PATH_COMPARATOR_ID, KEY_PATH_FIELD,
    STORE_PATH_COMPARATOR_ID, STORE_PATH_FIELD, SYSTEM_STORAGE_COMPARATOR_ID,
    SYSTEM_STORAGE_FIELD,
};
use rcode_config_contract::{
    ApplyTiming, BindingGraph, BindingRegistry, Candidate, ConfigPresentationPayload, DeclaredInputs,
    Disclosure, DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey,
    FieldNull, FieldPath, InputDeclaration, InputSyntax, OwnerDeclaration, OwnerRegistration,
    ValueCompletion,
    PartialSection, PersistenceSensitivity, PresentationDeclaration, PresentationKey,
    PresentationRow, RestartDeclaration, SafeDisplayValue, SectionAbsent, SectionNull,
    SourceFlags, UnknownFields,
};
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigResolutionContext, ConfigSnapshot,
    ConfigValidationPayload, CoreError, CoreResult, HookOutcome,
};
use rcode_vault_contract::VaultError;
use serde_json::Value;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

const OWNER: &str = "vault";
const VALIDATOR: &str = "vault.config";
const CONFIG_INVALID: &str = "invalid 'vault' configuration";
const BINDINGS_INVALID: &str = "invalid vault configuration bindings";

const SYSTEM_STORAGE_FIELD_KEY: FieldKey = FieldKey::new(SYSTEM_STORAGE_FIELD);
const STORE_PATH_FIELD_KEY: FieldKey = FieldKey::new(STORE_PATH_FIELD);
const KEY_PATH_FIELD_KEY: FieldKey = FieldKey::new(KEY_PATH_FIELD);

const SYSTEM_STORAGE_PATH: FieldPath = FieldPath::new(&[CONFIG_NAMESPACE, SYSTEM_STORAGE_FIELD]);
const STORE_PATH_PATH: FieldPath = FieldPath::new(&[CONFIG_NAMESPACE, STORE_PATH_FIELD]);
const KEY_PATH_PATH: FieldPath = FieldPath::new(&[CONFIG_NAMESPACE, KEY_PATH_FIELD]);

pub(crate) const SYSTEM_STORAGE_DEFAULT: FactKey<Option<bool>> =
    FactKey::new("vault.system_storage.default");
pub(crate) const SYSTEM_STORAGE_VALUE: FactKey<Option<bool>> =
    FactKey::new("vault.system_storage.final");
pub(crate) const STORE_PATH_DEFAULT: FactKey<VaultPath> =
    FactKey::new("vault.store_path.default");
pub(crate) const STORE_PATH_VALUE: FactKey<VaultPath> = FactKey::new("vault.store_path.final");
pub(crate) const KEY_PATH_DEFAULT: FactKey<VaultPath> = FactKey::new("vault.key_path.default");
pub(crate) const KEY_PATH_VALUE: FactKey<VaultPath> = FactKey::new("vault.key_path.final");

const SYSTEM_STORAGE_PRESENTATION: PresentationKey =
    PresentationKey::new("vault.system_storage", SYSTEM_STORAGE_PATH);
const STORE_PATH_PRESENTATION: PresentationKey =
    PresentationKey::new("vault.store_path", STORE_PATH_PATH);
const KEY_PATH_PRESENTATION: PresentationKey =
    PresentationKey::new("vault.key_path", KEY_PATH_PATH);

const SYSTEM_STORAGE_DESCRIPTION: &str =
    "select OS credential storage or a local key file for vault key custody";
const STORE_PATH_DESCRIPTION: &str = "set the local encrypted vault database file path";
const KEY_PATH_DESCRIPTION: &str = "set the local fallback vault key file path";
const PATH_SYNTAX_RULE: &str = "absolute or home-relative ~/ file path; expands home; store and key paths must differ";

// Spec: VEX-API-02, VEX-API-03, VEX-API-05, CQC-API-02
const SYSTEM_STORAGE_GUIDE: &str = r#"Selects how the vault master key is stored. The `vault` section is optional; every `[vault]` field is restart-required, and omission of `system_storage` is a distinct third state, not a Boolean default.

- Omitted: automatic custody. Prefer the platform credential service and allow the private key file only after verified lack of backend support at first initialization. Omission pins existing custody even when system availability later changes.
- `true`: requires system credential storage. Do not fall back to a key file; missing or unavailable system support fails explicitly.
- `false`: selects file custody at `key_path` without probing the system credential service.

Only an explicit mismatch at first use can request custody migration; an unreadable store or existing external credential is never overwritten or silently replaced. Changing between omitted, `true`, and `false` is validated and reported as pending, while the active vault keeps its custody mode until restart. An omitted value is never synthesized into an explicit Boolean for comparison.

Synthetic TOML example (illustrative values, not defaults):

```toml
[vault]
system_storage = true
```
"#;
const PATHS_GUIDE: &str = r#"Configures the absolute or home-relative file paths for the local encrypted vault database (`store_path`) and its file-custody fallback key (`key_path`). Both fields are optional and restart-required.

- Omitted defaults derive from the immutable process `DataRoot`: `<data_root>/local/vault.db` and `<data_root>/local/vault.key` (using the injected-home fallback when no root service is registered). Defaults are not written back into configuration.
- Explicit values must be absolute file paths or start with `~/`; `~user`, bare `~`, trailing separators, `.` or `..` segments, repeated separators, and NUL characters are rejected. A leading `~` expands through the injected home directory. Validation is lexical and never probes the filesystem.
- `store_path` and `key_path` must resolve to different targets; identical paths are rejected. Each path is resolved independently.

Changing either value selects a location for the next process; it never moves, migrates, or deletes existing files, and a pending path is not opened or created before restart. Omission is distinct from an explicit path for restart comparison and is never proven equivalent, even when the explicit path names the default location. Two explicit values that normalize to the same lexical path are restart-equivalent. The active vault keeps its current files until restart or until the desired value is equivalent again. `key_path` is used only when file custody is active (explicit `false` or automatic fallback).

Synthetic TOML example (illustrative values, not defaults):

```toml
[vault]
system_storage = false
store_path = "~/example/vault.db"
key_path = "~/example/vault.key"
```
"#;

fn context_copy(context: &ConfigResolutionContext) -> ConfigResolutionContext {
    ConfigResolutionContext::new(context.home_dir().map(Path::to_path_buf))
}

pub(crate) fn register(
    registry: &BindingRegistry,
    context: &ConfigResolutionContext,
    default_context: &ConfigResolutionContext,
) -> CoreResult<OwnerRegistration> {
    let owner = registry.register_owner(OwnerDeclaration::new(
        OWNER,
        CONFIG_NAMESPACE,
        VALIDATOR,
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Reject,
        vec![
            FieldDeclaration::new(
                SYSTEM_STORAGE_FIELD_KEY,
                SYSTEM_STORAGE_PATH,
                SYSTEM_STORAGE_VALUE.id(),
                Some(SYSTEM_STORAGE_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::Restart,
                Some(RestartDeclaration {
                    path: SYSTEM_STORAGE_PATH,
                    comparator_id: SYSTEM_STORAGE_COMPARATOR_ID,
                    comparator: compare_system_storage,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                STORE_PATH_FIELD_KEY,
                STORE_PATH_PATH,
                STORE_PATH_VALUE.id(),
                Some(STORE_PATH_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::Restart,
                Some(RestartDeclaration {
                    path: STORE_PATH_PATH,
                    comparator_id: STORE_PATH_COMPARATOR_ID,
                    comparator: compare_store_path,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                KEY_PATH_FIELD_KEY,
                KEY_PATH_PATH,
                KEY_PATH_VALUE.id(),
                Some(KEY_PATH_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::Restart,
                Some(RestartDeclaration {
                    path: KEY_PATH_PATH,
                    comparator_id: KEY_PATH_COMPARATOR_ID,
                    comparator: compare_key_path,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
        ],
    ));

    owner.register_fact(FactDeclaration::new(
        SYSTEM_STORAGE_DEFAULT,
        context_copy(context),
        [],
        [],
        default_system_storage,
    ))?;
    owner.register_fact(FactDeclaration::new(
        SYSTEM_STORAGE_VALUE,
        context_copy(context),
        [SYSTEM_STORAGE_FIELD_KEY],
        [InputDeclaration::required(SYSTEM_STORAGE_DEFAULT)],
        final_system_storage,
    ))?;
    owner.register_fact(FactDeclaration::new(
        STORE_PATH_DEFAULT,
        context_copy(default_context),
        [],
        [],
        default_store_path,
    ))?;
    owner.register_fact(FactDeclaration::new(
        STORE_PATH_VALUE,
        context_copy(context),
        [STORE_PATH_FIELD_KEY],
        [InputDeclaration::required(STORE_PATH_DEFAULT)],
        final_store_path,
    ))?;
    owner.register_fact(FactDeclaration::new(
        KEY_PATH_DEFAULT,
        context_copy(default_context),
        [],
        [],
        default_key_path,
    ))?;
    owner.register_fact(FactDeclaration::new(
        KEY_PATH_VALUE,
        context_copy(context),
        [KEY_PATH_FIELD_KEY],
        [InputDeclaration::required(KEY_PATH_DEFAULT)],
        final_key_path,
    ))?;

    owner.register_presentation(
        PresentationDeclaration::new(
            SYSTEM_STORAGE_PRESENTATION,
            SYSTEM_STORAGE_DESCRIPTION,
            [SYSTEM_STORAGE_VALUE.id(), SYSTEM_STORAGE_DEFAULT.id()],
            [SYSTEM_STORAGE_FIELD_KEY],
        )
        .with_syntax(InputSyntax::Bool)
        .with_guide(SYSTEM_STORAGE_GUIDE),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            STORE_PATH_PRESENTATION,
            STORE_PATH_DESCRIPTION,
            [STORE_PATH_VALUE.id(), STORE_PATH_DEFAULT.id()],
            [STORE_PATH_FIELD_KEY],
        )
        .with_syntax(InputSyntax::SuggestedString {
            rule: PATH_SYNTAX_RULE,
            completion: ValueCompletion::FilePaths,
        })
        .with_guide(PATHS_GUIDE),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            KEY_PATH_PRESENTATION,
            KEY_PATH_DESCRIPTION,
            [KEY_PATH_VALUE.id(), KEY_PATH_DEFAULT.id()],
            [KEY_PATH_FIELD_KEY],
        )
        .with_syntax(InputSyntax::SuggestedString {
            rule: PATH_SYNTAX_RULE,
            completion: ValueCompletion::FilePaths,
        })
        .with_guide(PATHS_GUIDE),
    )?;

    Ok(owner)
}

pub(crate) fn validate_candidate(
    registry: &BindingRegistry,
    owner: &OwnerRegistration,
    context: &ConfigResolutionContext,
    default_context: &ConfigResolutionContext,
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
        validate_section_diagnostic(payload.candidate.document())?;
        validate_path_fields(payload.candidate.document(), context, default_context)?;
        let evaluation = owner
            .evaluation(&graph, Arc::clone(&payload.candidate))
            .map_err(|_| evaluation_diagnostic())?;
        let _system_storage = evaluation
            .get(&SYSTEM_STORAGE_VALUE)
            .map_err(|_| evaluation_diagnostic())?;
        let store_path = evaluation
            .get(&STORE_PATH_VALUE)
            .map_err(|_| evaluation_diagnostic())?;
        let key_path = evaluation
            .get(&KEY_PATH_VALUE)
            .map_err(|_| evaluation_diagnostic())?;
        validate_distinct_targets_diagnostic(&store_path, &key_path)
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
    diagnostic(
        "bindings",
        "evaluation",
        "check the vault binding registration for invalid field declarations",
    )
}

/// Captures validated frozen startup settings from one validated candidate snapshot.
///
/// Missing injected home for a `~` path is a lazy use failure (`Unavailable`), never a
/// validation failure (`VEX-API-01`, `VEX-ACC-01`).
pub(crate) fn runtime_settings(
    owner: &OwnerRegistration,
    graph: &BindingGraph,
    snapshot: Arc<ConfigSnapshot>,
) -> Result<VaultSettings, VaultError> {
    validate_section(snapshot.document()).map_err(|_| VaultError::Unavailable)?;
    let evaluation = owner
        .evaluation(graph, snapshot)
        .map_err(|_| VaultError::Unavailable)?;
    let system_storage = evaluation
        .get(&SYSTEM_STORAGE_VALUE)
        .map_err(|_| VaultError::Unavailable)?;
    let store_path = evaluation
        .get(&STORE_PATH_VALUE)
        .map_err(|_| VaultError::Unavailable)?;
    let key_path = evaluation
        .get(&KEY_PATH_VALUE)
        .map_err(|_| VaultError::Unavailable)?;
    validate_distinct_targets(&store_path, &key_path).map_err(|_| VaultError::Unavailable)?;
    let store_path = store_path
        .resolved()
        .map(Path::to_path_buf)
        .ok_or(VaultError::Unavailable)?;
    let key_path = key_path
        .resolved()
        .map(Path::to_path_buf)
        .ok_or(VaultError::Unavailable)?;
    Ok(VaultSettings {
        store_path,
        key_path,
        system_storage: *system_storage,
        activated: AtomicBool::new(false),
    })
}

pub(crate) fn present(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
) -> CoreResult<()> {
    let selected = *payload.request().metadata.key();
    if payload.is_default_only() {
        if selected == SYSTEM_STORAGE_PRESENTATION {
            let Some(default) =
                payload.evaluation(owner, &selected, &SYSTEM_STORAGE_DEFAULT)?
            else {
                return Ok(());
            };
            payload.push(
                owner,
                PresentationRow::default_only(
                    selected,
                    Some(project_system_storage(*default.as_ref())),
                ),
            )?;
        } else if selected == STORE_PATH_PRESENTATION {
            present_default_path(owner, payload, STORE_PATH_PRESENTATION, &STORE_PATH_DEFAULT)?;
        } else if selected == KEY_PATH_PRESENTATION {
            present_default_path(owner, payload, KEY_PATH_PRESENTATION, &KEY_PATH_DEFAULT)?;
        }
        return Ok(());
    }
    if selected == SYSTEM_STORAGE_PRESENTATION {
        let Some(default) =
            payload.evaluation(owner, &SYSTEM_STORAGE_PRESENTATION, &SYSTEM_STORAGE_DEFAULT)?
        else {
            return Ok(());
        };
        let Some(effective) =
            payload.evaluation(owner, &SYSTEM_STORAGE_PRESENTATION, &SYSTEM_STORAGE_VALUE)?
        else {
            return Ok(());
        };
        let Disclosure::Known(source) = presentation_source(payload, SYSTEM_STORAGE_FIELD_KEY)?
        else {
            return Ok(());
        };
        payload.push(
            owner,
            PresentationRow::new(
                SYSTEM_STORAGE_PRESENTATION,
                Disclosure::Known(Some(project_system_storage(*default.as_ref()))),
                Disclosure::Known(project_system_storage(*effective.as_ref())),
                Disclosure::Known(ApplyTiming::Restart),
                Disclosure::Known(source),
            ),
        )?;
    } else if selected == STORE_PATH_PRESENTATION {
        present_path(
            owner,
            payload,
            STORE_PATH_PRESENTATION,
            &STORE_PATH_DEFAULT,
            &STORE_PATH_VALUE,
            STORE_PATH_FIELD_KEY,
        )?;
    } else if selected == KEY_PATH_PRESENTATION {
        present_path(
            owner,
            payload,
            KEY_PATH_PRESENTATION,
            &KEY_PATH_DEFAULT,
            &KEY_PATH_VALUE,
            KEY_PATH_FIELD_KEY,
        )?;
    }
    Ok(())
}

fn present_default_path(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
    key: PresentationKey,
    default_key: &FactKey<VaultPath>,
) -> CoreResult<()> {
    let Some(default) = payload.evaluation(owner, &key, default_key)? else {
        return Ok(());
    };
    payload.push(
        owner,
        PresentationRow::default_only(
            key,
            Some(SafeDisplayValue::string(default.display())),
        ),
    )
}

fn present_path(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
    key: PresentationKey,
    default_key: &FactKey<VaultPath>,
    value_key: &FactKey<VaultPath>,
    field: FieldKey,
) -> CoreResult<()> {
    let Some(default) = payload.evaluation(owner, &key, default_key)? else {
        return Ok(());
    };
    let Some(effective) = payload.evaluation(owner, &key, value_key)? else {
        return Ok(());
    };
    let Disclosure::Known(source) = presentation_source(payload, field)? else {
        return Ok(());
    };
    payload.push(
        owner,
        PresentationRow::new(
            key,
            Disclosure::Known(Some(SafeDisplayValue::string(default.display()))),
            Disclosure::Known(SafeDisplayValue::string(effective.display())),
            Disclosure::Known(ApplyTiming::Restart),
            Disclosure::Known(source),
        ),
    )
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

fn project_system_storage(value: Option<bool>) -> SafeDisplayValue {
    match value {
        None => SafeDisplayValue::absent(),
        Some(value) => SafeDisplayValue::boolean(value),
    }
}

fn default_system_storage(
    _candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<bool>> {
    Ok(None)
}

fn final_system_storage(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<bool>> {
    let default = inputs.get(&SYSTEM_STORAGE_DEFAULT)?;
    candidate.with_raw_field(&SYSTEM_STORAGE_FIELD_KEY, |document, path| {
        match value_at(document, path.segments()) {
            None => Ok(*default.as_ref()),
            Some(Value::Bool(value)) => Ok(Some(*value)),
            Some(_) => Err(CoreError::Config(CONFIG_INVALID.to_string())),
        }
    })
}

fn default_store_path(
    candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<VaultPath> {
    VaultPath::parse(DEFAULT_STORE_PATH, candidate.context(), STORE_PATH_FIELD)
}

fn final_store_path(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<VaultPath> {
    final_path(
        candidate,
        inputs,
        &STORE_PATH_DEFAULT,
        &STORE_PATH_FIELD_KEY,
        STORE_PATH_FIELD,
    )
}

fn default_key_path(
    candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<VaultPath> {
    VaultPath::parse(DEFAULT_KEY_PATH, candidate.context(), KEY_PATH_FIELD)
}

fn final_key_path(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<VaultPath> {
    final_path(
        candidate,
        inputs,
        &KEY_PATH_DEFAULT,
        &KEY_PATH_FIELD_KEY,
        KEY_PATH_FIELD,
    )
}

fn final_path(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
    default_key: &FactKey<VaultPath>,
    field: &FieldKey,
    label: &'static str,
) -> CoreResult<VaultPath> {
    let default = inputs.get(default_key)?;
    candidate.with_raw_field(field, |document, path| {
        match value_at(document, path.segments()) {
            None => Ok(default.as_ref().clone()),
            Some(Value::String(raw)) => VaultPath::parse(raw, candidate.context(), label),
            Some(_) => Err(CoreError::Config(CONFIG_INVALID.to_string())),
        }
    })
}

fn value_at<'a>(
    document: &'a ConfigDocument,
    segments: &[&str],
) -> Option<&'a Value> {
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
    use rcode_config_contract::{BindingRegistry, InputSyntax};
    use rcode_core::{
        ConfigPath, ConfigStore, ConfigValidationPayload, ConfigResolutionContext, HookOutcome,
    };
    use serde_json::{json, Value as JsonValue};
    use std::path::PathBuf;

    fn document(section: Option<JsonValue>) -> ConfigDocument {
        let mut document = ConfigDocument::new();
        if let Some(section) = section {
            document.insert(CONFIG_NAMESPACE.to_string(), section);
        }
        document
    }

    fn snapshot(section: Option<JsonValue>) -> Arc<ConfigSnapshot> {
        ConfigStore::new(document(section)).current()
    }

    fn validation(
        registry: &BindingRegistry,
        owner: &OwnerRegistration,
        context: &ConfigResolutionContext,
        default_context: &ConfigResolutionContext,
        section: Option<JsonValue>,
    ) -> (HookOutcome, Option<ConfigDiagnostic>) {
        let candidate = snapshot(section);
        let current = Arc::clone(&candidate);
        let mut payload = ConfigValidationPayload {
            current,
            candidate,
            changed_sections: Vec::new(),
            rejection_reason: None,
        };
        let outcome =
            validate_candidate(registry, owner, context, default_context, &mut payload);
        (outcome, payload.rejection_reason)
    }

    fn registered(
        context: &ConfigResolutionContext,
    ) -> (BindingRegistry, OwnerRegistration, ConfigResolutionContext) {
        let registry = BindingRegistry::new();
        let default_context =
            ConfigResolutionContext::new(context.home_dir().map(|home| home.join(".rcode")));
        let owner = register(&registry, context, &default_context).expect("register vault owner");
        (registry, owner, default_context)
    }

    #[test]
    fn owner_evaluates_tri_state_and_resolved_paths_per_candidate() {
        let home = tempfile::tempdir().expect("temporary home");
        let context = ConfigResolutionContext::new(Some(home.path().to_path_buf()));
        let (registry, owner, _default_context) = registered(&context);
        let graph = registry.verify().expect("verified graph");

        let defaults = owner
            .evaluation(&graph, snapshot(None))
            .expect("default evaluation");
        assert_eq!(*defaults.get(&SYSTEM_STORAGE_VALUE).unwrap(), None);
        assert_eq!(
            defaults.get(&STORE_PATH_VALUE).unwrap().resolved(),
            Some(home.path().join(".rcode/local/vault.db").as_path())
        );
        assert_eq!(
            defaults.get(&KEY_PATH_VALUE).unwrap().resolved(),
            Some(home.path().join(".rcode/local/vault.key").as_path())
        );

        let first_store = if cfg!(windows) {
            r"C:\rcode\first-vault.db"
        } else {
            "/tmp/first-vault.db"
        };
        let explicit = owner
            .evaluation(
                &graph,
                snapshot(Some(json!({
                    "system_storage": false,
                    "store_path": first_store,
                    "key_path": "~/second-vault.key"
                }))),
            )
            .expect("explicit evaluation");
        assert_eq!(*explicit.get(&SYSTEM_STORAGE_VALUE).unwrap(), Some(false));
        assert_eq!(
            explicit.get(&STORE_PATH_VALUE).unwrap().resolved(),
            Some(std::path::Path::new(first_store))
        );
        assert_eq!(
            explicit.get(&KEY_PATH_VALUE).unwrap().resolved(),
            Some(home.path().join("second-vault.key").as_path())
        );

        let true_value = owner
            .evaluation(&graph, snapshot(Some(json!({ "system_storage": true }))))
            .expect("explicit true evaluation");
        assert_eq!(*true_value.get(&SYSTEM_STORAGE_VALUE).unwrap(), Some(true));
        let false_value = owner
            .evaluation(&graph, snapshot(Some(json!({ "system_storage": false }))))
            .expect("explicit false evaluation");
        assert_eq!(*false_value.get(&SYSTEM_STORAGE_VALUE).unwrap(), Some(false));
    }

    #[test]
    fn root_default_context_supplies_defaults_while_explicit_home_paths_expand_home() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let home = temp.path().join("home");
        let root = temp.path().join("data-root");
        let context = ConfigResolutionContext::new(Some(home.clone()));
        let default_context = ConfigResolutionContext::new(Some(root.clone()));
        let registry = BindingRegistry::new();
        let owner = register(&registry, &context, &default_context).expect("register vault owner");
        let graph = registry.verify().expect("verified graph");

        let defaults = owner
            .evaluation(&graph, snapshot(None))
            .expect("default evaluation");
        assert_eq!(
            defaults.get(&STORE_PATH_VALUE).unwrap().resolved(),
            Some(root.join("local/vault.db").as_path())
        );
        assert_eq!(
            defaults.get(&KEY_PATH_VALUE).unwrap().resolved(),
            Some(root.join("local/vault.key").as_path())
        );

        let explicit = owner
            .evaluation(
                &graph,
                snapshot(Some(json!({
                    "store_path": "~/custom-vault.db",
                    "key_path": "~/custom-vault.key"
                }))),
            )
            .expect("explicit evaluation");
        assert_eq!(
            explicit.get(&STORE_PATH_VALUE).unwrap().resolved(),
            Some(home.join("custom-vault.db").as_path())
        );
        assert_eq!(
            explicit.get(&KEY_PATH_VALUE).unwrap().resolved(),
            Some(home.join("custom-vault.key").as_path())
        );

        let colliding_key = root.join("local/vault.db").to_string_lossy().into_owned();
        let (outcome, reason) = validation(
            &registry,
            &owner,
            &context,
            &default_context,
            Some(json!({ "key_path": colliding_key })),
        );
        assert_eq!(outcome, HookOutcome::ShortCircuit, "reason: {reason:?}");
        assert_eq!(
            reason,
            Some(ConfigDiagnostic::new(
                "vault",
                "store_path",
                "path",
                "set store_path and key_path to different files",
            ))
        );
    }

    #[test]
    fn validation_accepts_tilde_without_home_and_defers_runtime_failure() {
        let missing_home = ConfigResolutionContext::new(None);
        let (registry, owner, default_context) = registered(&missing_home);

        let (outcome, reason) =
            validation(&registry, &owner, &missing_home, &default_context, None);
        assert_eq!(outcome, HookOutcome::Continue, "reason: {reason:?}");

        let tilde_snapshot = snapshot(Some(json!({
            "store_path": "~/vault.db",
            "key_path": "~/vault.key"
        })));
        let graph = registry.verify().expect("verified graph");
        assert_eq!(
            runtime_settings(&owner, &graph, Arc::clone(&tilde_snapshot)).err(),
            Some(VaultError::Unavailable),
            "missing home fails lazily on first use"
        );

        let absolute_store = if cfg!(windows) { r"C:\rcode\vault.db" } else { "/tmp/vault.db" };
        let absolute_key = if cfg!(windows) { r"C:\rcode\vault.key" } else { "/tmp/vault.key" };
        let absolute_snapshot = snapshot(Some(json!({
            "store_path": absolute_store,
            "key_path": absolute_key
        })));
        let (outcome, reason) = validation(
            &registry,
            &owner,
            &missing_home,
            &default_context,
            Some(json!({ "store_path": absolute_store, "key_path": absolute_key })),
        );
        assert_eq!(outcome, HookOutcome::Continue, "reason: {reason:?}");
        let settings = runtime_settings(&owner, &graph, absolute_snapshot)
            .expect("absolute paths do not require home");
        assert_eq!(settings.store_path, PathBuf::from(absolute_store));
        assert_eq!(settings.key_path, PathBuf::from(absolute_key));
        assert_eq!(settings.system_storage, None);
        assert!(!settings.activated.load(std::sync::atomic::Ordering::Acquire));
    }

    #[test]
    fn validation_rejects_unknown_fields_bad_types_identical_targets_and_escape_paths() {
        let home = tempfile::tempdir().expect("temporary home");
        let context = ConfigResolutionContext::new(Some(home.path().to_path_buf()));
        let (registry, owner, default_context) = registered(&context);

        let same_via_home = home.path().join("vault.db").to_string_lossy().into_owned();
        let escape_path: &str = if cfg!(windows) {
            r"C:\rcode\vault\..\escape.db"
        } else {
            "/tmp/../escape.db"
        };
        let identical_path: &str = if cfg!(windows) {
            r"C:\rcode\vault.db"
        } else {
            "/tmp/vault.db"
        };
        let redundant_path: &str = if cfg!(windows) {
            r"C:\rcode\vault//.\vault.db"
        } else {
            "/tmp//./vault.db"
        };
        let invalid_sections = [
            (
                json!(null),
                ConfigDiagnostic::new(
                    "vault",
                    "section",
                    "type",
                    "use a [vault] table or omit the section",
                ),
            ),
            (
                json!({ "unknown": true }),
                ConfigDiagnostic::new(
                    "vault",
                    "section",
                    "unknown_field",
                    "remove unknown fields; allowed fields are system_storage, store_path, and key_path",
                ),
            ),
            (
                json!({ "system_storage": "true" }),
                ConfigDiagnostic::new(
                    "vault",
                    "system_storage",
                    "type",
                    "use a boolean (true or false), or omit system_storage",
                ),
            ),
            (
                json!({ "system_storage": null }),
                ConfigDiagnostic::new(
                    "vault",
                    "system_storage",
                    "type",
                    "use a boolean (true or false), or omit system_storage",
                ),
            ),
            (
                json!({ "store_path": 4 }),
                ConfigDiagnostic::new(
                    "vault",
                    "store_path",
                    "type",
                    "use a file path string, or omit store_path",
                ),
            ),
            (
                json!({ "key_path": null }),
                ConfigDiagnostic::new(
                    "vault",
                    "key_path",
                    "type",
                    "use a file path string, or omit key_path",
                ),
            ),
            (
                json!({ "store_path": "relative/vault.db" }),
                ConfigDiagnostic::new(
                    "vault",
                    "store_path",
                    "path",
                    "use an absolute path or a path starting with '~/'",
                ),
            ),
            (
                json!({ "store_path": "~user/vault.db" }),
                ConfigDiagnostic::new(
                    "vault",
                    "store_path",
                    "path",
                    "use '~/' for a home-relative path or an absolute path; '~user' is not supported",
                ),
            ),
            (
                json!({ "store_path": escape_path }),
                ConfigDiagnostic::new(
                    "vault",
                    "store_path",
                    "path",
                    "remove '..' components from the path",
                ),
            ),
            (
                json!({ "store_path": identical_path, "key_path": identical_path }),
                ConfigDiagnostic::new(
                    "vault",
                    "store_path",
                    "path",
                    "set store_path and key_path to different files",
                ),
            ),
            (
                json!({ "store_path": redundant_path, "key_path": identical_path }),
                ConfigDiagnostic::new(
                    "vault",
                    "store_path",
                    "path",
                    "remove repeated or trailing separators from the path",
                ),
            ),
            (
                json!({
                    "store_path": same_via_home,
                    "key_path": "~/vault.db"
                }),
                ConfigDiagnostic::new(
                    "vault",
                    "store_path",
                    "path",
                    "set store_path and key_path to different files",
                ),
            ),
        ];
        for (section, expected) in invalid_sections {
            let (outcome, reason) =
                validation(&registry, &owner, &context, &default_context, Some(section.clone()));
            assert_eq!(
                outcome,
                HookOutcome::ShortCircuit,
                "invalid section was accepted: {section}"
            );
            assert_eq!(reason, Some(expected), "unexpected diagnostic for {section}");
        }
    }

    #[test]
    fn presentation_metadata_exposes_static_descriptions_and_restart_closure() {
        let home = tempfile::tempdir().expect("temporary home");
        let context = ConfigResolutionContext::new(Some(home.path().to_path_buf()));
        let (registry, _owner, _default_context) = registered(&context);

        for (field, description, syntax) in [
            (
                SYSTEM_STORAGE_FIELD,
                SYSTEM_STORAGE_DESCRIPTION,
                InputSyntax::Bool,
            ),
            (
                STORE_PATH_FIELD,
                STORE_PATH_DESCRIPTION,
                InputSyntax::SuggestedString {
                    rule: PATH_SYNTAX_RULE,
                    completion: ValueCompletion::FilePaths,
                },
            ),
            (
                KEY_PATH_FIELD,
                KEY_PATH_DESCRIPTION,
                InputSyntax::SuggestedString {
                    rule: PATH_SYNTAX_RULE,
                    completion: ValueCompletion::FilePaths,
                },
            ),
        ] {
            let path = ConfigPath::new([CONFIG_NAMESPACE, field]).expect("field path");
            let metadata = registry
                .presentation_for_path(&path)
                .expect("presentation metadata query")
                .expect("presentation metadata exists");
            assert_eq!(metadata.description(), description);
            assert_eq!(metadata.syntax(), Some(syntax));
            let guide = metadata.guide().expect("recommended key has a usage guide");
            assert!(!guide.trim().is_empty());
            assert!(guide.chars().count() <= 8_000);
            assert!(guide
                .chars()
                .all(|character| !character.is_control() || character == '\n' || character == '\t'));
            assert!(guide.contains("```toml"));
            assert!(metadata
                .restart_paths()
                .iter()
                .any(|restart| restart.to_core_path().expect("restart path") == path));
        }
    }
}
