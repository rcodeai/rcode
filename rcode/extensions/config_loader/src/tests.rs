//! Focused acceptance tests for `CFG-ACC-01..16` and the watcher/signal/secrecy contracts.
//!
//! CTR-INV-07: every test injects its environment map, uses a unique `tempfile::TempDir`,
//! never mutates process environment/CWD, and synchronizes on `EventBus` envelopes,
//! notification state, or cancellation rather than arbitrary sleeps. The bounded timeouts
//! below are explicit debounce/negative assertions and watcher liveness guards.

use async_trait::async_trait;

use super::{
    merge, CommandRunner, ConfigLoaderConfig, ConfigLoaderExtension, Environment, LoaderCore,
    PresetDefaults, ShellCommandRunner,
};
use rcode_core::{
    BoxFuture, ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigReloadStatus,
    ConfigReloadedEvent, ConfigReloader, ConfigResolutionContext, ConfigValidationPayload,
    CoreError, CoreResult, Engine, EngineBuilder, EventEnvelope, EventReceiver, Extension,
    HookOutcome, QuiescePhase, Scope, ScopeFilter, SourceContext, HOOK_CONFIG_VALIDATE,
    TOPIC_CONFIG_RELOAD_FAILED, TOPIC_CONFIG_RELOADED, TOPIC_CONFIG_RESTART_REQUIRED,
};
use rcode_config_contract::{
    ApplyTiming, BindingRegistry, Candidate, ConfigEditor, ConfigOverrides,
    ConfigPresentationPayload, DeclaredInputs, Disclosure, DisclosurePolicy, EditorError,
    FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, FactDeclaration, FactKey,
    InputSyntax, OwnerDeclaration, OwnerRegistration, OverrideOp, PartialSection,
    PersistenceSensitivity, PresentationBatch, PresentationDeclaration, PresentationKey,
    PresentationRow, SafeDisplayValue, SaveConfirmation, SaveOutcome, SaveWarning,
    SectionAbsent, SectionNull, UnknownFields, CONFIG_CONTRACT_PRESENTATION,
};
use rcode_protocol::{
    ActivityStatus, DataRoot, OperationContext, OperationId, OperationIdIssuer, OperationReloader,
    OperationSource, ReloadTerminalEvent, ReloadTerminalObserver, ReloadTerminalStatus,
    SafeReloadFailure, topics,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;

fn assert_save_status_paths(
    save: &rcode_config_contract::SaveStatus,
    unsaved: &[&[&str]],
    saved_but_masked: &[&[&str]],
) {
    let paths = |paths: &[&[&str]]| {
        paths
            .iter()
            .map(|path| ConfigPath::new(path.iter().copied()).expect("valid test config path"))
            .collect::<Vec<_>>()
    };
    assert_eq!(save.unsaved_paths, paths(unsaved));
    assert_eq!(save.saved_but_masked_paths, paths(saved_but_masked));
}

fn expect_save_confirmation(
    outcome: SaveOutcome,
    expected_warnings: &[SaveWarning],
) -> SaveConfirmation {
    let SaveOutcome::ConfirmationRequired {
        token,
        warnings,
        paths,
        masked_paths,
    } = outcome
    else {
        panic!("save must request confirmation for its exact warnings");
    };
    assert!(!paths.is_empty());
    assert!(masked_paths.iter().all(|path| paths.contains(path)));
    assert_eq!(
        warnings.contains(&SaveWarning::MaskedEntry),
        !masked_paths.is_empty()
    );
    assert_eq!(warnings.len(), expected_warnings.len());
    for expected in expected_warnings {
        assert!(warnings.contains(expected), "missing warning {expected:?}");
    }
    token
}

const EDITOR_TEST_VALUE_FIELD: FieldKey = FieldKey::new("value");
const EDITOR_TEST_VALUE_FACT: FactKey<Option<String>> = FactKey::new("editor_test.demo.value");
const EDITOR_TEST_VALUE_KEY: PresentationKey =
    PresentationKey::new("editor_test.demo.value", FieldPath::new(&["demo", "value"]));
const EDITOR_TEST_LATER_FIELD: FieldKey = FieldKey::new("later");
const EDITOR_TEST_LATER_FACT: FactKey<Option<String>> = FactKey::new("editor_test.demo.later");
const EDITOR_TEST_LATER_KEY: PresentationKey =
    PresentationKey::new("editor_test.demo.z_later", FieldPath::new(&["demo", "later"]));
const EDITOR_TEST_NESTED_ORDINARY_FIELD: FieldKey = FieldKey::new("nested_ordinary");
const EDITOR_TEST_NESTED_ORDINARY_FACT: FactKey<Option<String>> =
    FactKey::new("editor_test.demo.nested.ordinary");
const EDITOR_TEST_NESTED_SENSITIVE_FIELD: FieldKey = FieldKey::new("nested_sensitive");
const EDITOR_TEST_NESTED_SENSITIVE_FACT: FactKey<Option<String>> =
    FactKey::new("editor_test.demo.nested.sensitive");

const DEMO_PUBLIC_VALUE_FIELD: FieldKey = FieldKey::new("demo_public_value");
const DEMO_PUBLIC_MASKED_FIELD: FieldKey = FieldKey::new("demo_public_masked");
const DEMO_PUBLIC_OTHER_FIELD: FieldKey = FieldKey::new("demo_public_other");
const DEMO_PUBLIC_GROUP_VALUE_FIELD: FieldKey = FieldKey::new("demo_public_group_value");
const DEMO_PUBLIC_SETTINGS_FIELD: FieldKey = FieldKey::new("demo_public_settings");
const DEMO_PUBLIC_VALUE_FACT: FactKey<Option<String>> = FactKey::new("demo_public_test.value");
const DEMO_PUBLIC_MASKED_FACT: FactKey<Option<String>> = FactKey::new("demo_public_test.masked");
const DEMO_PUBLIC_OTHER_FACT: FactKey<Option<String>> = FactKey::new("demo_public_test.other");
const DEMO_PUBLIC_GROUP_VALUE_FACT: FactKey<Option<String>> =
    FactKey::new("demo_public_test.group_value");
const DEMO_PUBLIC_SETTINGS_FACT: FactKey<Option<String>> =
    FactKey::new("demo_public_test.settings");
const DEMO_PUBLIC_VALUE_KEY: PresentationKey =
    PresentationKey::new("demo_public.value", FieldPath::new(&["demo", "value"]));
const DEMO_PUBLIC_MASKED_KEY: PresentationKey =
    PresentationKey::new("demo_public.masked", FieldPath::new(&["demo", "masked"]));
const DEMO_PUBLIC_OTHER_KEY: PresentationKey =
    PresentationKey::new("demo_public.other", FieldPath::new(&["demo", "other"]));
const DEMO_PUBLIC_GROUP_VALUE_KEY: PresentationKey = PresentationKey::new(
    "demo_public.group_value",
    FieldPath::new(&["demo", "group", "value"]),
);
const DEMO_PUBLIC_SETTINGS_KEY: PresentationKey =
    PresentationKey::new("demo_public.settings", FieldPath::new(&["demo", "settings"]));

fn demo_public_fact(
    _candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<String>> {
    Ok(None)
}

fn demo_public_field(
    key: FieldKey,
    path: FieldPath,
    fact: &FactKey<Option<String>>,
) -> FieldDeclaration {
    FieldDeclaration::new(
        key,
        path,
        fact.id(),
        None,
        FieldAbsent::Optional,
        FieldNull::TreatAsAbsent,
        ApplyTiming::Immediate,
        None,
        DisclosurePolicy::OwnerSafeProjection,
        PersistenceSensitivity::Ordinary,
    )
}

fn demo_public_presentation(
    key: PresentationKey,
    description: &'static str,
    field: FieldKey,
    fact: &FactKey<Option<String>>,
) -> PresentationDeclaration {
    PresentationDeclaration::new(key, description, [fact.id()], [field])
}

struct DemoPublicOwner;

#[async_trait]
impl Extension for DemoPublicOwner {
    fn name(&self) -> &str {
        "demo_public_test_owner"
    }

    fn after(&self) -> &[&str] {
        &["config_loader"]
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.require_service::<BindingRegistry>()?;
        let owner = registry.register_owner(OwnerDeclaration::new(
            "demo_public_test_owner",
            "demo",
            "demo_public_test_owner.validate",
            SectionAbsent::Defaults,
            SectionNull::TreatAsAbsent,
            PartialSection::FillFieldDefaults,
            UnknownFields::Ignore,
            vec![
                demo_public_field(
                    DEMO_PUBLIC_VALUE_FIELD,
                    FieldPath::new(&["demo", "value"]),
                    &DEMO_PUBLIC_VALUE_FACT,
                ),
                demo_public_field(
                    DEMO_PUBLIC_MASKED_FIELD,
                    FieldPath::new(&["demo", "masked"]),
                    &DEMO_PUBLIC_MASKED_FACT,
                ),
                demo_public_field(
                    DEMO_PUBLIC_OTHER_FIELD,
                    FieldPath::new(&["demo", "other"]),
                    &DEMO_PUBLIC_OTHER_FACT,
                ),
                demo_public_field(
                    DEMO_PUBLIC_GROUP_VALUE_FIELD,
                    FieldPath::new(&["demo", "group", "value"]),
                    &DEMO_PUBLIC_GROUP_VALUE_FACT,
                ),
                demo_public_field(
                    DEMO_PUBLIC_SETTINGS_FIELD,
                    FieldPath::new(&["demo", "settings"]),
                    &DEMO_PUBLIC_SETTINGS_FACT,
                ),
            ],
        ));
        for (fact, field) in [
            (DEMO_PUBLIC_VALUE_FACT, DEMO_PUBLIC_VALUE_FIELD),
            (DEMO_PUBLIC_MASKED_FACT, DEMO_PUBLIC_MASKED_FIELD),
            (DEMO_PUBLIC_OTHER_FACT, DEMO_PUBLIC_OTHER_FIELD),
            (DEMO_PUBLIC_GROUP_VALUE_FACT, DEMO_PUBLIC_GROUP_VALUE_FIELD),
            (DEMO_PUBLIC_SETTINGS_FACT, DEMO_PUBLIC_SETTINGS_FIELD),
        ] {
            owner.register_fact(FactDeclaration::new(
                fact,
                ConfigResolutionContext::new(None),
                [field],
                [],
                demo_public_fact,
            ))?;
        }
        owner.register_presentation(demo_public_presentation(
            DEMO_PUBLIC_VALUE_KEY,
            "inspect the public demo value",
            DEMO_PUBLIC_VALUE_FIELD,
            &DEMO_PUBLIC_VALUE_FACT,
        ))?;
        owner.register_presentation(demo_public_presentation(
            DEMO_PUBLIC_MASKED_KEY,
            "inspect the public demo masked value",
            DEMO_PUBLIC_MASKED_FIELD,
            &DEMO_PUBLIC_MASKED_FACT,
        ))?;
        owner.register_presentation(demo_public_presentation(
            DEMO_PUBLIC_OTHER_KEY,
            "inspect the public demo other value",
            DEMO_PUBLIC_OTHER_FIELD,
            &DEMO_PUBLIC_OTHER_FACT,
        ))?;
        owner.register_presentation(demo_public_presentation(
            DEMO_PUBLIC_GROUP_VALUE_KEY,
            "inspect the public demo group value",
            DEMO_PUBLIC_GROUP_VALUE_FIELD,
            &DEMO_PUBLIC_GROUP_VALUE_FACT,
        ))?;
        owner.register_presentation(demo_public_presentation(
            DEMO_PUBLIC_SETTINGS_KEY,
            "inspect the public demo settings value",
            DEMO_PUBLIC_SETTINGS_FIELD,
            &DEMO_PUBLIC_SETTINGS_FACT,
        ))?;
        Ok(())
    }
}

#[derive(Default)]
struct EditorScenarioControl {
    presentation_dispatches: AtomicUsize,
    short_circuit_after_later: AtomicBool,
}
#[derive(Clone)]
struct MapEnvironment(Arc<Mutex<BTreeMap<String, String>>>);

impl MapEnvironment {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(BTreeMap::new())))
    }

    fn with(self, key: &str, value: impl Into<String>) -> Self {
        self.set(key, value);
        self
    }

    fn set(&self, key: &str, value: impl Into<String>) {
        let _ = self
            .0
            .lock()
            .expect("test environment map lock")
            .insert(key.to_string(), value.into());
    }

    fn remove(&self, key: &str) {
        let _ = self
            .0
            .lock()
            .expect("test environment map lock")
            .remove(key);
    }
}

impl Environment for MapEnvironment {
    fn get(&self, key: &str) -> Option<String> {
        self.0
            .lock()
            .expect("test environment map lock")
            .get(key)
            .cloned()
    }

    fn prefixed(&self, prefix: &str) -> Vec<(String, String)> {
        self.0
            .lock()
            .expect("test environment map lock")
            .iter()
            .filter(|(name, _)| name.starts_with(prefix))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect()
    }
}

struct Harness {
    extension: Arc<ConfigLoaderExtension>,
    scope: Scope,
    signal: Option<mpsc::UnboundedSender<()>>,
    _public_owner: Option<Arc<dyn Extension>>,
}

fn editor(harness: &Harness) -> Arc<dyn ConfigEditor> {
    harness
        .scope
        .require_service::<dyn ConfigEditor>()
        .expect("root ConfigEditor service registered")
}

fn source_authority_for(extension: &ConfigLoaderExtension) -> rcode_core::ConfigSourceAuthority {
    extension
        .core
        .source_authority()
        .expect("loader source authority is bound")
}

fn harness_source_authority(harness: &Harness) -> rcode_core::ConfigSourceAuthority {
    source_authority_for(&*harness.extension)
}

async fn editor_set(
    harness: &Harness,
    path: &str,
    raw_toml_value: &str,
) -> Result<rcode_config_contract::EditOutcome, EditorError> {
    editor(harness)
        .set(
            path.to_string(),
            raw_toml_value.to_string(),
            OperationSource::Internal,
        )
        .await
        .outcome
}

async fn editor_unset(
    harness: &Harness,
    path: &str,
) -> Result<rcode_config_contract::EditOutcome, EditorError> {
    editor(harness)
        .unset(path.to_string(), OperationSource::Internal)
        .await
        .outcome
}

async fn editor_save(
    harness: &Harness,
    confirmation: Option<SaveConfirmation>,
) -> Result<SaveOutcome, EditorError> {
    editor(harness)
        .save(confirmation, OperationSource::Internal)
        .await
        .outcome
}
fn assert_editor_error<T>(
    result: Result<T, EditorError>,
    expected: EditorError,
) {
    match result {
        Err(error) => assert_eq!(error, expected),
        Ok(_) => panic!("expected editor error {expected:?}"),
    }
}

fn assert_edit_outcome(
    result: Result<rcode_config_contract::EditOutcome, EditorError>,
    expected_status: ConfigReloadStatus,
    expected_version: u64,
) {
    let outcome = result.expect("editor operation succeeds");
    assert_eq!(outcome.reload.status, expected_status);
    assert_eq!(outcome.reload.version, expected_version);
    assert!(outcome.reload.pending_paths.is_empty());
}


fn assert_saved(outcome: SaveOutcome, entry_count: usize, saved_but_masked: usize) {
    match outcome {
        SaveOutcome::Saved {
            entry_count: actual_entries,
            saved_but_masked: actual_masked,
        } => {
            assert_eq!(actual_entries, entry_count);
            assert_eq!(actual_masked, saved_but_masked);
        }
        _ => panic!("save must publish the retained all-entry plan"),
    }
}

fn assert_no_save_entries(outcome: SaveOutcome) {
    assert!(matches!(outcome, SaveOutcome::NoEntries));
}




async fn init_harness(
    environment: MapEnvironment,
    preset: Value,
    with_signals: bool,
) -> Harness {
    init_harness_full(environment, preset, None, None, with_signals).await
}

async fn init_harness_with_defaults(
    environment: MapEnvironment,
    preset: Value,
    defaults: Value,
    with_signals: bool,
) -> Harness {
    init_harness_full(environment, preset, Some(defaults), None, with_signals).await
}

async fn init_harness_with_public_demo_fields(
    environment: MapEnvironment,
    preset: Value,
) -> Harness {
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(LoaderCore::for_test(Arc::new(environment), None)),
    });
    let public_owner: Arc<dyn Extension> = Arc::new(DemoPublicOwner);
    let engine = engine_with_config_loader_extensions(
        Arc::clone(&extension),
        preset,
        Some(Arc::clone(&public_owner)),
    );
    let scope = engine.root_scope();
    engine.init().await.expect("config loader init");
    Harness {
        extension,
        scope,
        signal: None,
        _public_owner: Some(public_owner),
    }
}

fn engine_with_config_loader_extensions(
    extension: Arc<ConfigLoaderExtension>,
    initial: Value,
    additional: Option<Arc<dyn Extension>>,
) -> Engine {
    let loader: Arc<dyn Extension> = extension;
    let builder = EngineBuilder::new()
        .with_config_source_coordinator("config_loader")
        .with_initial_config(document(initial))
        .register_arc(loader)
        .expect("register config loader extension");
    let builder = if let Some(additional) = additional {
        builder
            .register_arc(additional)
            .expect("register additional test extension")
    } else {
        builder
    };
    builder.build().expect("build config loader test engine")
}

struct PanicObserverExtension {
    name: &'static str,
    observer_id: &'static str,
    panic_message: &'static str,
}

#[async_trait]
impl Extension for PanicObserverExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn after(&self) -> &[&str] {
        &["config_loader"]
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let panic_message = self.panic_message;
        scope
            .config_store()
            .register_observer(self.observer_id, move |_, _| panic!("{}", panic_message))
    }
}

async fn init_harness_full(
    environment: MapEnvironment,
    preset: Value,
    defaults: Option<Value>,
    default_file: Option<PathBuf>,
    with_signals: bool,
) -> Harness {
    init_harness_full_with_data_root(
        environment,
        preset,
        defaults,
        default_file,
        None,
        with_signals,
    )
    .await
}

async fn init_harness_full_with_data_root(
    environment: MapEnvironment,
    preset: Value,
    defaults: Option<Value>,
    default_file: Option<PathBuf>,
    data_root: Option<DataRoot>,
    with_signals: bool,
) -> Harness {
    let (signal, receiver) = if with_signals {
        let (sender, receiver) = mpsc::unbounded_channel();
        (Some(sender), Some(receiver))
    } else {
        (None, None)
    };
    let mut core = LoaderCore::for_test(Arc::new(environment), receiver);
    core.default_config_file = default_file;
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(core),
    });
    let engine = engine_with_config_loader_extensions(Arc::clone(&extension), preset, None);
    let scope = engine.root_scope();
    if let Some(defaults) = defaults {
        scope
            .register_service::<PresetDefaults>(Arc::new(PresetDefaults::new(document(defaults))))
            .expect("register PresetDefaults");
    }
    if let Some(data_root) = data_root {
        scope
            .register_service::<DataRoot>(Arc::new(data_root))
            .expect("register DataRoot");
    }
    engine.init().await.expect("config loader init");
    Harness {
        extension,
        scope,
        signal,
        _public_owner: None,
    }
}

struct ConflictingOverrideSource {
    name: &'static str,
    value: &'static str,
}

#[async_trait]
impl Extension for ConflictingOverrideSource {
    fn name(&self) -> &str {
        self.name
    }

    fn after(&self) -> &[&str] {
        &["config_loader"]
    }

    async fn prepare_sources(&self, context: &mut SourceContext<'_>) -> CoreResult<()> {
        ConfigOverrides::stage(
            context,
            vec![OverrideOp::Set(
                ConfigPath::new(["demo", "conflict"]).expect("valid test override path"),
                Value::String(self.value.to_string()),
            )],
        );
        Ok(())
    }
}

fn engine_with_conflicting_override_sources(
    extension: Arc<ConfigLoaderExtension>,
    initial: Value,
) -> Engine {
    let loader: Arc<dyn Extension> = extension;
    let left: Arc<dyn Extension> = Arc::new(ConflictingOverrideSource {
        name: "conflict_owner_left",
        value: "left-private-value",
    });
    let right: Arc<dyn Extension> = Arc::new(ConflictingOverrideSource {
        name: "conflict_owner_right",
        value: "right-private-value",
    });
    EngineBuilder::new()
        .with_config_source_coordinator("config_loader")
        .with_initial_config(document(initial))
        .register_arc(loader)
        .expect("register config loader extension")
        .register_arc(left)
        .expect("register left conflict source")
        .register_arc(right)
        .expect("register right conflict source")
        .build()
        .expect("build conflicting override source engine")
}

async fn init_harness_with_conflicting_override_sources(
    environment: MapEnvironment,
    preset: Value,
) -> Harness {
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(LoaderCore::for_test(Arc::new(environment), None)),
    });
    let engine = engine_with_conflicting_override_sources(Arc::clone(&extension), preset);
    let scope = engine.root_scope();
    engine
        .init()
        .await
        .expect("initialize conflicting override source engine");
    Harness {
        extension,
        scope,
        signal: None,
        _public_owner: None,
    }
}

struct EditorScenarioOwner;

#[async_trait]
impl Extension for EditorScenarioOwner {
    fn name(&self) -> &str {
        "editor_scenario_owner"
    }

    fn after(&self) -> &[&str] {
        &["config_loader"]
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.require_service::<BindingRegistry>()?;
        let control = scope.require_service::<EditorScenarioControl>()?;
        let owner = registry.register_owner(OwnerDeclaration::new(
            "editor_scenario_owner",
            "demo",
            "editor_scenario_owner.validate",
            SectionAbsent::Defaults,
            SectionNull::TreatAsAbsent,
            PartialSection::FillFieldDefaults,
            UnknownFields::Ignore,
            vec![
                FieldDeclaration::new(
                    EDITOR_TEST_VALUE_FIELD,
                    FieldPath::new(&["demo", "value"]),
                    EDITOR_TEST_VALUE_FACT.id(),
                    None,
                    FieldAbsent::Optional,
                    FieldNull::TreatAsAbsent,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
                FieldDeclaration::new(
                    EDITOR_TEST_LATER_FIELD,
                    FieldPath::new(&["demo", "later"]),
                    EDITOR_TEST_LATER_FACT.id(),
                    None,
                    FieldAbsent::Optional,
                    FieldNull::TreatAsAbsent,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
                FieldDeclaration::new(
                    EDITOR_TEST_NESTED_ORDINARY_FIELD,
                    FieldPath::new(&["demo", "nested", "ordinary"]),
                    EDITOR_TEST_NESTED_ORDINARY_FACT.id(),
                    None,
                    FieldAbsent::Optional,
                    FieldNull::TreatAsAbsent,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::Withhold,
                    PersistenceSensitivity::Ordinary,
                ),
                FieldDeclaration::new(
                    EDITOR_TEST_NESTED_SENSITIVE_FIELD,
                    FieldPath::new(&["demo", "nested", "sensitive"]),
                    EDITOR_TEST_NESTED_SENSITIVE_FACT.id(),
                    None,
                    FieldAbsent::Optional,
                    FieldNull::TreatAsAbsent,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::Withhold,
                    PersistenceSensitivity::Sensitive,
                ),
            ],
        ));
        owner.register_fact(FactDeclaration::new(
            EDITOR_TEST_VALUE_FACT,
            ConfigResolutionContext::new(None),
            [EDITOR_TEST_VALUE_FIELD],
            [],
            editor_test_value,
        ))?;
        owner.register_fact(FactDeclaration::new(
            EDITOR_TEST_LATER_FACT,
            ConfigResolutionContext::new(None),
            [EDITOR_TEST_LATER_FIELD],
            [],
            editor_test_later,
        ))?;
        owner.register_fact(FactDeclaration::new(
            EDITOR_TEST_NESTED_ORDINARY_FACT,
            ConfigResolutionContext::new(None),
            [EDITOR_TEST_NESTED_ORDINARY_FIELD],
            [],
            editor_test_nested_ordinary,
        ))?;
        owner.register_fact(FactDeclaration::new(
            EDITOR_TEST_NESTED_SENSITIVE_FACT,
            ConfigResolutionContext::new(None),
            [EDITOR_TEST_NESTED_SENSITIVE_FIELD],
            [],
            editor_test_nested_sensitive,
        ))?;
        owner.register_presentation(PresentationDeclaration::new(
            EDITOR_TEST_VALUE_KEY,
            "inspect the demo value",
            [EDITOR_TEST_VALUE_FACT.id()],
            [EDITOR_TEST_VALUE_FIELD],
        ))?;
        owner.register_presentation(PresentationDeclaration::new(
            EDITOR_TEST_LATER_KEY,
            "inspect the later demo value",
            [EDITOR_TEST_LATER_FACT.id()],
            [EDITOR_TEST_LATER_FIELD],
        ))?;
        let owner = Arc::new(owner);
        scope.hooks().register(
            &CONFIG_CONTRACT_PRESENTATION,
            10,
            move |_scope, batch: &mut PresentationBatch| {
                let owner = Arc::clone(&owner);
                let control = Arc::clone(&control);
                Box::pin(async move {
                    control
                        .presentation_dispatches
                        .fetch_add(1, Ordering::SeqCst);
                    let saw_later_key = AtomicBool::new(false);
                    batch.for_owner(
                        &owner,
                        |payload: &mut ConfigPresentationPayload| {
                            if payload.request().metadata.key().name()
                                == EDITOR_TEST_LATER_KEY.name()
                            {
                                saw_later_key.store(true, Ordering::SeqCst);
                            }
                            editor_test_project(&owner, payload)
                        },
                    )?;
                    if control.short_circuit_after_later.load(Ordering::SeqCst)
                        && saw_later_key.load(Ordering::SeqCst)
                    {
                        return Ok(HookOutcome::ShortCircuit);
                    }
                    Ok(HookOutcome::Continue)
                })
            },
        )?;
        Ok(())
    }
}

fn editor_test_string(
    candidate: &Candidate<'_>,
    field: &FieldKey,
) -> CoreResult<Option<String>> {
    candidate.with_raw_field(field, |document, path| {
        let mut current: Option<&Value> = None;
        for segment in path.segments() {
            current = match current {
                Some(parent) => parent.as_object().and_then(|object| object.get(*segment)),
                None => document.get(*segment),
            };
        }
        match current {
            None => Ok(None),
            Some(Value::String(value)) => Ok(Some(value.clone())),
            Some(_) => Err(CoreError::Config(
                "test owner field must contain a string".to_string(),
            )),
        }
    })
}

fn editor_test_value(
    candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<String>> {
    editor_test_string(candidate, &EDITOR_TEST_VALUE_FIELD)
}

fn editor_test_later(
    candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<String>> {
    editor_test_string(candidate, &EDITOR_TEST_LATER_FIELD)
}

fn editor_test_nested_ordinary(
    candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<String>> {
    editor_test_string(candidate, &EDITOR_TEST_NESTED_ORDINARY_FIELD)
}

fn editor_test_nested_sensitive(
    candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<String>> {
    editor_test_string(candidate, &EDITOR_TEST_NESTED_SENSITIVE_FIELD)
}

fn editor_test_project(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
) -> CoreResult<()> {
    let (key, fact, field_key) = match payload.request().metadata.key().name() {
        name if name == EDITOR_TEST_VALUE_KEY.name() => (
            &EDITOR_TEST_VALUE_KEY,
            &EDITOR_TEST_VALUE_FACT,
            &EDITOR_TEST_VALUE_FIELD,
        ),
        name if name == EDITOR_TEST_LATER_KEY.name() => (
            &EDITOR_TEST_LATER_KEY,
            &EDITOR_TEST_LATER_FACT,
            &EDITOR_TEST_LATER_FIELD,
        ),
        _ => return Ok(()),
    };
    let Some(value) = payload.evaluation(owner, key, fact)? else {
        return Ok(());
    };
    let Some(value) = value.as_ref() else {
        return Ok(());
    };
    let field = payload
        .request()
        .metadata
        .field_closure()
        .iter()
        .find(|field| field.key() == field_key)
        .expect("test presentation metadata declares its projected field");
    let source = payload.evidence().source(field);
    payload.push(
        owner,
        PresentationRow::new(
            *key,
            Disclosure::Withheld,
            Disclosure::Known(SafeDisplayValue::string(value.clone())),
            Disclosure::Known(ApplyTiming::Immediate),
            source,
        ),
    )?;
    Ok(())
}

fn engine_with_editor_scenario_owner(
    extension: Arc<ConfigLoaderExtension>,
    initial: Value,
) -> Engine {
    let loader: Arc<dyn Extension> = extension;
    let scenario_owner: Arc<dyn Extension> = Arc::new(EditorScenarioOwner);
    let engine = EngineBuilder::new()
        .with_config_source_coordinator("config_loader")
        .with_initial_config(document(initial))
        .register_arc(loader)
        .expect("register config loader extension")
        .register_arc(scenario_owner)
        .expect("register editor scenario owner")
        .build()
        .expect("build editor scenario engine");
    engine
        .root_scope()
        .register_service::<EditorScenarioControl>(Arc::new(EditorScenarioControl::default()))
        .expect("register editor scenario control");
    engine
}

async fn init_harness_with_editor_scenario_owner(
    environment: MapEnvironment,
    preset: Value,
    command_runner: Arc<dyn CommandRunner>,
    default_file: Option<PathBuf>,
) -> Harness {
    let mut core =
        LoaderCore::for_test_with_runner(Arc::new(environment), None, command_runner);
    core.default_config_file = default_file;
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(core),
    });
    let engine = engine_with_editor_scenario_owner(Arc::clone(&extension), preset);
    let scope = engine.root_scope();
    engine.init().await.expect("initialize editor scenario engine");
    Harness {
        extension,
        scope,
        signal: None,
        _public_owner: None,
    }
}

async fn try_init(environment: MapEnvironment, preset: Value) -> CoreResult<()> {
    try_init_full(environment, preset, None).await
}

async fn try_init_full(
    environment: MapEnvironment,
    preset: Value,
    defaults: Option<Value>,
) -> CoreResult<()> {
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(LoaderCore::for_test(Arc::new(environment), None)),
    });
    let engine = engine_with_config_loader_extensions(Arc::clone(&extension), preset, None);
    let scope = engine.root_scope();
    if let Some(defaults) = defaults {
        scope
            .register_service::<PresetDefaults>(Arc::new(PresetDefaults::new(document(defaults))))
            .expect("register PresetDefaults");
    }
    engine.init().await
}

async fn start_run(harness: &Harness) -> JoinHandle<CoreResult<()>> {
    let extension = Arc::clone(&harness.extension);
    let scope = harness.scope.clone();
    let task = tokio::spawn(async move { extension.run(scope).await });
    tokio::time::timeout(
        Duration::from_secs(5),
        harness.extension.core.run_ready.notified(),
    )
    .await
    .expect("run loop reaches its select loop");
    task
}

async fn stop_run(harness: &Harness, task: JoinHandle<CoreResult<()>>) {
    // These standalone harnesses have no `Engine` to drive graceful drain,
    // so finish the run task through forced work cancellation.
    harness.scope.request_forced_shutdown();
    let result = tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("run loop exits after cancellation")
        .expect("run task does not panic");
    result.expect("run loop returns Ok on cancellation");
    harness
        .extension
        .shutdown(&harness.scope)
        .await
        .expect("shutdown drops watcher handles");
}

fn has_watcher(harness: &Harness) -> bool {
    super::lock(&harness.extension.core.state).watcher.is_some()
}

fn active_path(harness: &Harness) -> Option<PathBuf> {
    super::lock(&harness.extension.core.state).path.clone()
}

async fn wait_for_watcher(harness: &Harness, expected: bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while has_watcher(harness) != expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("watcher state did not settle");
}

async fn wait_for_debounce(harness: &Harness) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !harness
            .extension
            .core
            .debounce_scheduled
            .load(Ordering::SeqCst)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("debounce was not scheduled");
}

fn demo_value(harness: &Harness) -> Option<String> {
    scope_demo_value(&harness.scope)
}

/// Consumes coalesced reload notifications until the committed snapshot shows `expected`.
///
/// Extra reloads caused by a burst of native events are tolerated; the returned tuple is the
/// snapshot version that first exposed the expected value and the number of reloads observed.
async fn wait_for_demo_value(
    harness: &Harness,
    receiver: &mut EventReceiver<ConfigReloadedEvent>,
    expected: &str,
) -> (u64, usize) {
    let mut observed = 0;
    loop {
        let event = recv_event(receiver).await;
        observed += 1;
        if demo_value(harness).as_deref() == Some(expected) {
            return (event.payload.new_version, observed);
        }
    }
}

fn document(value: Value) -> ConfigDocument {
    value
        .as_object()
        .cloned()
        .expect("test preset must be a JSON object")
}

fn write_file(path: &Path, contents: &str) {
    std::fs::write(path, contents).expect("write configuration fixture");
}

fn path_string(path: &Path) -> String {
    path.to_str().expect("UTF-8 temporary path").to_string()
}

fn default_config_path(home: &Path) -> PathBuf {
    home.join(".rcode")
        .join(super::DEFAULT_CONFIG_SUBDIR)
        .join(super::DEFAULT_CONFIG_FILE)
}

fn default_config_path_in_root(root: &Path) -> PathBuf {
    root.join(super::DEFAULT_CONFIG_SUBDIR)
        .join(super::DEFAULT_CONFIG_FILE)
}

fn test_extension(
    environment: MapEnvironment,
    signals: Option<mpsc::UnboundedReceiver<()>>,
) -> Arc<ConfigLoaderExtension> {
    Arc::new(ConfigLoaderExtension {
        core: Arc::new(LoaderCore::for_test(Arc::new(environment), signals)),
    })
}

fn scope_demo_value(scope: &Scope) -> Option<String> {
    scope
        .config()
        .raw_section("demo")
        .and_then(|section| section.get("value"))
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// Isolated `Engine` composition for the graceful-drain tests (`EXT-INV-06`, `CTR-INV-08`).
fn engine_with(extension: Arc<ConfigLoaderExtension>, initial: Value) -> Engine {
    let extension: Arc<dyn Extension> = extension;
    EngineBuilder::new()
        .with_config_source_coordinator("config_loader")
        .with_initial_config(document(initial))
        .register_arc(extension)
        .expect("register config loader extension")
        .build()
        .expect("build isolated engine")
}

/// Gate used by the quiescence tests to hold one admitted reload inside validation.
#[derive(Default)]
struct ReloadGate {
    entered: Notify,
    release: Notify,
}

async fn recv_event<T: Send + Sync + 'static>(
    receiver: &mut EventReceiver<T>,
) -> EventEnvelope<T> {
    tokio::time::timeout(Duration::from_secs(20), receiver.recv())
        .await
        .expect("timed out waiting for configuration event")
        .expect("configuration event stream closed")
}

#[derive(Default)]
struct ReloadTerminalProbe(Mutex<Vec<ReloadTerminalEvent>>);

impl ReloadTerminalObserver for ReloadTerminalProbe {
    fn deliver_reserved(&self, event: ReloadTerminalEvent) {
        self.0
            .lock()
            .expect("reload terminal probe lock")
            .push(event);
    }
}

fn next_operation_id() -> OperationId {
    OperationIdIssuer::new()
        .issue()
        .expect("issue test operation ID")
}

fn reload_terminal_events(probe: &ReloadTerminalProbe) -> Vec<ReloadTerminalEvent> {
    super::lock(&probe.0).clone()
}


fn reject_poison<'a>(
    _scope: &'a Scope,
    payload: &'a mut ConfigValidationPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let poison = payload
            .candidate
            .raw_section("demo")
            .and_then(|section| section.get("poison"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if poison {
            payload.rejection_reason = Some(ConfigDiagnostic::new(
                "test_validator",
                "poison",
                "rejected",
                "remove or change the rejected configuration value",
            ));
            Ok(HookOutcome::ShortCircuit)
        } else {
            Ok(HookOutcome::Continue)
        }
    })
}

#[derive(Deserialize)]
struct DemoSection {
    value: String,
    enabled: bool,
    from_toml: bool,
    from_preset: i64,
}

#[test]
fn factory_exposes_expected_identity_and_ordering() {
    let extension = super::create_extension().expect("config loader factory");
    assert_eq!(extension.name(), "config_loader");
    assert!(extension.depends_on().is_empty());
    assert!(
        extension.after().is_empty(),
        "loader initializes earliest so downstream extensions read loaded sections"
    );
}

#[tokio::test]
async fn startup_merges_layers_and_excludes_plaintext_secrets() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(
        &config_path,
        r#"
[demo]
value = "from-toml"
from_toml = true

[demo.nested]
keep = "toml-keep"
replaced = "toml"
"#,
    );
    // RCODE_CONFIG must win over this configured path, which deliberately does not exist.
    let unused_preset_path = directory.path().join("preset-config.toml");
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__VALUE", "from-env")
        .with("RCODE__DEMO__ENABLED", "true")
        .with("RCODE__DEMO__NESTED__LIMIT", "7")
        .with("RCODE__DEMO__NESTED__REPLACED", "\"from-env\"")
        .with("RCODE__DEMO__LIST", "[1,2,3]")
        .with("OPENAI_API_KEY", "sk-live-secret")
        .with("ANTHROPIC_API_KEY", "sk-ant-secret");
    let preset = json!({
        "demo": {
            "value": "from-preset",
            "from_preset": 1,
            "nested": { "replaced": "preset", "preset_keep": true }
        },
        "config_loader": {
            "path": path_string(&unused_preset_path),
            "watch_enabled": false,
            "debounce_ms": 20,
            "env_prefix": "RCODE__"
        }
    });

    let harness = init_harness(environment, preset, false).await;
    let snapshot = harness.scope.config();
    assert_eq!(snapshot.version(), 1, "startup must not spuriously reload");

    let document = snapshot.document();
    let demo = document
        .get("demo")
        .and_then(Value::as_object)
        .expect("demo namespace");
    assert_eq!(
        demo.get("value").and_then(Value::as_str),
        Some("from-env"),
        "environment overrides preset and TOML"
    );
    assert_eq!(
        demo.get("from_preset").and_then(Value::as_i64),
        Some(1),
        "preset overrides TOML while retaining TOML-only keys"
    );
    assert_eq!(demo.get("from_toml").and_then(Value::as_bool), Some(true));
    assert_eq!(demo.get("enabled").and_then(Value::as_bool), Some(true));
    assert_eq!(demo.get("list"), Some(&json!([1, 2, 3])));

    let nested = demo
        .get("nested")
        .and_then(Value::as_object)
        .expect("nested environment namespace");
    assert_eq!(
        nested.get("replaced").and_then(Value::as_str),
        Some("from-env")
    );
    assert_eq!(
        nested.get("keep").and_then(Value::as_str),
        Some("toml-keep")
    );
    assert_eq!(
        nested.get("preset_keep").and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(nested.get("limit").and_then(Value::as_i64), Some(7));

    // Arbitrary user namespaces remain readable through the schema-agnostic snapshot.
    let typed: DemoSection = snapshot
        .section("demo")
        .expect("deserialize user namespace")
        .expect("demo namespace present");
    assert_eq!(typed.value, "from-env");
    assert!(typed.enabled);
    assert!(typed.from_toml);
    assert_eq!(typed.from_preset, 1);

    // CFG-EXC-04 / CTR-INV-06: plaintext provider secrets never enter the snapshot.
    assert!(!document.contains_key("OPENAI_API_KEY"));
    assert!(!document.contains_key("ANTHROPIC_API_KEY"));
    let serialized = serde_json::to_string(document).expect("serialize configuration snapshot");
    assert!(!serialized.contains("sk-live-secret"));
    assert!(!serialized.contains("sk-ant-secret"));
}

#[tokio::test]
async fn configured_path_and_custom_environment_prefix_are_used() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("custom.toml");
    write_file(
        &config_path,
        "[config_loader]\nenv_prefix = \"MYAPP__\"\n\n[demo]\nfrom_file = true\n",
    );
    let environment = MapEnvironment::new()
        .with("MYAPP__DEMO__VALUE", "from-custom-prefix")
        .with("RCODE__DEMO__VALUE", "ignored-prefix")
        // Variables outside the configured prefix are not overrides, protected fields included.
        .with("RCODE__CONFIG_LOADER__ENV_PREFIX", "IGNORED__")
        .with("OPENAI_API_KEY", "sk-not-configuration");
    let preset = json!({
        "config_loader": {
            "path": path_string(&config_path),
            "watch_enabled": false,
            "debounce_ms": 20
        }
    });

    let harness = init_harness(environment, preset, false).await;
    let demo = harness
        .scope
        .config()
        .raw_section("demo")
        .and_then(Value::as_object)
        .cloned()
        .expect("demo namespace");
    assert_eq!(
        demo.get("value").and_then(Value::as_str),
        Some("from-custom-prefix")
    );
    assert_eq!(demo.get("from_file").and_then(Value::as_bool), Some(true));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.env_prefix, "MYAPP__");
    let inspection = editor(&harness)
        .inspect(Some("config_loader.env_prefix".to_string()))
        .await
        .expect("public env_prefix inspection");
    assert_eq!(inspection.rows.len(), 1);
    let row = &inspection.rows[0];
    assert_eq!(row.key.name(), "config_loader.env_prefix");
    assert_eq!(
        row.default,
        Disclosure::Known(Some(SafeDisplayValue::string("RCODE__")))
    );
    assert_eq!(
        row.effective,
        Disclosure::Known(SafeDisplayValue::string("MYAPP__"))
    );
    assert_eq!(
        row.apply,
        Disclosure::Known(ApplyTiming::OwnerDefined("next loader source build"))
    );
    assert_eq!(row.pending, Disclosure::Known(None));
    assert!(matches!(&row.source, Disclosure::Known(_)));
}

#[tokio::test]
async fn empty_environment_prefix_disables_merging_and_excludes_secrets() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nfrom_file = true\n");
    let environment = MapEnvironment::new()
        .with("RCODE__DEMO__VALUE", "must-not-merge")
        // Even a would-be protected-field override is ignored when env merging is disabled.
        .with("RCODE__CONFIG_LOADER__ENV_PREFIX", "OTHER__")
        .with("OPENAI_API_KEY", "sk-empty-prefix-secret");
    let preset = json!({
        "config_loader": {
            "path": path_string(&config_path),
            "watch_enabled": false,
            "debounce_ms": 20,
            "env_prefix": ""
        }
    });

    let harness = init_harness(environment, preset, false).await;
    let document = harness.scope.config().document().clone();
    let demo = document
        .get("demo")
        .and_then(Value::as_object)
        .expect("demo namespace");
    assert_eq!(demo.get("from_file").and_then(Value::as_bool), Some(true));
    assert!(
        demo.get("value").is_none(),
        "an empty prefix must disable env merging entirely"
    );
    let serialized = serde_json::to_string(&document).expect("serialize configuration snapshot");
    assert!(!serialized.contains("must-not-merge"));
    assert!(!serialized.contains("sk-empty-prefix-secret"));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert!(loader.env_prefix.is_empty());
    let inspection = editor(&harness)
        .inspect(Some("config_loader.env_prefix".to_string()))
        .await
        .expect("empty env_prefix inspection");
    assert_eq!(inspection.rows.len(), 1);
    let row = &inspection.rows[0];
    assert_eq!(
        row.default,
        Disclosure::Known(Some(SafeDisplayValue::string("RCODE__")))
    );
    assert_eq!(
        row.effective,
        Disclosure::Known(SafeDisplayValue::string(""))
    );
    assert_eq!(row.pending, Disclosure::Known(None));
}

#[tokio::test]
async fn startup_rejects_environment_override_of_env_prefix() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"kept\"\n");
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__VALUE", "must-not-apply")
        .with("RCODE__CONFIG_LOADER__ENV_PREFIX", "OTHER__");
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });

    let error = try_init(environment, preset)
        .await
        .expect_err("environment overrides cannot choose their own prefix");
    match error {
        CoreError::Config(reason) => assert!(
            reason.contains("config_loader.env_prefix"),
            "unexpected rejection reason: {reason}"
        ),
        other => panic!("expected CoreError::Config, got {other:?}"),
    }
}

#[tokio::test]
async fn custom_environment_prefix_cannot_be_overridden_from_environment() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("custom.toml");
    write_file(&config_path, "[demo]\nvalue = \"kept\"\n");
    let environment = MapEnvironment::new()
        .with("MYAPP__CONFIG_LOADER__ENV_PREFIX", "OTHER__")
        .with("MYAPP__DEMO__VALUE", "must-not-apply");
    let preset = json!({
        "config_loader": {
            "path": path_string(&config_path),
            "watch_enabled": false,
            "debounce_ms": 20,
            "env_prefix": "MYAPP__"
        }
    });

    let error = try_init(environment, preset)
        .await
        .expect_err("custom-prefixed environment overrides cannot replace the prefix");
    match error {
        CoreError::Config(reason) => assert!(
            reason.contains("config_loader.env_prefix"),
            "unexpected rejection reason: {reason}"
        ),
        other => panic!("expected CoreError::Config, got {other:?}"),
    }
}

#[tokio::test]
async fn environment_override_repairs_lower_precedence_type_mismatch() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"kept\"\n");
    let environment = MapEnvironment::new()
        .with("RCODE__CONFIG_LOADER__DEBOUNCE_MS", "50");
    let preset = json!({
        "config_loader": {
            "path": path_string(&config_path),
            "watch_enabled": false,
            "debounce_ms": "not-a-number"
        }
    });

    let harness = init_harness(environment, preset, false).await;
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(
        loader.debounce_ms, 50,
        "environment overrides repair lower-precedence values"
    );
    assert!(!loader.watch_enabled);
    assert_eq!(demo_value(&harness).as_deref(), Some("kept"));
}

#[tokio::test]
async fn reload_service_returns_versions_and_reports_invalid_reloads() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"one\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });
    let harness = init_harness(environment, preset, false).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");

    write_file(&config_path, "[demo]\nvalue = \"two\"\n");
    let outcome = reloader.reload_now().await.expect("reload valid candidate");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.previous_version, 1);
    assert_eq!(event.payload.new_version, 2);
    assert!(event.payload.changed_sections.iter().any(|section| section == "demo"));
    assert_eq!(
        harness
            .scope
            .config()
            .raw_section("demo")
            .and_then(|section| section.get("value"))
            .and_then(Value::as_str),
        Some("two")
    );

    write_file(&config_path, "[demo\nvalue = ");
    let error = reloader
        .reload_now()
        .await
        .err()
        .expect("invalid TOML is rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, 2);
    assert_eq!(
        event.payload.reason,
        "config_loader.toml: fix the TOML syntax in the active configuration file"
    );
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(
        harness
            .scope
            .config()
            .raw_section("demo")
            .and_then(|section| section.get("value"))
            .and_then(Value::as_str),
        Some("two"),
        "failed candidate must preserve the active snapshot"
    );

    write_file(&config_path, "[demo]\nvalue = \"three\"\n");
    let outcome = reloader.reload_now().await.expect("recover after invalid file");
    assert_eq!(outcome.version, 3);
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.previous_version, 2);
    assert_eq!(event.payload.new_version, 3);

    std::fs::remove_file(&config_path).expect("remove the active configuration file");
    let error = reloader
        .reload_now()
        .await
        .err()
        .expect("unreadable configuration is rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, 3);
    assert_eq!(
        event.payload.reason,
        "config_loader.path: ensure the active configuration file exists and is readable, then retry the reload"
    );
    assert_eq!(harness.scope.config().version(), 3);
}

#[tokio::test]
async fn explicit_config_reloader_publishes_internal_success_and_failure_messages() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"before\"\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation.message");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");

    write_file(&config_path, "[demo]\nvalue = \"after\"\n");
    let outcome = reloader.reload_now().await.expect("manual reload applies");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.reload");
    assert_eq!(message.payload.operation_id, None);
    assert_eq!(message.payload.source, OperationSource::Internal);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert!(message.payload.content.contains("version 2"));
    assert!(!message.payload.content.contains("after"));
    let outcome = reloader
        .reload_now()
        .await
        .expect("unchanged manual reload succeeds");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.reload");
    assert_eq!(message.payload.source, OperationSource::Internal);
    assert_eq!(message.payload.status, ActivityStatus::NoOp);
    assert!(message.payload.content.contains("version 2"));

    write_file(&config_path, "[demo\nvalue = ");
    assert!(reloader.reload_now().await.is_err());
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.reload");
    assert_eq!(message.payload.operation_id, None);
    assert_eq!(message.payload.source, OperationSource::Internal);
    assert_eq!(message.payload.status, ActivityStatus::Failed);
    assert!(message.payload.content.contains(
        "config_loader.toml: fix the TOML syntax in the active configuration file"
    ));
    assert!(!message.payload.content.contains("invalid TOML"));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));
}

fn registered_operation_reloader(harness: &Harness) -> Arc<dyn OperationReloader> {
    harness
        .scope
        .require_service::<dyn OperationReloader>()
        .expect("OperationReloader service registered")
}

#[tokio::test]
async fn operation_reload_messages_are_safe_source_attributed_and_root_owned() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"same\"\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation.message");

    let source = OperationSource::cli(false);
    let operation_id = next_operation_id();
    let unchanged = registered_operation_reloader(&harness)
        .reload_operation(
            OperationContext::new(operation_id.clone()).with_source(source),
        )
        .await
        .expect("unchanged reload");
    assert_eq!(unchanged.outcome.status, ConfigReloadStatus::Unchanged);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.reload");
    assert_eq!(message.payload.operation_id, Some(operation_id));
    assert_eq!(message.payload.source, source);
    assert_eq!(message.payload.status, ActivityStatus::NoOp);
    assert!(message.payload.content.contains("version 1"));
    assert!(!message.payload.content.contains("demo.value"));
    assert!(!message.payload.content.contains("same"));

    let source = OperationSource::rpc();
    let outer = OperationContext::new(next_operation_id()).with_source(source);
    let nested = outer.nested();
    assert_eq!(nested.source(), source);
    registered_operation_reloader(&harness)
        .reload_operation(nested)
        .await
        .expect("nested reload");
    assert!(
        messages.drain_observer_snapshot().unwrap().is_empty(),
        "a nested reloader does not duplicate its outer owner's message"
    );
    assert!(outer.take_completion().is_some());

    write_file(&config_path, "[demo]\nvalue = \"changed\"\n");
    let source = OperationSource::rpc();
    let operation_id = next_operation_id();
    let applied = registered_operation_reloader(&harness)
        .reload_operation(
            OperationContext::new(operation_id.clone()).with_source(source),
        )
        .await
        .expect("changed reload");
    assert_eq!(applied.outcome.status, ConfigReloadStatus::Applied);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.operation_id, Some(operation_id));
    assert_eq!(message.payload.source, source);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert!(message.payload.content.contains("version 2"));
    assert!(!message.payload.content.contains("changed"));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));

    write_file(&config_path, "[demo\nvalue = ");
    let source = OperationSource::cli(true);
    let operation_id = next_operation_id();
    assert!(registered_operation_reloader(&harness)
        .reload_operation(
            OperationContext::new(operation_id.clone()).with_source(source),
        )
        .await
        .is_err());
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.operation_id, Some(operation_id));
    assert_eq!(message.payload.source, source);
    assert_eq!(message.payload.status, ActivityStatus::Failed);
    assert!(message.payload.content.contains(
        "config_loader.toml: fix the TOML syntax in the active configuration file"
    ));
    assert!(!message.payload.content.contains("invalid TOML"));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));
}

#[tokio::test]
async fn operation_reload_reports_unchanged_and_publishes_no_op_completion() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"same\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut activity = harness
        .scope
        .event_bus()
        .subscribe_observer(
            &rcode_protocol::topics::ACTIVITY_COMPLETED,
            ScopeFilter::All,
        )
        .expect("subscribe activity completion");
    let probe = Arc::new(ReloadTerminalProbe::default());
    let operation_id = next_operation_id();
    let result = registered_operation_reloader(&harness)
        .reload_operation(OperationContext::with_reload_terminal_observer(
            operation_id.clone(),
            probe.clone(),
        ))
        .await
        .expect("unchanged operation reload");

    assert_eq!(result.operation_id, operation_id);
    assert_eq!(result.outcome.status, ConfigReloadStatus::Unchanged);
    let terminal = reload_terminal_events(&probe);
    assert_eq!(terminal.len(), 1);
    assert_eq!(terminal[0].operation_id, result.operation_id);
    assert_eq!(terminal[0].status, ReloadTerminalStatus::Unchanged);
    assert_eq!(terminal[0].version, Some(1));
    let activity = recv_event(&mut activity).await;
    assert_eq!(activity.payload.operation_id, result.operation_id);
    assert_eq!(activity.payload.kind, "config.reload");
    assert_eq!(activity.payload.status, ActivityStatus::NoOp);
    assert_eq!(activity.payload.session_id, None);
}

#[tokio::test]
async fn nested_operation_reload_keeps_completion_with_outer_owner() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"same\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let probe = Arc::new(ReloadTerminalProbe::default());
    let operation_id = next_operation_id();
    let outer = OperationContext::with_reload_terminal_observer(
        operation_id.clone(),
        probe.clone(),
    );
    let result = registered_operation_reloader(&harness)
        .reload_operation(outer.nested())
        .await
        .expect("nested operation reload");

    assert_eq!(result.operation_id, operation_id);
    assert_eq!(result.outcome.status, ConfigReloadStatus::Unchanged);
    assert!(outer.is_completion_owner());
    assert!(outer.take_completion().is_some());
    let terminal = reload_terminal_events(&probe);
    assert_eq!(terminal.len(), 1);
    assert_eq!(terminal[0].operation_id, operation_id);
    assert_eq!(terminal[0].status, ReloadTerminalStatus::Unchanged);
}

#[tokio::test]
async fn operation_reload_reports_source_failure_without_leaking_diagnostics() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"valid\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut activity = harness
        .scope
        .event_bus()
        .subscribe_observer(
            &rcode_protocol::topics::ACTIVITY_COMPLETED,
            ScopeFilter::All,
        )
        .expect("subscribe activity completion");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation.message");
    let probe = Arc::new(ReloadTerminalProbe::default());
    write_file(&config_path, "[demo\nvalue = ");
    let operation_id = next_operation_id();
    let error = registered_operation_reloader(&harness)
        .reload_operation(OperationContext::with_reload_terminal_observer(
            operation_id.clone(),
            probe.clone(),
        ))
        .await
        .expect_err("invalid source is rejected");

    let CoreError::ConfigReloadRejected { reason } = &error else {
        panic!("expected CoreError::ConfigReloadRejected, got {error:?}");
    };
    assert_eq!(reason.owner(), "config_loader");
    assert_eq!(reason.field(), "toml");
    assert_eq!(reason.code(), "syntax");
    let expected = "config_loader.toml: fix the TOML syntax in the active configuration file";
    assert_eq!(reason.to_string(), expected);
    let terminal = reload_terminal_events(&probe);
    assert_eq!(terminal.len(), 1);
    assert_eq!(terminal[0].operation_id, operation_id);
    assert_eq!(
        terminal[0].status,
        ReloadTerminalStatus::Failed(SafeReloadFailure::Source)
    );
    assert_eq!(terminal[0].version, None);
    let activity = recv_event(&mut activity).await;
    assert_eq!(activity.payload.operation_id, operation_id);
    assert_eq!(activity.payload.status, ActivityStatus::Failed);
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.reason, expected);
    assert!(!event.payload.reason.contains(config_path.to_string_lossy().as_ref()));
    assert!(!event.payload.reason.contains("[demo"));
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.reload");
    assert_eq!(message.payload.operation_id, Some(operation_id));
    assert_eq!(message.payload.status, ActivityStatus::Failed);
    assert!(message.payload.content.contains(expected));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));
    assert!(!message.payload.content.contains("[demo"));
    assert!(failed.drain_observer_snapshot().unwrap().is_empty());
    assert!(messages.drain_observer_snapshot().unwrap().is_empty());
}

#[tokio::test]
async fn operation_reload_reports_observer_panic_as_non_attestable_failure() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"before\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(LoaderCore::for_test(Arc::new(environment), None)),
    });
    let observer: Arc<dyn Extension> = Arc::new(PanicObserverExtension {
        name: "test_panic_observer",
        observer_id: "test.panic",
        panic_message: "observer diagnostic",
    });
    let engine = engine_with_config_loader_extensions(
        Arc::clone(&extension),
        json!({
            "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
        }),
        Some(observer),
    );
    let scope = engine.root_scope();
    engine
        .init()
        .await
        .expect("initialize config loader and panic observer");
    let harness = Harness {
        extension,
        scope,
        signal: None,
        _public_owner: None,
    };
    let mut activity = harness
        .scope
        .event_bus()
        .subscribe_observer(
            &rcode_protocol::topics::ACTIVITY_COMPLETED,
            ScopeFilter::All,
        )
        .expect("subscribe activity completion");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation.message");
    let probe = Arc::new(ReloadTerminalProbe::default());
    write_file(&config_path, "[demo]\nvalue = \"after\"\n");
    let operation_id = next_operation_id();
    let error = registered_operation_reloader(&harness)
        .reload_operation(OperationContext::with_reload_terminal_observer(
            operation_id.clone(),
            probe.clone(),
        ))
        .await
        .expect_err("observer panic makes the store terminal");

    assert!(matches!(
        error,
        CoreError::ConfigObserverPanicked {
            observer_id: "test.panic",
            version: 2
        }
    ));
    assert_eq!(harness.scope.config().version(), 2);
    let terminal = reload_terminal_events(&probe);
    assert_eq!(terminal.len(), 1);
    assert_eq!(terminal[0].operation_id, operation_id);
    assert_eq!(
        terminal[0].status,
        ReloadTerminalStatus::Failed(SafeReloadFailure::ObserverPanicked)
    );
    assert_eq!(terminal[0].version, Some(2));
    let activity = recv_event(&mut activity).await;
    assert_eq!(activity.payload.operation_id, operation_id);
    assert_eq!(activity.payload.status, ActivityStatus::Failed);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.reload");
    assert_eq!(message.payload.operation_id, Some(operation_id.clone()));
    assert_eq!(message.payload.source, OperationSource::Internal);
    assert_eq!(message.payload.status, ActivityStatus::Failed);
    assert!(!message.payload.content.contains("observer diagnostic"));
    assert!(!message.payload.content.contains("test.panic"));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));
    assert!(!message.payload.content.contains("after"));
}

#[tokio::test]
async fn operation_reload_succeeds_without_activity_or_private_subscribers() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"before\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    write_file(&config_path, "[demo]\nvalue = \"after\"\n");
    let operation_id = next_operation_id();
    let result = registered_operation_reloader(&harness)
        .reload_operation(OperationContext::new(operation_id.clone()))
        .await
        .expect("operation reload without event subscribers");

    assert_eq!(result.operation_id, operation_id);
    assert_eq!(result.outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(harness.scope.config().version(), 2);
}

#[tokio::test]
async fn operation_reload_root_context_publishes_events_and_private_terminal_once() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"before\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    assert!(
        harness.scope.service::<rcode_protocol::CommandRegistry>().is_none(),
        "config_loader registers no standalone slash command"
    );
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut activity = harness
        .scope
        .event_bus()
        .subscribe_observer(
            &rcode_protocol::topics::ACTIVITY_COMPLETED,
            ScopeFilter::All,
        )
        .expect("subscribe activity completion");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation.message");
    let probe = Arc::new(ReloadTerminalProbe::default());
    let operation_id = next_operation_id();
    let source = OperationSource::cli(false);
    write_file(&config_path, "[demo]\nvalue = \"after\"\n");
    let result = registered_operation_reloader(&harness)
        .reload_operation(
            OperationContext::with_reload_terminal_observer(
                operation_id.clone(),
                probe.clone(),
            )
            .with_source(source),
        )
        .await
        .expect("operation reload succeeds");

    assert_eq!(result.operation_id, operation_id);
    assert_eq!(result.outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(harness.scope.config().version(), 2);
    let reloaded = recv_event(&mut reloaded).await;
    assert_eq!(reloaded.payload.previous_version, 1);
    assert_eq!(reloaded.payload.new_version, 2);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.reload");
    assert_eq!(message.payload.operation_id, Some(operation_id.clone()));
    assert_eq!(message.payload.source, source);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert!(message.payload.content.contains("version 2"));
    assert!(!message.payload.content.contains("after"));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));
    let activity = recv_event(&mut activity).await;
    assert_eq!(activity.payload.operation_id, operation_id);
    assert_eq!(activity.payload.kind, "config.reload");
    assert_eq!(activity.payload.status, ActivityStatus::Succeeded);
    let terminal = reload_terminal_events(&probe);
    assert_eq!(terminal.len(), 1);
    assert_eq!(terminal[0].operation_id, operation_id);
    assert_eq!(terminal[0].status, ReloadTerminalStatus::Applied);
}

#[tokio::test]
async fn reload_rejects_environment_prefix_override_and_recovers() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"initial\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let environment_handle = environment.clone();
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });
    let harness = init_harness(environment, preset, false).await;
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");

    environment_handle.set("RCODE__CONFIG_LOADER__ENV_PREFIX", "OTHER__");
    environment_handle.set("RCODE__DEMO__VALUE", "environment-reload");
    let error = reloader
        .reload_now()
        .await
        .err()
        .expect("environment cannot replace env_prefix during reload");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "config_loader");
            assert_eq!(reason.field(), "env_prefix");
            assert_eq!(reason.code(), "source_forbidden");
            assert!(reason.to_string().contains("config_loader.env_prefix"));
        }
        other => panic!("expected CoreError::ConfigReloadRejected, got {other:?}"),
    }
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, 1);
    assert_eq!(
        event.payload.reason,
        "config_loader.env_prefix: set config_loader.env_prefix in TOML or presets; environment overrides cannot change it"
    );
    assert_eq!(harness.scope.config().version(), 1);
    assert_eq!(
        demo_value(&harness).as_deref(),
        Some("initial"),
        "rejected candidate must not partially apply normal overrides"
    );

    environment_handle.remove("RCODE__CONFIG_LOADER__ENV_PREFIX");
    let outcome = reloader
        .reload_now()
        .await
        .expect("normal environment overrides still reload");
    assert_eq!(outcome.version, 2);
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("environment-reload"));
}

#[tokio::test]
async fn watcher_reloads_on_modify_and_atomic_rename_then_releases_handles() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"one\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": true, "debounce_ms": 100 }
    });
    let harness = init_harness(environment, preset, true).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");

    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher is installed");
    let active_version = harness.scope.config().version();

    write_file(&config_path, "[demo]\nvalue = \"direct\"\n");
    let (direct_version, _) = wait_for_demo_value(&harness, &mut reloaded, "direct").await;
    assert!(
        direct_version > active_version,
        "modify bumps the snapshot version"
    );

    // Editor-style atomic save: write a sibling file, then rename it over the active path.
    let temporary = directory.path().join("rcode.toml.next");
    write_file(&temporary, "[demo]\nvalue = \"atomic\"\n");
    std::fs::rename(&temporary, &config_path).expect("atomic rename save");
    let (atomic_version, _) = wait_for_demo_value(&harness, &mut reloaded, "atomic").await;
    assert!(
        atomic_version > direct_version,
        "atomic rename bumps the snapshot version again"
    );

    stop_run(&harness, task).await;
    assert!(!has_watcher(&harness), "shutdown drops the watcher handles");
}

#[tokio::test]
async fn watcher_reports_invalid_toml_and_recovers_on_next_edit() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"one\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": true, "debounce_ms": 100 }
    });
    let harness = init_harness(environment, preset, true).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");

    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation.message");
    let task = start_run(&harness).await;
    write_file(&config_path, "[demo\nvalue = ");
    let event = recv_event(&mut failed).await;
    let active_version = event.payload.active_version;
    assert_eq!(
        event.payload.reason,
        "config_loader.toml: fix the TOML syntax in the active configuration file"
    );
    assert_eq!(harness.scope.config().version(), active_version);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.operation_id, None);
    assert_eq!(message.payload.source, OperationSource::Watcher);
    assert_eq!(message.payload.status, ActivityStatus::Failed);
    assert!(message.payload.content.contains(
        "config_loader.toml: fix the TOML syntax in the active configuration file"
    ));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));
    assert_eq!(
        demo_value(&harness).as_deref(),
        Some("one"),
        "active snapshot retained after a syntax error"
    );
    assert!(has_watcher(&harness), "watcher survives a rejected edit");

    write_file(&config_path, "[demo]\nvalue = \"recovered\"\n");
    let (recovered_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "recovered").await;
    assert!(recovered_version > active_version);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.source, OperationSource::Watcher);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert!(message.payload.content.contains(&format!("version {recovered_version}")));

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn watcher_rolls_back_validation_rejection_and_recovers() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"ok\"\npoison = false\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": true, "debounce_ms": 100 }
    });
    let harness = init_harness(environment, preset, true).await;
    harness
        .scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 5, reject_poison)
        .expect("register test validator");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");

    let task = start_run(&harness).await;
    write_file(
        &config_path,
        "[demo]\nvalue = \"poisoned\"\npoison = true\n",
    );
    let event = recv_event(&mut failed).await;
    let active_version = event.payload.active_version;
    assert_eq!(
        event.payload.reason,
        "test_validator.poison: remove or change the rejected configuration value"
    );
    assert_eq!(harness.scope.config().version(), active_version);
    assert_eq!(
        demo_value(&harness).as_deref(),
        Some("ok"),
        "validation rejection leaves the active snapshot untouched"
    );
    assert!(has_watcher(&harness), "watcher survives a validation rejection");

    write_file(
        &config_path,
        "[demo]\nvalue = \"recovered\"\npoison = false\n",
    );
    let (recovered_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "recovered").await;
    assert!(recovered_version > active_version);

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn injected_signal_trigger_reloads_with_watching_disabled() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"one\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });
    let harness = init_harness(environment, preset, true).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation.message");

    let task = start_run(&harness).await;
    assert!(!has_watcher(&harness), "watching is disabled in this preset");
    write_file(&config_path, "[demo]\nvalue = \"via-signal\"\n");
    harness
        .signal
        .as_ref()
        .expect("injected SIGHUP stand-in")
        .send(())
        .expect("deliver reload signal");
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, 2);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.operation_id, None);
    assert_eq!(message.payload.source, OperationSource::Signal);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert!(message.payload.content.contains("version 2"));
    assert!(!message.payload.content.contains("via-signal"));
    assert_eq!(
        harness
            .scope
            .config()
            .raw_section("demo")
            .and_then(|section| section.get("value"))
            .and_then(Value::as_str),
        Some("via-signal")
    );

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn burst_writes_are_debounced_into_one_reload() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"initial\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": true, "debounce_ms": 400 }
    });
    let harness = init_harness(environment, preset, true).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");

    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher is installed");
    let active_version = harness.scope.config().version();
    for index in 1..=5 {
        write_file(
            &config_path,
            &format!("[demo]\nvalue = \"burst-{index}\"\n"),
        );
    }

    let (burst_version, reloads) =
        wait_for_demo_value(&harness, &mut reloaded, "burst-5").await;
    assert_eq!(reloads, 1, "burst writes coalesce into one propose_reload");
    assert_eq!(
        burst_version,
        active_version + 1,
        "one coalesced snapshot bump"
    );

    // Explicit bounded debounce assertion: no second proposal after the quiet window.
    let extra = tokio::time::timeout(Duration::from_millis(600), reloaded.recv()).await;
    assert!(extra.is_err(), "burst must coalesce into a single reload");
    assert_eq!(harness.scope.config().version(), burst_version);

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn validation_rejects_small_debounce() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"ok\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": false }
    });
    let harness = init_harness(environment, preset, false).await;
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation.message");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");

    write_file(&config_path, "[config_loader]\ndebounce_ms = 19\n");
    let error = reloader
        .reload_now()
        .await
        .err()
        .expect("debounce below the floor is rejected");
    let CoreError::ConfigReloadRejected { reason } = &error else {
        panic!("expected ConfigReloadRejected, got {error:?}");
    };
    assert_eq!(reason.owner(), "config_loader");
    assert_eq!(reason.field(), "debounce_ms");
    assert_eq!(reason.code(), "range");
    assert!(reason.guidance().contains("at least 20ms"));
    let expected = "config_loader.debounce_ms: set debounce_ms to at least 20ms (for example 20ms, 1s, or 2m)";
    assert_eq!(reason.to_string(), expected);
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, 1);
    assert_eq!(event.payload.reason, expected);
    assert!(!event.payload.reason.contains(config_path.to_string_lossy().as_ref()));
    assert!(!event.payload.reason.contains("19"));
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.reload");
    assert_eq!(message.payload.status, ActivityStatus::Failed);
    assert!(message.payload.content.contains(expected));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));
    assert_eq!(harness.scope.config().version(), 1);

    write_file(&config_path, "[config_loader]\ndebounce_ms = 20\n");
    let outcome = reloader.reload_now().await.expect("minimum debounce accepted");
    assert_eq!(outcome.version, 2);
}

#[tokio::test]
async fn validation_rejects_invalid_path_schema_during_reload() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"ok\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let active_version = harness.scope.config().version();

    let mut candidate = harness.scope.config().document().clone();
    candidate
        .get_mut("config_loader")
        .and_then(Value::as_object_mut)
        .expect("config_loader section")
        .insert("path".to_string(), json!(42));
    candidate
        .get_mut("demo")
        .and_then(Value::as_object_mut)
        .expect("demo section")
        .insert("value".to_string(), json!("invalid"));
    let error = harness_source_authority(&harness)
        .propose_reload(&harness.scope, candidate)
        .await
        .err()
        .expect("a non-string path schema is rejected");
    let CoreError::ConfigReloadRejected { reason } = &error else {
        panic!("expected ConfigReloadRejected, got {error:?}");
    };
    assert_eq!(reason.owner(), "config_loader");
    assert_eq!(reason.field(), "path");
    assert_eq!(reason.code(), "type");
    let expected = "config_loader.path: set config_loader.path to a string naming a single configuration file";
    assert_eq!(reason.to_string(), expected);
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, active_version);
    assert_eq!(event.payload.reason, expected);

    assert_eq!(harness.scope.config().version(), active_version);
    assert_eq!(demo_value(&harness).as_deref(), Some("ok"));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(config_path.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
}

#[tokio::test]
async fn effective_validation_rejection_reaches_global_feedback_with_actionable_detail() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("active.toml");
    let desired_path = directory.path().join("desired.toml");
    write_file(&config_path, "[demo]\nvalue = \"active\"\n");
    write_file(&desired_path, "[demo]\nvalue = \"desired\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let environment_handle = environment.clone();
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let active_selector = path_string(&config_path);
    harness
        .scope
        .hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            5,
            move |_scope, payload: &mut ConfigValidationPayload| {
                let active_selector = active_selector.clone();
                let reject = payload
                    .candidate
                    .raw_section("config_loader")
                    .and_then(|section| section.get("path"))
                    .and_then(Value::as_str)
                    == Some(active_selector.as_str());
                Box::pin(async move {
                    if reject {
                        payload.rejection_reason = Some(ConfigDiagnostic::new(
                            "test_validator",
                            "path",
                            "effective_rejected",
                            "remove the restart-required change before retrying",
                        ));
                        Ok(HookOutcome::ShortCircuit)
                    } else {
                        Ok(HookOutcome::Continue)
                    }
                })
            },
        )
        .expect("register effective-only rejecting validator");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation.message");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");

    environment_handle.set("RCODE_CONFIG", path_string(&desired_path));
    let error = reloader
        .reload_now()
        .await
        .err()
        .expect("effective validation rejection is returned");
    let CoreError::ConfigReloadRejected { reason } = &error else {
        panic!("expected ConfigReloadRejected, got {error:?}");
    };
    assert_eq!(reason.owner(), "test_validator");
    assert_eq!(reason.field(), "path");
    assert_eq!(reason.code(), "effective_rejected");
    let expected =
        "test_validator.path: remove the restart-required change before retrying";
    assert_eq!(reason.to_string(), expected);
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.reason, expected);
    assert!(!event.payload.reason.contains("desired.toml"));
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.reload");
    assert_eq!(message.payload.status, ActivityStatus::Failed);
    assert!(message.payload.content.contains(expected));
    assert!(!message.payload.content.contains("desired.toml"));
    assert_eq!(harness.scope.config().version(), 1);
    assert_eq!(demo_value(&harness).as_deref(), Some("active"));
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    assert!(harness.scope.config_store().pending_restart_paths().is_empty());
    assert!(failed.drain_observer_snapshot().unwrap().is_empty());
    assert!(messages.drain_observer_snapshot().unwrap().is_empty());
}

#[tokio::test]
async fn preset_defaults_layer_and_selected_path_are_applied() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("selected.toml");
    write_file(
        &config_path,
        "toml_only = true\n\n[demo]\nb = \"toml\"\nc = \"toml\"\n",
    );
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__D", "env")
        .with("RCODE__DEMO__E", "env");
    let preset = json!({
        "demo": { "c": "preset", "d": "preset" }
    });
    let defaults = json!({
        "demo": { "a": 1, "b": "defaults" },
        "config_loader": { "debounce_ms": 250 },
        "defaults_only": true
    });

    let harness = init_harness_with_defaults(environment, preset, defaults, false).await;
    let snapshot = harness.scope.config();
    let document = snapshot.document();
    let demo = document
        .get("demo")
        .and_then(Value::as_object)
        .expect("demo namespace");
    assert_eq!(demo.get("a").and_then(Value::as_i64), Some(1));
    assert_eq!(demo.get("b").and_then(Value::as_str), Some("toml"));
    assert_eq!(demo.get("c").and_then(Value::as_str), Some("preset"));
    assert_eq!(demo.get("d").and_then(Value::as_str), Some("env"));
    assert_eq!(demo.get("e").and_then(Value::as_str), Some("env"));
    assert_eq!(document.get("defaults_only"), Some(&json!(true)));
    assert_eq!(document.get("toml_only"), Some(&json!(true)));

    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.debounce_ms, 250);
    assert_eq!(loader.path.as_deref(), Some(config_path.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    assert_eq!(harness.scope.config().version(), 1);
}

#[tokio::test]
async fn no_selected_file_omits_the_path_value() {
    let harness = init_harness(
        MapEnvironment::new(),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;

    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert!(loader.path.is_none());
    assert!(active_path(&harness).is_none());
    assert!(
        harness
            .scope
            .config()
            .raw_section("config_loader")
            .and_then(Value::as_object)
            .is_some_and(|section| !section.contains_key("path"))
    );
}

#[tokio::test]
async fn missing_default_is_created_with_comments_and_watched() {
    let directory = TempDir::new().expect("unique temporary directory");
    let home = directory.path().join("home");
    let config_path = home.join(".rcode").join("shared").join("config.toml");
    assert!(
        !config_path.parent().expect("generated default parent").exists(),
        "the shared parent directory is absent before startup"
    );
    let defaults = json!({
        "demo": { "value": "from-defaults", "retained": true },
        "config_loader": { "watch_enabled": true, "debounce_ms": 20 }
    });
    let harness = init_harness_with_defaults(
        MapEnvironment::new().with(super::HOME_ENV, path_string(&home)),
        json!({}),
        defaults,
        false,
    )
    .await;

    let contents = std::fs::read_to_string(&config_path).expect("default config is created");
    assert_eq!(contents, super::DEFAULT_CONFIG_TEMPLATE);
    assert!(contents
        .lines()
        .all(|line| line.trim().is_empty() || line.trim_start().starts_with('#')));
    assert!(
        merge::parse_toml_document(&contents)
            .expect("comment-only default template parses as TOML")
            .is_empty()
    );
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(config_path.as_path()));
    assert!(loader.watch_enabled);
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    assert_eq!(demo_value(&harness).as_deref(), Some("from-defaults"));

    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "the generated default file is watched");
    write_file(&config_path, "[demo]\nvalue = \"from-file\"\n");
    let (watched_version, _) = wait_for_demo_value(&harness, &mut reloaded, "from-file").await;
    assert!(watched_version > 1);
    let snapshot = harness.scope.config();
    let demo = snapshot
        .document()
        .get("demo")
        .and_then(Value::as_object)
        .expect("merged demo section");
    assert_eq!(demo.get("retained"), Some(&json!(true)));
    stop_run(&harness, task).await;
}

// CFG-ACC-41: default path comes from the captured DataRoot and selector isolation.
#[tokio::test]
async fn registered_data_root_default_is_created_read_written_and_watched() {
    let directory = TempDir::new().expect("unique temporary directory");
    let data_root_path = directory.path().join("injected-root");
    let home = directory.path().join("unrelated-home");
    std::fs::create_dir_all(&home).expect("create injected home");
    let other_data = directory.path().join("environment-data-root");
    let config_path = default_config_path_in_root(&data_root_path);
    assert!(
        !config_path.exists(),
        "the default file is absent before startup"
    );
    let data_root = DataRoot::new(data_root_path.clone()).expect("absolute injected data root");
    let defaults = json!({
        "demo": { "value": "from-defaults", "retained": true },
        "config_loader": { "watch_enabled": true, "debounce_ms": 20 }
    });
    let harness = init_harness_full_with_data_root(
        MapEnvironment::new()
            .with(super::HOME_ENV, path_string(&home))
            .with("RCODE_DATA_DIR", path_string(&other_data)),
        json!({}),
        Some(defaults),
        None,
        Some(data_root),
        false,
    )
    .await;

    let contents = std::fs::read_to_string(&config_path).expect("default root config is created");
    assert_eq!(contents, super::DEFAULT_CONFIG_TEMPLATE);
    assert!(!home.join(".rcode").exists(), "the home default root is ignored");
    assert!(
        !other_data.exists(),
        "RCODE_DATA_DIR is never used as a configuration path selector"
    );
    let snapshot = harness.scope.config();
    assert_eq!(demo_value(&harness).as_deref(), Some("from-defaults"));
    assert!(!snapshot.document().contains_key("data_store"));
    assert!(!snapshot.document().contains_key("data_root"));
    assert!(!snapshot.document().contains_key("RCODE_DATA_DIR"));
    let loader: ConfigLoaderConfig = snapshot
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(config_path.as_path()));
    assert!(loader.watch_enabled);
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));

    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "the generated root default is watched");
    write_file(&config_path, "[demo]\nvalue = \"from-root\"\n");
    let (watched_version, _) = wait_for_demo_value(&harness, &mut reloaded, "from-root").await;
    assert!(watched_version > 1);
    let snapshot = harness.scope.config();
    let demo = snapshot
        .document()
        .get("demo")
        .and_then(Value::as_object)
        .expect("merged demo section");
    assert_eq!(demo.get("retained"), Some(&json!(true)));
    stop_run(&harness, task).await;
}

#[tokio::test]
async fn selector_removal_falls_back_to_captured_data_root_on_reload() {
    let directory = TempDir::new().expect("unique temporary directory");
    let data_root_path = directory.path().join("injected-root");
    let home = directory.path().join("unrelated-home");
    std::fs::create_dir_all(&home).expect("create injected home");
    let config_path = default_config_path_in_root(&data_root_path);
    std::fs::create_dir_all(config_path.parent().expect("default config parent"))
        .expect("create default config parent");
    write_file(&config_path, "[demo]\nvalue = \"from-root\"\n");
    let other_data = directory.path().join("changed-environment-data-root");
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE_DATA_DIR", path_string(&data_root_path))
        .with(super::HOME_ENV, path_string(&home));
    let environment_handle = environment.clone();
    let data_root = DataRoot::new(data_root_path).expect("absolute injected data root");
    let harness = init_harness_full_with_data_root(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        None,
        None,
        Some(data_root),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("from-root"));
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    let active_version = harness.scope.config().version();

    environment_handle.remove("RCODE_CONFIG");
    environment_handle.set("RCODE_DATA_DIR", path_string(&other_data));
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let outcome = reloader
        .reload_now()
        .await
        .expect("selector removal falls back to the captured root");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, active_version);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(demo_value(&harness).as_deref(), Some("from-root"));
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    assert!(!other_data.exists());
}

#[tokio::test]
async fn explicit_selectors_win_over_registered_data_root_without_creating_default() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    let b = directory.path().join("b.toml");
    write_file(&a, "[demo]\nvalue = \"explicit\"\n");
    write_file(&b, "[demo]\nvalue = \"bootstrap\"\n");
    let data_root_path = directory.path().join("injected-root");
    let default_path = default_config_path_in_root(&data_root_path);
    let home = directory.path().join("unrelated-home");
    std::fs::create_dir_all(&home).expect("create injected home");
    let other_data = directory.path().join("environment-data-root");
    let data_root = DataRoot::new(data_root_path).expect("absolute injected data root");
    let harness = init_harness_full_with_data_root(
        MapEnvironment::new()
            .with("RCODE_CONFIG", path_string(&a))
            .with("RCODE__CONFIG_LOADER__PATH", path_string(&b))
            .with("RCODE_DATA_DIR", path_string(&other_data))
            .with(super::HOME_ENV, path_string(&home)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        None,
        None,
        Some(data_root),
        false,
    )
    .await;

    assert_eq!(demo_value(&harness).as_deref(), Some("explicit"));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(a.as_path()));
    assert!(
        !default_path.exists(),
        "explicit selectors never create or read the root default"
    );
    assert!(!home.join(".rcode").exists());
    assert!(!other_data.exists());
}

#[tokio::test]
async fn existing_default_file_is_not_overwritten() {
    let directory = TempDir::new().expect("unique temporary directory");
    let home = directory.path().join("home");
    let config_path = default_config_path(&home);
    std::fs::create_dir_all(config_path.parent().expect("default config parent"))
        .expect("create default config parent");
    let original = "# existing user configuration\n[demo]\nfile_only = true\n";
    write_file(&config_path, original);
    let defaults = json!({
        "demo": { "value": "from-defaults", "retained": true },
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });

    let harness = init_harness_with_defaults(
        MapEnvironment::new().with(super::HOME_ENV, path_string(&home)),
        json!({}),
        defaults,
        false,
    )
    .await;

    assert_eq!(
        std::fs::read_to_string(&config_path).expect("read existing file"),
        original
    );
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    assert_eq!(demo_value(&harness).as_deref(), Some("from-defaults"));
    let snapshot = harness.scope.config();
    let demo = snapshot
        .document()
        .get("demo")
        .and_then(Value::as_object)
        .expect("merged demo section");
    assert_eq!(demo.get("retained"), Some(&json!(true)));
    assert_eq!(demo.get("file_only"), Some(&json!(true)));
}

#[tokio::test]
async fn default_creation_failure_leaves_path_unselected() {
    let directory = TempDir::new().expect("unique temporary directory");
    let home = directory.path().join("home-file");
    write_file(&home, "not a directory");
    let config_path = default_config_path(&home);
    let harness = init_harness(
        MapEnvironment::new().with(super::HOME_ENV, path_string(&home)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;

    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert!(loader.path.is_none());
    assert!(active_path(&harness).is_none());
    assert!(!config_path.exists());
    assert!(harness
        .scope
        .config()
        .raw_section("config_loader")
        .and_then(Value::as_object)
        .is_some_and(|section| !section.contains_key("path")));
}

#[tokio::test]
async fn missing_explicit_selector_fails_without_creating_files() {
    let directory = TempDir::new().expect("unique temporary directory");
    let home = directory.path().join("home");
    let default_path = default_config_path(&home);
    let explicit_path = directory.path().join("selected.toml");
    let error = try_init(
        MapEnvironment::new()
            .with(super::HOME_ENV, path_string(&home))
            .with("RCODE_CONFIG", path_string(&explicit_path)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
    )
    .await
    .expect_err("a missing explicit configuration file fails startup");

    assert!(matches!(error, CoreError::Config(_)));
    assert!(!explicit_path.exists());
    assert!(!default_path.exists());
}

#[tokio::test]
async fn reload_does_not_create_a_missing_default_file() {
    let directory = TempDir::new().expect("unique temporary directory");
    let home = directory.path().join("home");
    let config_path = default_config_path(&home);
    let harness = init_harness(
        MapEnvironment::new().with(super::HOME_ENV, path_string(&home)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    assert!(config_path.exists(), "startup creates the default file");
    tokio::fs::remove_file(&config_path)
        .await
        .expect("remove default file before reload");

    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    assert!(reloader.reload_now().await.is_err());
    assert!(
        !config_path.exists(),
        "reload never recreates the missing default"
    );
}

#[tokio::test]
async fn empty_preset_defaults_is_equivalent_to_absence() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("selected.toml");
    write_file(&config_path, "[demo]\nvalue = \"selected\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });

    let absent = init_harness(environment.clone(), preset.clone(), false).await;
    let empty = init_harness_with_defaults(environment, preset, json!({}), false).await;
    assert_eq!(
        absent.scope.config().document(),
        empty.scope.config().document()
    );
    assert_eq!(absent.scope.config().version(), 1);
    assert_eq!(empty.scope.config().version(), 1);
    assert!(absent.scope.config_store().pending_restart_paths().is_empty());
    assert!(empty.scope.config_store().pending_restart_paths().is_empty());
    assert_eq!(active_path(&absent).as_deref(), Some(config_path.as_path()));
    assert_eq!(active_path(&empty).as_deref(), Some(config_path.as_path()));
}

#[tokio::test]
async fn external_selector_priority_and_effective_path_are_consistent() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    let b = directory.path().join("b.toml");
    let c = directory.path().join("c.toml");
    let d = directory.path().join("d.toml");
    let e = directory.path().join("e.toml");
    for (path, value) in [
        (&a, "a"),
        (&b, "b"),
        (&c, "c"),
        (&d, "d"),
        (&e, "e"),
    ] {
        write_file(path, &format!("[demo]\nvalue = \"{value}\"\n"));
    }

    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&a))
        .with("RCODE__CONFIG_LOADER__PATH", path_string(&b));
    let preset = json!({
        "config_loader": {
            "path": path_string(&c),
            "watch_enabled": false,
            "debounce_ms": 20
        }
    });
    let defaults = json!({
        "config_loader": { "path": path_string(&d) }
    });
    let harness = init_harness_full(
        environment,
        preset,
        Some(defaults),
        Some(e.clone()),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(a.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));

    let harness = init_harness_full(
        MapEnvironment::new()
            .with("RCODE_CONFIG", "")
            .with("RCODE__CONFIG_LOADER__PATH", path_string(&b)),
        json!({
            "config_loader": {
                "path": path_string(&c),
                "watch_enabled": false,
                "debounce_ms": 20
            }
        }),
        Some(json!({ "config_loader": { "path": path_string(&d) } })),
        Some(e.clone()),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("b"));
    assert_eq!(active_path(&harness).as_deref(), Some(b.as_path()));

    let harness = init_harness_full(
        MapEnvironment::new(),
        json!({
            "config_loader": {
                "path": path_string(&c),
                "watch_enabled": false,
                "debounce_ms": 20
            }
        }),
        Some(json!({ "config_loader": { "path": path_string(&d) } })),
        Some(e.clone()),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("c"));
    assert_eq!(active_path(&harness).as_deref(), Some(c.as_path()));

    let harness = init_harness_full(
        MapEnvironment::new(),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        Some(json!({ "config_loader": { "path": path_string(&d) } })),
        Some(e.clone()),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("d"));
    assert_eq!(active_path(&harness).as_deref(), Some(d.as_path()));

    let harness = init_harness_full(
        MapEnvironment::new(),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        None,
        Some(e.clone()),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("e"));
    assert_eq!(active_path(&harness).as_deref(), Some(e.as_path()));

    let harness = init_harness_full(
        MapEnvironment::new()
            .with("RCODE_CONFIG", "")
            .with("RCODE__CONFIG_LOADER__PATH", ""),
        json!({
            "config_loader": {
                "path": path_string(&c),
                "watch_enabled": false,
                "debounce_ms": 20
            }
        }),
        Some(json!({ "config_loader": { "path": path_string(&d) } })),
        Some(e),
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("c"));
    assert_eq!(active_path(&harness).as_deref(), Some(c.as_path()));
}

#[tokio::test]
async fn empty_selectors_make_preset_path_pending_and_fresh_restart_selects_it() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    let c = directory.path().join("c.toml");
    let d = directory.path().join("d.toml");
    let e = directory.path().join("e.toml");
    for (path, value) in [(&a, "a"), (&c, "c"), (&d, "d"), (&e, "e")] {
        write_file(path, &format!("[demo]\nvalue = \"{value}\"\n"));
    }
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", "")
        .with("RCODE__CONFIG_LOADER__PATH", path_string(&a));
    let environment_handle = environment.clone();
    let preset = json!({
        "config_loader": {
            "path": path_string(&c),
            "watch_enabled": true,
            "debounce_ms": 100
        }
    });
    let defaults = json!({ "config_loader": { "path": path_string(&d) } });
    let harness = init_harness_full(
        environment,
        preset.clone(),
        Some(defaults.clone()),
        Some(e.clone()),
        true,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    let snapshot = harness.scope.config();
    let raw_path = snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("path"))
        .and_then(Value::as_str);
    assert_eq!(raw_path, a.to_str());

    let mut restart = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher starts on active A");
    let active_version = harness.scope.config().version();

    environment_handle.set("RCODE_CONFIG", "");
    environment_handle.set("RCODE__CONFIG_LOADER__PATH", "");
    let outcome = reloader
        .reload_now()
        .await
        .expect("empty selectors fall through to the preset-initial path");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, active_version);
    assert_eq!(outcome.pending_paths.len(), 1);
    assert_eq!(
        outcome.pending_paths[0].segments(),
        &["config_loader".to_string(), "path".to_string()][..]
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(a.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    let snapshot = harness.scope.config();
    let raw_path = snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("path"))
        .and_then(Value::as_str);
    assert_eq!(raw_path, a.to_str());
    assert_ne!(raw_path, Some(""), "an empty selector never becomes a path");
    assert!(has_watcher(&harness), "the active watcher stays on A");

    let event = recv_event(&mut restart).await;
    assert_eq!(event.payload.version, active_version);
    assert_eq!(event.payload.pending_paths.len(), 1);
    let no_reload = tokio::time::timeout(Duration::from_millis(200), reloaded.recv()).await;
    assert!(
        no_reload.is_err(),
        "a pending-only reload must not emit config.reloaded"
    );

    // The reader stays on A while C is merely the desired selector path.
    write_file(&a, "[demo]\nvalue = \"a-after-pending\"\n");
    let (watched_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "a-after-pending").await;
    assert!(watched_version > active_version);
    assert_eq!(demo_value(&harness).as_deref(), Some("a-after-pending"));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    assert_eq!(harness.scope.config_store().pending_restart_paths().len(), 1);

    stop_run(&harness, task).await;

    let fresh = init_harness_full(
        MapEnvironment::new()
            .with("RCODE_CONFIG", "")
            .with("RCODE__CONFIG_LOADER__PATH", ""),
        preset,
        Some(defaults),
        Some(e),
        true,
    )
    .await;
    assert_eq!(demo_value(&fresh).as_deref(), Some("c"));
    assert_eq!(active_path(&fresh).as_deref(), Some(c.as_path()));
    let fresh_snapshot = fresh.scope.config();
    let raw_path = fresh_snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("path"))
        .and_then(Value::as_str);
    assert_eq!(raw_path, c.to_str());
    assert_ne!(raw_path, Some(""), "the fresh startup writes C, not empty");
    assert_eq!(fresh.scope.config().version(), 1);

    let mut fresh_reloaded = fresh
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let fresh_task = start_run(&fresh).await;
    assert!(has_watcher(&fresh), "the fresh watcher targets C");
    write_file(&c, "[demo]\nvalue = \"c-watched\"\n");
    let (fresh_version, _) =
        wait_for_demo_value(&fresh, &mut fresh_reloaded, "c-watched").await;
    assert!(fresh_version > 1);
    stop_run(&fresh, fresh_task).await;
}

#[tokio::test]
async fn empty_rcode_config_falls_through_to_fixed_bootstrap_and_watches_b() {
    let directory = TempDir::new().expect("unique temporary directory");
    let b = directory.path().join("b.toml");
    write_file(&b, "[demo]\nvalue = \"b\"\n");
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", "")
        .with("RCODE__CONFIG_LOADER__PATH", path_string(&b));
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": true, "debounce_ms": 100 } }),
        true,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("b"));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(b.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(b.as_path()));
    let snapshot = harness.scope.config();
    let raw_path = snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("path"))
        .and_then(Value::as_str);
    assert_eq!(raw_path, b.to_str());

    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let task = start_run(&harness).await;
    assert!(
        has_watcher(&harness),
        "the fresh engine watches fixed bootstrap B"
    );
    write_file(&b, "[demo]\nvalue = \"b-watched\"\n");
    let (watched_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "b-watched").await;
    assert!(watched_version > 1);

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn fixed_bootstrap_ignores_prefix_and_rejects_normal_path_overrides() {
    let directory = TempDir::new().expect("unique temporary directory");
    let b = directory.path().join("b.toml");
    let c = directory.path().join("c.toml");
    write_file(&b, "[demo]\nvalue = \"b\"\n");
    write_file(&c, "[demo]\nvalue = \"c\"\n");

    let harness = init_harness_full(
        MapEnvironment::new()
            .with("RCODE__CONFIG_LOADER__PATH", path_string(&b))
            .with("MYAPP__CONFIG_LOADER__PATH", path_string(&c)),
        json!({
            "config_loader": {
                "watch_enabled": false,
                "debounce_ms": 20,
                "env_prefix": ""
            }
        }),
        None,
        None,
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("b"));
    assert_eq!(active_path(&harness).as_deref(), Some(b.as_path()));

    let harness = init_harness_full(
        MapEnvironment::new()
            .with("RCODE__CONFIG_LOADER__PATH", path_string(&b))
            .with("MYAPP__DEMO__VALUE", "from-custom-prefix"),
        json!({
            "config_loader": {
                "watch_enabled": false,
                "debounce_ms": 20,
                "env_prefix": "MYAPP__"
            }
        }),
        None,
        None,
        false,
    )
    .await;
    assert_eq!(demo_value(&harness).as_deref(), Some("from-custom-prefix"));
    assert_eq!(active_path(&harness).as_deref(), Some(b.as_path()));

    let error = try_init_full(
        MapEnvironment::new()
            .with("RCODE__CONFIG_LOADER__PATH", path_string(&b))
            .with("MYAPP__CONFIG_LOADER__PATH", path_string(&c)),
        json!({
            "config_loader": {
                "watch_enabled": false,
                "debounce_ms": 20,
                "env_prefix": "MYAPP__"
            }
        }),
        None,
    )
    .await
    .expect_err("a normal prefixed path override is rejected");
    match error {
        CoreError::Config(reason) => assert!(
            reason.contains("config_loader.path"),
            "unexpected rejection reason: {reason}"
        ),
        other => panic!("expected CoreError::Config, got {other:?}"),
    }
}

#[tokio::test]
async fn selected_toml_path_is_rejected_at_startup_and_reload() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(
        &config_path,
        "[config_loader]\npath = \"forbidden.toml\"\n\n[demo]\nvalue = \"bad\"\n",
    );
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let error = try_init(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
    )
    .await
    .expect_err("TOML cannot select its own path");
    match error {
        CoreError::Config(reason) => assert!(reason.contains("config_loader.path")),
        other => panic!("expected CoreError::Config, got {other:?}"),
    }

    let equal_path = directory.path().join("equal.toml");
    write_file(
        &equal_path,
        &format!(
            "[config_loader]\npath = \"{}\"\n\n[demo]\nvalue = \"bad\"\n",
            path_string(&equal_path)
        ),
    );
    let error = try_init(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&equal_path)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
    )
    .await
    .expect_err("a TOML path equal to the selected path is still forbidden");
    match error {
        CoreError::Config(reason) => assert!(reason.contains("config_loader.path")),
        other => panic!("expected CoreError::Config, got {other:?}"),
    }

    write_file(&config_path, "[demo]\nvalue = \"good\"\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": true, "debounce_ms": 100 } }),
        true,
    )
    .await;
    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher starts on active A");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let active_version = harness.scope.config().version();

    write_file(
        &config_path,
        "[config_loader]\npath = \"forbidden.toml\"\n\n[demo]\nvalue = \"changed\"\n",
    );
    let error = reloader
        .reload_now()
        .await
        .err()
        .expect("TOML path is rejected on reload");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, active_version);
    assert_eq!(
        event.payload.reason,
        "config_loader.path: remove config_loader.path from the configuration file; select the file only through RCODE_CONFIG, RCODE__CONFIG_LOADER__PATH, or preset selectors"
    );
    assert!(
        !event.payload.reason.contains("forbidden.toml"),
        "failure events must not echo path values"
    );

    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(config_path.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    assert_eq!(
        harness.scope.config().version(),
        active_version,
        "a rejected TOML path must not change the active version"
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("good"));
    assert!(
        has_watcher(&harness),
        "a rejected TOML path must preserve the active watcher"
    );

    write_file(&config_path, "[demo]\nvalue = \"recovered\"\n");
    let (recovered_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "recovered").await;
    assert!(recovered_version > active_version);

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn desired_external_path_is_pending_without_switching_reader() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    let b = directory.path().join("b.toml");
    write_file(&a, "[demo]\nvalue = \"a\"\n");
    write_file(&b, "[demo]\nvalue = \"b\"\n");
    let environment = MapEnvironment::new().with("RCODE__CONFIG_LOADER__PATH", path_string(&a));
    let environment_handle = environment.clone();
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": true, "debounce_ms": 100 } }),
        true,
    )
    .await;
    let task = start_run(&harness).await;
    assert!(
        has_watcher(&harness),
        "the active watcher starts on the selected file"
    );
    let mut restart = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let active_version = harness.scope.config().version();

    environment_handle.set("RCODE__CONFIG_LOADER__PATH", path_string(&b));
    let outcome = reloader
        .reload_now()
        .await
        .expect("desired selector path is accepted as pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, active_version);
    assert_eq!(outcome.pending_paths.len(), 1);
    assert_eq!(
        outcome.pending_paths[0].segments(),
        &["config_loader".to_string(), "path".to_string()][..]
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(a.as_path()));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    assert!(
        has_watcher(&harness),
        "a pending desired path never switches the active watcher"
    );
    let event = recv_event(&mut restart).await;
    assert_eq!(event.payload.version, active_version);
    assert_eq!(event.payload.pending_paths.len(), 1);
    let no_reload = tokio::time::timeout(Duration::from_millis(200), reloaded.recv()).await;
    assert!(no_reload.is_err(), "pending path must not emit config.reloaded");

    write_file(&b, "[demo]\nvalue = \"b-after-pending\"\n");
    let outcome = reloader
        .reload_now()
        .await
        .expect("pending desired B is accepted without being read");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, active_version);
    assert_eq!(outcome.pending_paths.len(), 1);
    assert_eq!(
        demo_value(&harness).as_deref(),
        Some("a"),
        "reloads rebuild from active A, never pending B"
    );

    environment_handle.set("RCODE__CONFIG_LOADER__PATH", path_string(&a));
    let outcome = reloader
        .reload_now()
        .await
        .expect("reverting the desired path clears pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, active_version);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    let event = recv_event(&mut restart).await;
    assert!(event.payload.pending_paths.is_empty());
    assert_eq!(event.payload.version, active_version);
    let no_reload = tokio::time::timeout(Duration::from_millis(200), reloaded.recv()).await;
    assert!(
        no_reload.is_err(),
        "clearing pending paths must not emit config.reloaded"
    );

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn selector_change_with_hot_debounce_edit_reads_active_file() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    let b = directory.path().join("b.toml");
    write_file(
        &a,
        "[demo]\nvalue = \"a-initial\"\n\n[config_loader]\ndebounce_ms = 5000\n",
    );
    write_file(&b, "[demo]\nvalue = \"b-only\"\n");
    let environment = MapEnvironment::new().with("RCODE__CONFIG_LOADER__PATH", path_string(&a));
    let environment_handle = environment.clone();
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": true } }),
        true,
    )
    .await;
    let mut restart = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher starts on active A");
    let active_version = harness.scope.config().version();

    // The edit also schedules a filesystem event with A's old 5s interval, so the
    // explicit reload wins the race and observes the new hot debounce deterministically.
    write_file(
        &a,
        "[demo]\nvalue = \"a-edited\"\n\n[config_loader]\ndebounce_ms = 250\n",
    );
    environment_handle.set("RCODE__CONFIG_LOADER__PATH", path_string(&b));
    let outcome = reloader
        .reload_now()
        .await
        .expect("selector plus hot setting edit is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, active_version + 1);
    assert_eq!(outcome.pending_paths.len(), 1);
    assert_eq!(
        outcome.pending_paths[0].segments(),
        &["config_loader".to_string(), "path".to_string()][..]
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("a-edited"));
    assert_ne!(
        demo_value(&harness).as_deref(),
        Some("b-only"),
        "the pending desired file B is not read"
    );
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(loader.path.as_deref(), Some(a.as_path()));
    assert_eq!(loader.debounce_ms, 250);
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    assert_eq!(
        super::lock(&harness.extension.core.state)
            .settings
            .debounce_ms,
        250,
        "the hot debounce edit is applied without a restart"
    );
    assert!(has_watcher(&harness), "the active watcher remains on A");

    let event = recv_event(&mut restart).await;
    assert_eq!(event.payload.version, outcome.version);
    assert_eq!(event.payload.pending_paths.len(), 1);
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, outcome.version);
    assert_eq!(
        event.payload.changed_sections,
        vec!["config_loader".to_string(), "demo".to_string()],
        "the hot debounce edit and A's value take effect"
    );

    // A pending selector must not redirect the watcher: B edits are ignored, A edits reload.
    write_file(&b, "[demo]\nvalue = \"b-after-pending\"\n");
    let b_auto = tokio::time::timeout(Duration::from_millis(300), reloaded.recv()).await;
    assert!(
        b_auto.is_err(),
        "the watcher stays on active A while B is pending"
    );
    write_file(
        &a,
        "[demo]\nvalue = \"a-after-pending\"\n\n[config_loader]\ndebounce_ms = 250\n",
    );
    let (watched_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "a-after-pending").await;
    assert!(watched_version > outcome.version);
    assert_eq!(demo_value(&harness).as_deref(), Some("a-after-pending"));
    assert_eq!(active_path(&harness).as_deref(), Some(a.as_path()));
    assert_eq!(harness.scope.config_store().pending_restart_paths().len(), 1);

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn raw_path_representation_changes_apply_without_pending() {
    let directory = TempDir::new().expect("unique temporary directory");
    let environment = MapEnvironment::new();
    let environment_handle = environment.clone();
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut restart = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let version = harness.scope.config().version();

    // An explicit `null` is schema-equivalent to an omitted `path`, so the raw
    // representation is applied while nothing becomes pending (`CFG-ACC-14`).
    let mut candidate = harness.scope.config().document().clone();
    candidate
        .get_mut("config_loader")
        .and_then(Value::as_object_mut)
        .expect("config_loader section")
        .insert("path".to_string(), Value::Null);
    let outcome = harness_source_authority(&harness)
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("an equivalent raw path change is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, version + 1);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(
        harness
            .scope
            .config()
            .raw_section("config_loader")
            .and_then(|section| section.get("path")),
        Some(&Value::Null),
        "the raw representation takes effect in the effective snapshot"
    );
    assert!(active_path(&harness).is_none());
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, version + 1);
    let no_restart = tokio::time::timeout(Duration::from_millis(200), restart.recv()).await;
    assert!(
        no_restart.is_err(),
        "an equivalent raw path change must not report a pending path"
    );

    // The otherwise identical candidate leaves the effective snapshot unchanged.
    let candidate = harness.scope.config().document().clone();
    let outcome = harness_source_authority(&harness)
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("an identical candidate is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, version + 1);
    assert!(outcome.pending_paths.is_empty());
    let no_reload = tokio::time::timeout(Duration::from_millis(200), reloaded.recv()).await;
    assert!(
        no_reload.is_err(),
        "an unchanged effective snapshot emits no config.reloaded"
    );

    // Removing a section whose normalized path is `None` is also not pending.
    let mut candidate = harness.scope.config().document().clone();
    candidate
        .remove("config_loader")
        .expect("config_loader section");
    let outcome = harness_source_authority(&harness)
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("section removal with no normalized path is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, version + 2);
    assert!(outcome.pending_paths.is_empty());
    assert!(harness.scope.config().raw_section("config_loader").is_none());
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, version + 2);

    // Re-adding a section that omits `path` is schema-equivalent to absence.
    let mut candidate = harness.scope.config().document().clone();
    candidate.insert(
        "config_loader".to_string(),
        json!({ "watch_enabled": false, "debounce_ms": 20 }),
    );
    let outcome = harness_source_authority(&harness)
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("a section omitting path is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, version + 3);
    assert!(outcome.pending_paths.is_empty());
    assert!(harness
        .scope
        .config()
        .raw_section("config_loader")
        .is_some_and(|section| !section.as_object().expect("section").contains_key("path")));
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, version + 3);

    // An explicit desired path is distinct from the active `None` value and is
    // never read while pending (`CFG-ACC-14`).
    let desired = directory.path().join("desired.toml");
    environment_handle.set("RCODE_CONFIG", path_string(&desired));
    let outcome = reloader
        .reload_now()
        .await
        .expect("an explicit desired path is accepted as pending without being read");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, version + 3);
    assert_eq!(outcome.pending_paths.len(), 1);
    assert!(active_path(&harness).is_none());
    assert!(harness
        .scope
        .config()
        .raw_section("config_loader")
        .is_some_and(|section| section.get("path").is_none()));
    let event = recv_event(&mut restart).await;
    assert_eq!(event.payload.pending_paths.len(), 1);
    let no_reload = tokio::time::timeout(Duration::from_millis(200), reloaded.recv()).await;
    assert!(
        no_reload.is_err(),
        "a pending explicit path does not change the effective snapshot"
    );
}

#[tokio::test]
async fn lexically_equal_desired_path_applies_without_pending() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    write_file(&a, "[demo]\nvalue = \"a\"\n");
    let environment = MapEnvironment::new().with("RCODE__CONFIG_LOADER__PATH", path_string(&a));
    let environment_handle = environment.clone();
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut restart = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let active_version = harness.scope.config().version();

    // Redundant separators are lexically equal to the active path, so the raw
    // representation applies without a pending path (`CFG-ACC-14`).
    let equivalent = format!("{}//a.toml", directory.path().display());
    environment_handle.set("RCODE__CONFIG_LOADER__PATH", equivalent.as_str());
    let outcome = reloader
        .reload_now()
        .await
        .expect("a lexically equal desired path applies");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, active_version + 1);
    assert!(outcome.pending_paths.is_empty());
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(
        loader.path.as_deref(),
        Some(Path::new(equivalent.as_str()))
    );
    assert_eq!(
        active_path(&harness).as_deref(),
        Some(a.as_path()),
        "the reader and watcher keep the active file"
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, active_version + 1);
    let no_restart = tokio::time::timeout(Duration::from_millis(200), restart.recv()).await;
    assert!(
        no_restart.is_err(),
        "a lexically equal path must not become pending"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_alias_of_active_path_stays_pending() {
    let directory = TempDir::new().expect("unique temporary directory");
    let a = directory.path().join("a.toml");
    let alias = directory.path().join("alias.toml");
    write_file(&a, "[demo]\nvalue = \"a\"\n");
    std::os::unix::fs::symlink(&a, &alias).expect("create symlink alias");
    let environment = MapEnvironment::new().with("RCODE__CONFIG_LOADER__PATH", path_string(&a));
    let environment_handle = environment.clone();
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut restart = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let active_version = harness.scope.config().version();

    environment_handle.set("RCODE__CONFIG_LOADER__PATH", path_string(&alias));
    let outcome = reloader
        .reload_now()
        .await
        .expect("a symlink alias is a valid but restart-pending desired path");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, active_version);
    assert_eq!(outcome.pending_paths.len(), 1);
    assert_eq!(demo_value(&harness).as_deref(), Some("a"));
    assert_eq!(
        active_path(&harness).as_deref(),
        Some(a.as_path()),
        "the reader and watcher stay on the active file"
    );
    let loader: ConfigLoaderConfig = harness
        .scope
        .config()
        .section("config_loader")
        .expect("deserialize loader settings")
        .expect("loader settings present");
    assert_eq!(
        loader.path.as_deref(),
        Some(a.as_path()),
        "the effective snapshot retains the active path"
    );
    let event = recv_event(&mut restart).await;
    assert_eq!(event.payload.pending_paths.len(), 1);
    let no_reload = tokio::time::timeout(Duration::from_millis(200), reloaded.recv()).await;
    assert!(
        no_reload.is_err(),
        "a pending path does not change the effective snapshot"
    );
}

#[tokio::test]
async fn hot_watch_toggle_drops_and_restarts_without_replay() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(
        &config_path,
        "[demo]\nvalue = \"one\"\n\n[config_loader]\nwatch_enabled = true\ndebounce_ms = 100\n",
    );
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let harness = init_harness(environment, json!({}), true).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher starts enabled");
    let active_version = harness.scope.config().version();

    write_file(
        &config_path,
        "[demo]\nvalue = \"disabled\"\n\n[config_loader]\nwatch_enabled = false\ndebounce_ms = 100\n",
    );
    let (disabled_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "disabled").await;
    assert!(disabled_version > active_version);
    wait_for_watcher(&harness, false).await;
    assert!(
        !has_watcher(&harness),
        "committing false drops the active watcher"
    );

    write_file(
        &config_path,
        "[demo]\nvalue = \"hidden-a\"\n\n[config_loader]\nwatch_enabled = false\ndebounce_ms = 100\n",
    );
    let hidden_auto = tokio::time::timeout(Duration::from_secs(2), reloaded.recv()).await;
    assert!(
        hidden_auto.is_err(),
        "disabled watcher must not observe sentinel A within the 2s negative window"
    );
    assert!(!has_watcher(&harness));
    assert!(!harness.extension.core.debounce_scheduled.load(Ordering::SeqCst));

    let outcome = reloader
        .reload_now()
        .await
        .expect("explicit reload still works while disabled");
    assert_eq!(demo_value(&harness).as_deref(), Some("hidden-a"));
    assert!(outcome.version > disabled_version);
    let hidden_a_version = outcome.version;
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, hidden_a_version);

    write_file(
        &config_path,
        "[demo]\nvalue = \"hidden-b\"\n\n[config_loader]\nwatch_enabled = true\ndebounce_ms = 100\n",
    );
    let hidden_auto = tokio::time::timeout(Duration::from_secs(2), reloaded.recv()).await;
    assert!(
        hidden_auto.is_err(),
        "a second disabled-period edit must also stay unobserved"
    );
    assert!(!has_watcher(&harness));

    // Commit the hot enable without reading the file, leaving hidden B unreplayed.
    let mut candidate = harness.scope.config().document().clone();
    candidate
        .get_mut("config_loader")
        .and_then(Value::as_object_mut)
        .expect("config_loader section")
        .insert("watch_enabled".to_string(), json!(true));
    let outcome = harness_source_authority(&harness)
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("commit the hot watch enable");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert!(outcome.version > hidden_a_version);
    assert_eq!(
        demo_value(&harness).as_deref(),
        Some("hidden-a"),
        "enabling the watcher does not replay hidden B"
    );
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, outcome.version);
    wait_for_watcher(&harness, true).await;
    let enabled_version = outcome.version;

    let replayed = tokio::time::timeout(Duration::from_secs(2), reloaded.recv()).await;
    assert!(
        replayed.is_err(),
        "the fresh watcher must not replay hidden B within the 2s negative window"
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("hidden-a"));
    assert_eq!(harness.scope.config().version(), enabled_version);

    let outcome = reloader
        .reload_now()
        .await
        .expect("explicit reload applies hidden B after enable");
    assert_eq!(demo_value(&harness).as_deref(), Some("hidden-b"));
    assert!(outcome.version > enabled_version);
    let hidden_b_version = outcome.version;
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, hidden_b_version);

    write_file(
        &config_path,
        "[demo]\nvalue = \"watched-c\"\n\n[config_loader]\nwatch_enabled = true\ndebounce_ms = 100\n",
    );
    let (watched_version, _) =
        wait_for_demo_value(&harness, &mut reloaded, "watched-c").await;
    assert!(
        watched_version > hidden_b_version,
        "the enabled watcher observes the next edit"
    );

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn pending_debounce_keeps_old_interval_across_hot_debounce_change() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(
        &config_path,
        "[demo]\nvalue = \"one\"\n\n[config_loader]\nwatch_enabled = true\ndebounce_ms = 1000\n",
    );
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let harness = init_harness(environment, json!({}), false).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let task = start_run(&harness).await;

    write_file(
        &config_path,
        "[demo]\nvalue = \"pending\"\n\n[config_loader]\nwatch_enabled = true\ndebounce_ms = 3000\n",
    );
    wait_for_debounce(&harness).await;

    let mut candidate = harness.scope.config().document().clone();
    candidate
        .get_mut("config_loader")
        .and_then(Value::as_object_mut)
        .expect("config_loader section")
        .insert("debounce_ms".to_string(), json!(3000));
    harness_source_authority(&harness)
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("programmatic debounce-only commit");

    let (_, observed) = tokio::time::timeout(
        Duration::from_secs(3),
        wait_for_demo_value(&harness, &mut reloaded, "pending"),
    )
    .await
    .expect("pending event uses its original debounce interval");
    assert!(observed >= 1);

    write_file(
        &config_path,
        "[demo]\nvalue = \"after\"\n\n[config_loader]\nwatch_enabled = true\ndebounce_ms = 3000\n",
    );
    wait_for_debounce(&harness).await;
    let early = tokio::time::timeout(Duration::from_millis(1500), reloaded.recv()).await;
    assert!(early.is_err(), "new debounce must delay the next event");
    let _ = tokio::time::timeout(
        Duration::from_secs(8),
        wait_for_demo_value(&harness, &mut reloaded, "after"),
    )
    .await
    .expect("later event uses the committed debounce interval");

    stop_run(&harness, task).await;
}

#[test]
fn config_section_defaults_and_partial_overrides_deserialize() {
    let defaults = ConfigLoaderConfig::default();
    assert!(defaults.path.is_none());
    assert!(defaults.watch_enabled);
    assert_eq!(defaults.debounce_ms, 200);
    assert_eq!(defaults.env_prefix, "RCODE__");

    let partial: ConfigLoaderConfig =
        serde_json::from_value(json!({ "debounce_ms": 50 })).expect("partial section");
    assert!(partial.watch_enabled);
    assert_eq!(partial.debounce_ms, 50);
    assert_eq!(partial.env_prefix, "RCODE__");

    let error = merge::loader_config_from(
        &document(json!({ "config_loader": "not-a-table" })),
        &ConfigResolutionContext::new(None),
    )
    .expect_err("malformed loader section is rejected");
    assert!(matches!(error, CoreError::Config(_)));
}

#[test]
fn env_prefix_extraction_uses_only_the_prefix_field() {
    let malformed_other_field = document(json!({
        "config_loader": { "env_prefix": "MYAPP__", "debounce_ms": "invalid" }
    }));
    assert_eq!(
        merge::env_prefix_from(&malformed_other_field).expect("prefix is readable"),
        "MYAPP__"
    );

    assert_eq!(
        merge::env_prefix_from(&document(json!({ "config_loader": "not-a-table" })))
            .expect("non-object section falls back to the default prefix until env repair"),
        "RCODE__"
    );
    assert!(
        merge::env_prefix_from(&document(json!({
            "config_loader": { "env_prefix": 5 }
        })))
        .is_err(),
        "a non-string prefix is rejected before env merging"
    );
}

#[test]
fn loader_settings_apply_strict_duration_forms() {
    let context = ConfigResolutionContext::new(None);
    for (raw, expected) in [
        (json!(20), 20u64),
        (json!("20ms"), 20u64),
        (json!("1s"), 1_000u64),
        (json!("2m"), 120_000u64),
        (json!("1h"), 3_600_000u64),
        (json!("1d"), 86_400_000u64),
    ] {
        let config = merge::loader_config_from(
            &document(json!({ "config_loader": { "debounce_ms": raw } })),
            &context,
        )
        .expect("strict duration form resolves");
        assert_eq!(config.debounce_ms, expected);
    }

    for raw in [
        json!("1.5s"),
        json!("1 s"),
        json!("+1s"),
        json!("1S"),
        json!("1x"),
        json!("20"),
        json!("1d2h"),
        json!(-1),
    ] {
        assert!(
            merge::loader_config_from(
                &document(json!({ "config_loader": { "debounce_ms": raw } })),
                &context,
            )
            .is_err(),
            "a malformed or unsupported duration was accepted"
        );
    }
}

#[tokio::test]
async fn duration_strings_are_validated_before_commit() {
    let harness = init_harness(
        MapEnvironment::new(),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let mut candidate = harness.scope.config().document().clone();
    candidate
        .get_mut("config_loader")
        .and_then(Value::as_object_mut)
        .expect("config_loader section")
        .insert("debounce_ms".to_string(), json!("19ms"));
    let error = harness_source_authority(&harness)
        .propose_reload(&harness.scope, candidate)
        .await
        .expect_err("a duration below the floor is rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "config_loader");
            assert_eq!(reason.field(), "debounce_ms");
            assert_eq!(reason.code(), "range");
            assert!(reason.guidance().contains("at least 20ms"));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }

    let harness = init_harness(
        MapEnvironment::new(),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": "50ms" } }),
        false,
    )
    .await;
    let resolved = merge::loader_config_from(
        harness.scope.config().document(),
        &ConfigResolutionContext::new(None),
    )
    .expect("committed duration string resolves");
    assert_eq!(resolved.debounce_ms, 50);
}

#[tokio::test]
async fn preset_tilde_selector_expands_for_reading_but_stays_raw_in_snapshot() {
    let directory = TempDir::new().expect("unique temporary directory");
    let home = directory.path().join("home");
    std::fs::create_dir_all(&home).expect("create injected home");
    let config_path = home.join("selected.toml");
    write_file(&config_path, "[demo]\nvalue = \"tilde\"\n");
    let environment = MapEnvironment::new().with(super::HOME_ENV, path_string(&home));
    let preset = json!({
        "config_loader": {
            "path": "~/selected.toml",
            "watch_enabled": false,
            "debounce_ms": "1s"
        }
    });

    let harness = init_harness(environment, preset, false).await;
    assert_eq!(demo_value(&harness).as_deref(), Some("tilde"));
    assert_eq!(active_path(&harness).as_deref(), Some(config_path.as_path()));
    let snapshot = harness.scope.config();
    let raw_path = snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("path"))
        .and_then(Value::as_str);
    assert_eq!(raw_path, Some("~/selected.toml"));
    let raw_debounce = snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("debounce_ms"))
        .and_then(Value::as_str);
    assert_eq!(raw_debounce, Some("1s"), "raw duration representation is preserved");
    let resolved = merge::loader_config_from(
        snapshot.document(),
        &ConfigResolutionContext::new(Some(home)),
    )
    .expect("resolved loader settings");
    assert_eq!(resolved.path.as_deref(), Some(config_path.as_path()));
    assert_eq!(resolved.debounce_ms, 1_000);
}

#[tokio::test]
async fn tilde_selector_requires_home_before_startup_commit() {
    let error = try_init(
        MapEnvironment::new(),
        json!({
            "config_loader": {
                "path": "~/selected.toml",
                "watch_enabled": false,
                "debounce_ms": 20
            }
        }),
    )
    .await
    .expect_err("a tilde selector requires the injected home");
    match error {
        CoreError::Config(reason) => {
            assert!(reason.contains("config_loader.path"));
            assert!(!reason.contains("selected.toml"));
        }
        other => panic!("expected CoreError::Config, got {other:?}"),
    }
}

#[test]
fn configured_path_extraction_uses_only_the_path_field() {
    let context = ConfigResolutionContext::new(None);
    let mixed = document(json!({
        "config_loader": { "path": "/tmp/rcode.toml", "debounce_ms": "invalid" }
    }));
    let selected = merge::configured_path_from(&mixed, &context)
        .expect("path is readable")
        .expect("configured path present");
    assert_eq!(selected.raw, PathBuf::from("/tmp/rcode.toml"));
    assert_eq!(selected.resolved, PathBuf::from("/tmp/rcode.toml"));
    assert!(merge::configured_path_from(
        &document(json!({ "config_loader": "not-a-table" })),
        &context,
    )
    .expect("non-object section has no configured path")
    .is_none());
    assert!(
        merge::configured_path_from(
            &document(json!({ "config_loader": { "path": 5 } })),
            &context,
        )
        .is_err(),
        "a non-string path is rejected before env merging"
    );
}

#[test]
fn path_comparator_is_schema_normalized_and_lexical() {
    let path = ConfigPath::new(["config_loader", "path"]).expect("config path");
    let compare = |active: Value, desired: Value| {
        super::compare_path_setting(&document(active), &document(desired), &path)
            .expect("path values normalize")
    };

    assert!(compare(
        json!({}),
        json!({ "config_loader": { "path": null } })
    ));
    assert!(compare(
        json!({ "config_loader": {} }),
        json!({ "config_loader": { "path": null } })
    ));
    assert!(compare(
        json!({ "config_loader": { "path": "/tmp/rcode/a.toml" } }),
        json!({ "config_loader": { "path": "/tmp/rcode//a.toml" } })
    ));
    assert!(compare(
        json!({ "config_loader": { "path": "/tmp/rcode/a.toml" } }),
        json!({ "config_loader": { "path": "/tmp/rcode/./a.toml" } })
    ));
    assert!(!compare(
        json!({ "config_loader": { "path": "/tmp/rcode/a.toml" } }),
        json!({ "config_loader": { "path": "/tmp/rcode/../rcode/a.toml" } })
    ));
    assert!(!compare(
        json!({ "config_loader": { "path": "/tmp/rcode/alias.toml" } }),
        json!({ "config_loader": { "path": "/tmp/rcode/real.toml" } })
    ));
    assert!(
        !compare(json!({}), json!({ "config_loader": { "path": "" } })),
        "an explicit empty path is distinct from no path"
    );
    assert!(
        !compare(
            json!({}),
            json!({ "config_loader": { "path": "/tmp/rcode/a.toml" } })
        ),
        "an explicit path is distinct from no path"
    );
    assert!(!compare(
        json!({ "config_loader": { "path": null } }),
        json!({ "config_loader": { "path": "" } })
    ));

    let mut invalid_paths = vec![
        "file/".to_string(),
        "directory/.".to_string(),
        "directory/..".to_string(),
    ];
    if cfg!(windows) {
        invalid_paths.extend([
            "file\\".to_string(),
            r"directory\.".to_string(),
            r"directory\..".to_string(),
        ]);
    }
    for invalid in invalid_paths {
        let error = super::compare_path_setting(
            &document(json!({ "config_loader": { "path": "/tmp/rcode/a.toml" } })),
            &document(json!({ "config_loader": { "path": invalid.clone() } })),
            &path,
        )
        .expect_err("directory-shaped paths are rejected before lexical comparison");
        assert!(
            error.to_string().contains("config_loader.path")
                && !error.to_string().contains(&invalid),
            "path rejection names only the static field"
        );
    }

    let error = super::compare_path_setting(
        &document(json!({ "config_loader": { "path": 5 } })),
        &document(json!({})),
        &path,
    )
    .expect_err("a non-string path is rejected");
    assert!(
        error.to_string().contains("config_loader.path")
            && !error.to_string().contains('5'),
        "comparator errors name the path but never echo values"
    );
}

#[tokio::test]
async fn selector_path_shape_preflight_preserves_valid_lexical_paths() {
    let context = ConfigResolutionContext::new(None);
    for raw in [
        "file.toml",
        "directory/./file.toml",
        "directory/../file.toml",
        "directory//file.toml",
    ] {
        let selected = super::selected_environment_path(
            &MapEnvironment::new().with(super::CONFIG_PATH_ENV, raw),
            &context,
            super::CONFIG_PATH_ENV,
        )
        .expect("valid selector spelling resolves")
        .expect("nonempty selector selects a path");
        assert_eq!(selected.raw, PathBuf::from(raw));
        assert_eq!(selected.resolved, PathBuf::from(raw));
    }

    let mut invalid_paths = vec![
        "file/".to_string(),
        "directory/.".to_string(),
        "directory/..".to_string(),
    ];
    if cfg!(windows) {
        invalid_paths.extend([
            "file\\".to_string(),
            r"directory\.".to_string(),
            r"directory\..".to_string(),
        ]);
    }
    for raw in invalid_paths.iter().cloned() {
        let error = super::selected_environment_path(
            &MapEnvironment::new().with(super::CONFIG_PATH_ENV, raw.clone()),
            &context,
            super::CONFIG_PATH_ENV,
        )
        .expect_err("directory-shaped selectors are rejected before file access");
        assert_eq!(error.owner(), "config_loader");
        assert_eq!(error.field(), "path");
        assert_eq!(error.code(), "shape");
        let rendered = error.to_string();
        assert!(rendered.contains("config_loader.path"));
        assert!(!rendered.contains(&raw));

        let preset_path = document(json!({ "config_loader": { "path": raw } }));
        assert!(
            merge::configured_path_from(&preset_path, &context).is_err(),
            "preset selector paths are preflighted too"
        );
        let candidate = document(json!({
            "config_loader": {
                "path": raw.clone(),
                "watch_enabled": false,
                "debounce_ms": 20
            }
        }));
        assert!(
            merge::loader_config_from(&candidate, &context).is_err(),
            "candidate paths are rejected before comparator equivalence"
        );
        let startup_error = try_init(
            MapEnvironment::new().with(super::CONFIG_PATH_ENV, raw.clone()),
            json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        )
        .await
        .expect_err("directory-shaped selector is rejected before file access");
        match startup_error {
            CoreError::Config(reason) => {
                assert!(reason.contains("path must identify a file"));
                assert!(!reason.contains(&raw));
            }
            other => panic!("expected value-free configuration error, got {other:?}"),
        }
    }
}


#[test]
fn toml_conversion_preserves_nested_values_and_datetimes() {
    let document = merge::parse_toml_document(
        r#"
title = "demo"
count = 3
ratio = 0.5
enabled = true
when = 2020-01-02T03:04:05Z
items = [1, 2, 3]
[owner]
name = "Ada"
"#,
    )
    .expect("valid TOML document");
    assert_eq!(document.get("title").and_then(Value::as_str), Some("demo"));
    assert_eq!(document.get("count").and_then(Value::as_i64), Some(3));
    assert_eq!(document.get("enabled").and_then(Value::as_bool), Some(true));
    assert!(
        document
            .get("when")
            .and_then(Value::as_str)
            .is_some_and(|value| value.starts_with("2020-01-02T03:04:05")),
        "TOML datetimes become canonical strings in JSON"
    );
    assert_eq!(document.get("items"), Some(&json!([1, 2, 3])));
    assert_eq!(
        document
            .get("owner")
            .and_then(|owner| owner.get("name"))
            .and_then(Value::as_str),
        Some("Ada")
    );
    assert!(merge::parse_toml_document("not = [valid").is_err());
}

#[test]
fn toml_path_detection_rejects_presence_only() {
    let parsed = merge::parse_toml_document(
        "[config_loader]\npath = \"anything.toml\"\ndebounce_ms = 100\n",
    )
    .expect("valid TOML");
    assert!(merge::toml_defines_path(&parsed));

    let parsed = merge::parse_toml_document("[config_loader]\ndebounce_ms = 100\n")
        .expect("valid TOML");
    assert!(!merge::toml_defines_path(&parsed));

    let parsed = merge::parse_toml_document("config_loader = \"not-a-table\"\n")
        .expect("valid TOML");
    assert!(!merge::toml_defines_path(&parsed));
}

#[test]
fn environment_path_override_detection_is_prefix_relative() {
    let default = vec![
        ("RCODE__CONFIG_LOADER__PATH".to_string(), "a".to_string()),
        ("RCODE__CONFIG_LOADER__PATH__NESTED".to_string(), "b".to_string()),
        ("RCODE__Config_Loader__Path".to_string(), "c".to_string()),
    ];
    assert!(
        merge::env_attempts_path_override(&default, "RCODE__"),
        "normal prefixed path spellings are rejected"
    );
    assert!(!merge::env_attempts_path_override(&default, "MYAPP__"));
    assert!(!merge::env_attempts_path_override(&default, ""));
}

#[test]
fn env_prefix_override_detection_is_prefix_relative() {
    let custom = vec![
        (
            "MYAPP__Config_Loader__Env_Prefix".to_string(),
            "OTHER__".to_string(),
        ),
        (
            "MYAPP__CONFIG_LOADER__ENV_PREFIX__NESTED".to_string(),
            "x".to_string(),
        ),
    ];
    assert!(
        merge::env_attempts_env_prefix_override(&custom, "MYAPP__"),
        "detection follows the configured prefix and ASCII case normalization"
    );
    assert!(!merge::env_attempts_env_prefix_override(&custom, "RCODE__"));
    assert!(!merge::env_attempts_env_prefix_override(&custom, ""));

    let default_prefixed = vec![(
        "RCODE__CONFIG_LOADER__ENV_PREFIX".to_string(),
        "OTHER__".to_string(),
    )];
    assert!(merge::env_attempts_env_prefix_override(
        &default_prefixed,
        "RCODE__"
    ));

    let allowed = vec![
        ("RCODE__DEMO__VALUE".to_string(), "ok".to_string()),
        (
            "RCODE__CONFIG_LOADER__ENV_PREFIX_EXTRA".to_string(),
            "allowed".to_string(),
        ),
        (
            "RCODE__CONFIG_LOADER____ENV_PREFIX".to_string(),
            "malformed".to_string(),
        ),
    ];
    assert!(
        !merge::env_attempts_env_prefix_override(&allowed, "RCODE__"),
        "other fields and malformed paths are not overrides"
    );
}

// ---------------------------------------------------------------------------------------
// CFG-ACC-15: graceful reload quiescence and fresh startup ownership
// ---------------------------------------------------------------------------------------

#[tokio::test]
async fn fresh_restart_uses_current_sources_and_quiesce_after_run_is_prompt() {
    let directory_a = TempDir::new().expect("unique temporary directory");
    let path_a = directory_a.path().join("rcode.toml");
    write_file(&path_a, "[demo]\nvalue = \"from-a\"\n");
    let directory_b = TempDir::new().expect("unique temporary directory");
    let path_b = directory_b.path().join("rcode.toml");
    write_file(&path_b, "[demo]\nvalue = \"from-b\"\n");

    let initial = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });

    let environment_a = MapEnvironment::new().with("RCODE_CONFIG", path_string(&path_a));
    let (_signal_a, signal_receiver_a) = mpsc::unbounded_channel();
    let extension_a = test_extension(environment_a, Some(signal_receiver_a));
    let engine = engine_with(Arc::clone(&extension_a), initial.clone());
    engine.init().await.expect("initialize engine");
    let root = engine.root_scope();
    assert_eq!(scope_demo_value(&root).as_deref(), Some("from-a"));

    root.request_shutdown();
    engine.run().await.expect("graceful drain completes");
    assert_eq!(root.config().version(), 1);
    assert_eq!(scope_demo_value(&root).as_deref(), Some("from-a"));

    // Every phase after the run task returned `Ok` stays prompt and side-effect free.
    for phase in [
        QuiescePhase::StopIngress,
        QuiescePhase::DrainProducers,
        QuiescePhase::DrainObservers,
    ] {
        tokio::time::timeout(Duration::from_secs(1), extension_a.quiesce(&root, phase))
            .await
            .expect("post-run quiesce phase must not block")
            .expect("post-run quiesce phase returns Ok");
    }
    let reloader = root
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    assert!(
        matches!(reloader.reload_now().await, Err(CoreError::Cancelled)),
        "a sealed loader rejects reloads even after shutdown"
    );
    assert_eq!(root.config().version(), 1);
    assert_eq!(scope_demo_value(&root).as_deref(), Some("from-a"));

    // A restart is an ordinary fresh startup: the prior effective document is not replayed.
    let environment_b = MapEnvironment::new().with("RCODE_CONFIG", path_string(&path_b));
    let extension_b = test_extension(environment_b, None);
    let engine_b = engine_with(extension_b, initial);
    engine_b.init().await.expect("fresh startup succeeds");
    let root_b = engine_b.root_scope();
    assert_eq!(
        scope_demo_value(&root_b).as_deref(),
        Some("from-b"),
        "restart must not replay the previous process's effective document"
    );
    assert_eq!(root_b.config().version(), 1);
    engine_b.shutdown().await.expect("shutdown second engine");
}

#[tokio::test]
async fn stop_ingress_keeps_manual_reload_admitted_through_drain_window() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"initial\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });
    let harness = init_harness(environment, preset, false).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let pending_before = harness.scope.config_store().pending_restart_paths();

    // StopIngress seals external ingress and returns promptly; the programmatic gate stays
    // open through the trusted-producer drain window.
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::StopIngress),
    )
    .await
    .expect("StopIngress must not wait on admitted reloads")
    .expect("StopIngress returns Ok");
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::DrainProducers),
    )
    .await
    .expect("DrainProducers must not wait on admitted reloads")
    .expect("DrainProducers returns Ok");

    // A real manual reload remains admitted after StopIngress and commits normally.
    write_file(&config_path, "[demo]\nvalue = \"manual\"\n");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let outcome = reloader
        .reload_now()
        .await
        .expect("a manual reload admitted in the drain window must commit");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, 2);
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("manual"));

    // DrainObservers installs the programmatic seal; no transaction is in flight, so it
    // returns promptly.
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::DrainObservers),
    )
    .await
    .expect("DrainObservers must not wait for settled reloads")
    .expect("DrainObservers returns Ok");

    // The final seal rejects every later reload before reading the (now invalid) file, with no
    // version/snapshot/pending/event side effect.
    write_file(&config_path, "this is not = valid toml [");
    let error = reloader
        .reload_now()
        .await
        .expect_err("the sealed programmatic gate rejects reload_now");
    assert!(matches!(error, CoreError::Cancelled), "{error:?}");
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("manual"));
    assert_eq!(
        harness.scope.config_store().pending_restart_paths(),
        pending_before,
        "a refused reload must not change the pending restart-required set"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(250), reloaded.recv())
            .await
            .is_err(),
        "a refused reload must not publish config.reloaded"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), failed.recv())
            .await
            .is_err(),
        "a refused reload must not publish config.reload.failed"
    );
}

#[tokio::test]
async fn drain_observers_awaits_a_stalled_admitted_reload_then_seals() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"initial\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 }
    });
    let harness = init_harness(environment, preset, false).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");

    let gate = Arc::new(ReloadGate::default());
    let hook_gate = Arc::clone(&gate);
    harness
        .scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 5, move |_scope, payload| {
            let gate = Arc::clone(&hook_gate);
            Box::pin(async move {
                let blocked = payload
                    .candidate
                    .raw_section("demo")
                    .and_then(|section| section.get("value"))
                    .and_then(Value::as_str)
                    == Some("blocked");
                if blocked {
                    gate.entered.notify_one();
                    gate.release.notified().await;
                }
                Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
            })
        })
        .expect("register gated validator");

    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    write_file(&config_path, "[demo]\nvalue = \"blocked\"\n");
    let reload_task = tokio::spawn(async move { reloader.reload_now().await });
    gate.entered.notified().await;

    // StopIngress and DrainProducers both return promptly while the admitted reload is
    // stalled; neither may wait for it or cancel it.
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::StopIngress),
    )
    .await
    .expect("StopIngress must not wait on an admitted reload")
    .expect("StopIngress returns Ok");
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::DrainProducers),
    )
    .await
    .expect("DrainProducers must not wait on an admitted reload")
    .expect("DrainProducers returns Ok");

    let extension = Arc::clone(&harness.extension);
    let scope = harness.scope.clone();
    let mut drain_task = tokio::spawn(async move {
        extension.quiesce(&scope, QuiescePhase::DrainObservers).await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !super::lock(&harness.extension.core.state).reload_gate_closed {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("DrainObservers installs the programmatic seal");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut drain_task)
            .await
            .is_err(),
        "DrainObservers must await the stalled admitted reload"
    );

    // Once the seal is installed, a concurrent reload_now is refused without touching the
    // file or the effective snapshot even while the earlier reload is still stalled.
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let error = tokio::time::timeout(Duration::from_secs(1), reloader.reload_now())
        .await
        .expect("a post-seal reload must not enter the gated transaction")
        .expect_err("a post-seal reload is refused");
    assert!(matches!(error, CoreError::Cancelled), "{error:?}");
    assert_eq!(harness.scope.config().version(), 1);
    assert_eq!(demo_value(&harness).as_deref(), Some("initial"));

    gate.release.notify_one();
    let outcome = reload_task
        .await
        .expect("reload task does not panic")
        .expect("admitted reload commits");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    drain_task
        .await
        .expect("drain task does not panic")
        .expect("DrainObservers returns Ok");

    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, 2);
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("blocked"));

    // Post-seal reloads stay refused with an unchanged effective snapshot and no event.
    write_file(&config_path, "[demo]\nvalue = \"after-seal\"\n");
    let error = reloader
        .reload_now()
        .await
        .expect_err("the sealed loader rejects reload_now");
    assert!(matches!(error, CoreError::Cancelled), "{error:?}");
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("blocked"));
    assert!(
        tokio::time::timeout(Duration::from_millis(250), reloaded.recv())
            .await
            .is_err(),
        "no config.reloaded may follow the programmatic seal"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), failed.recv())
            .await
            .is_err(),
        "a refused reload is not a reload failure"
    );
}

#[tokio::test]
async fn stop_ingress_drops_watcher_clears_debounce_and_ignores_late_ingress() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"one\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": true, "debounce_ms": 5000 }
    });
    let harness = init_harness(environment, preset, true).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");

    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher is installed");
    let initial_version = harness.scope.config().version();

    write_file(&config_path, "[demo]\nvalue = \"pending\"\n");
    wait_for_debounce(&harness).await;
    harness
        .extension
        .quiesce(&harness.scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress returns Ok");
    assert!(!has_watcher(&harness), "StopIngress drops the native watcher");
    assert!(
        super::lock(&harness.extension.core.state)
            .debounce_deadline
            .is_none(),
        "StopIngress clears the pending debounce deadline before returning"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while harness
            .extension
            .core
            .debounce_scheduled
            .load(Ordering::SeqCst)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("StopIngress clears the pending debounce deadline");

    // A post-latch edit must not be observed by any surviving watcher.
    write_file(&config_path, "[demo]\nvalue = \"after-latch\"\n");

    // The injected SIGHUP stand-in may already be disconnected; either way it must not reload.
    if let Some(signal) = harness.signal.as_ref() {
        let _ = signal.send(());
    }

    // A hot settings change committed before the run loop observes the latch must not revive
    // filesystem ingress.
    let mut candidate = harness.scope.config().document().clone();
    let section = candidate
        .get_mut("config_loader")
        .and_then(Value::as_object_mut)
        .expect("config_loader section in the active snapshot");
    section.insert("watch_enabled".to_string(), Value::Bool(true));
    section.insert("debounce_ms".to_string(), json!(21));
    harness_source_authority(&harness)
        .propose_reload(&harness.scope, candidate)
        .await
        .expect("commit hot settings after the latch");
    let hot_version = harness.scope.config().version();
    assert!(hot_version > initial_version);
    let event = recv_event(&mut reloaded).await;
    assert_eq!(
        event.payload.new_version, hot_version,
        "the hot settings commit is the only expected reload event"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if super::lock(&harness.extension.core.state).settings.debounce_ms == 21 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("run loop observes the hot settings change");
    assert!(
        !has_watcher(&harness),
        "a late watch_enabled = true must not start a watcher after StopIngress"
    );

    // Neither the pending pre-latch edit, the post-latch signal, nor the hot re-enable may
    // produce a reload or an event.
    assert!(
        tokio::time::timeout(Duration::from_millis(1500), reloaded.recv())
            .await
            .is_err(),
        "no watcher-driven reload may follow StopIngress"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), failed.recv())
            .await
            .is_err(),
        "quiescence itself is not a reload failure"
    );
    assert_eq!(harness.scope.config().version(), hot_version);
    assert_eq!(demo_value(&harness).as_deref(), Some("one"));

    stop_run(&harness, task).await;
}

#[tokio::test]
async fn drain_observers_awaits_a_watcher_reload_admitted_before_stop_ingress() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = \"one\"\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let preset = json!({
        "config_loader": { "watch_enabled": true, "debounce_ms": 20 }
    });
    let harness = init_harness(environment, preset, false).await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");

    let gate = Arc::new(ReloadGate::default());
    let hook_gate = Arc::clone(&gate);
    harness
        .scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 5, move |_scope, payload| {
            let gate = Arc::clone(&hook_gate);
            Box::pin(async move {
                let blocked = payload
                    .candidate
                    .raw_section("demo")
                    .and_then(|section| section.get("value"))
                    .and_then(Value::as_str)
                    == Some("blocked");
                if blocked {
                    gate.entered.notify_one();
                    gate.release.notified().await;
                }
                Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
            })
        })
        .expect("register gated validator");

    let task = start_run(&harness).await;
    assert!(has_watcher(&harness), "native watcher is installed");
    write_file(&config_path, "[demo]\nvalue = \"blocked\"\n");
    wait_for_debounce(&harness).await;
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("watcher reload reaches the gated validation");

    // The watcher transaction was admitted before the latch; StopIngress returns promptly
    // without cancelling it, and DrainProducers must not wait for it either.
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::StopIngress),
    )
    .await
    .expect("StopIngress must not wait on an admitted watcher reload")
    .expect("StopIngress returns Ok");
    assert!(!has_watcher(&harness), "StopIngress drops the native watcher");
    tokio::time::timeout(
        Duration::from_millis(200),
        harness
            .extension
            .quiesce(&harness.scope, QuiescePhase::DrainProducers),
    )
    .await
    .expect("DrainProducers must not wait on an admitted watcher reload")
    .expect("DrainProducers returns Ok");

    let extension = Arc::clone(&harness.extension);
    let scope = harness.scope.clone();
    let mut drain_task = tokio::spawn(async move {
        extension.quiesce(&scope, QuiescePhase::DrainObservers).await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !super::lock(&harness.extension.core.state).reload_gate_closed {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("DrainObservers installs the programmatic seal");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut drain_task)
            .await
            .is_err(),
        "DrainObservers must await the admitted watcher reload"
    );

    gate.release.notify_one();
    drain_task
        .await
        .expect("drain task does not panic")
        .expect("DrainObservers returns Ok");
    let event = recv_event(&mut reloaded).await;
    assert_eq!(event.payload.new_version, 2);
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("blocked"));

    // A post-latch edit never reaches a watcher-driven reload.
    write_file(&config_path, "[demo]\nvalue = \"after-latch\"\n");
    assert!(
        tokio::time::timeout(Duration::from_millis(500), reloaded.recv())
            .await
            .is_err(),
        "no watcher-driven reload may follow the external ingress latch"
    );
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("blocked"));

    stop_run(&harness, task).await;
}

#[test]
fn environment_overrides_are_schema_agnostic_and_secret_safe() {
    let mut document = ConfigDocument::new();
    let variables = vec![
        ("RCODE__DEMO__ENABLED".to_string(), "true".to_string()),
        ("RCODE__DEMO__LIMIT".to_string(), "5".to_string()),
        (
            "RCODE__DEMO__NESTED__LABEL".to_string(),
            "\"quoted\"".to_string(),
        ),
        ("RCODE__DEMO__PLAIN__TEXT".to_string(), "plain".to_string()),
        (
            "RCODE__DEMO__OBJECT".to_string(),
            "{\"a\":1}".to_string(),
        ),
        ("OPENAI_API_KEY".to_string(), "sk-secret".to_string()),
        ("RCODE__INVALID".to_string(), "ignored".to_string()),
    ];
    let _ = merge::apply_env_overrides_with_assignments(&mut document, &variables, "RCODE__");
    let demo = document
        .get("demo")
        .and_then(Value::as_object)
        .expect("demo namespace");
    assert_eq!(demo.get("enabled").and_then(Value::as_bool), Some(true));
    assert_eq!(demo.get("limit").and_then(Value::as_i64), Some(5));
    assert_eq!(
        demo.get("nested")
            .and_then(|nested| nested.get("label"))
            .and_then(Value::as_str),
        Some("quoted")
    );
    assert_eq!(
        demo.get("plain").and_then(|plain| plain.get("text")),
        Some(&json!("plain"))
    );
    assert_eq!(demo.get("object"), Some(&json!({"a": 1})));
    assert!(!document.contains_key("OPENAI_API_KEY"));
    assert!(!document.contains_key("invalid"));

    // An empty prefix must never copy the whole environment into configuration.
    let mut untouched = ConfigDocument::new();
    let _ = merge::apply_env_overrides_with_assignments(&mut untouched, &variables, "");
    assert!(untouched.is_empty());
}

// ---------------------------------------------------------------------------------------
// CFG-ACC-16: universal command value resolution
// ---------------------------------------------------------------------------------------

const TEST_RUNNER_SECRET_OUTPUT: &str = "runner-private-output";

#[derive(Default)]
struct TestCommandRunner {
    calls: AtomicUsize,
}

impl TestCommandRunner {
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl CommandRunner for TestCommandRunner {
    async fn run(&self, command: &str) -> CoreResult<String> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if command == "failing-secret-command" {
            return Err(CoreError::Config(format!(
                "{TEST_RUNNER_SECRET_OUTPUT} from command '{command}'"
            )));
        }
        Ok(format!("{command}-output-{call}"))
    }
}

async fn init_harness_with_command_runner(
    environment: MapEnvironment,
    preset: Value,
    defaults: Option<Value>,
    command_runner: Arc<dyn CommandRunner>,
) -> Harness {
    let core = LoaderCore::for_test_with_runner(Arc::new(environment), None, command_runner);
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(core),
    });
    let engine = engine_with_config_loader_extensions(Arc::clone(&extension), preset, None);
    let scope = engine.root_scope();
    if let Some(defaults) = defaults {
        scope
            .register_service::<PresetDefaults>(Arc::new(PresetDefaults::new(document(defaults))))
            .expect("register PresetDefaults");
    }
    engine.init().await.expect("config loader init");
    Harness {
        extension,
        scope,
        signal: None,
        _public_owner: None,
    }
}

async fn try_init_with_command_runner(
    environment: MapEnvironment,
    preset: Value,
    command_runner: Arc<dyn CommandRunner>,
) -> CoreResult<()> {
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(LoaderCore::for_test_with_runner(
            Arc::new(environment),
            None,
            command_runner,
        )),
    });
    engine_with_config_loader_extensions(extension, preset, None)
        .init()
        .await
}

fn command_snapshot_string(scope: &Scope, path: &[&str]) -> Option<String> {
    let config = scope.config();
    let mut value = config.document().get(*path.first()?)?;
    for segment in path.iter().skip(1) {
        value = value.get(*segment)?;
    }
    value.as_str().map(str::to_owned)
}

fn command_snapshot_array_string(scope: &Scope, path: &[&str], index: usize) -> Option<String> {
    let config = scope.config();
    let mut value = config.document().get(*path.first()?)?;
    for segment in path.iter().skip(1) {
        value = value.get(*segment)?;
    }
    value.as_array()?.get(index)?.as_str().map(str::to_owned)
}

#[tokio::test]
async fn command_values_resolve_across_layers_cache_and_reload() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(
        &config_path,
        r#"[demo]
toml_value = '!toml-command'
env_value = '!file-env-command'
nested = { value = '!nested-command' }
items = ['!array-command', '\!literal', '\\!stays', '\\\!triple', '\\server\share', '\n']
"#,
    );
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__ENV_VALUE", "!environment-command");
    let preset = json!({
        "config_loader": { "watch_enabled": false, "debounce_ms": 20 },
        "demo": { "preset_value": "!preset-command" }
    });
    let defaults = json!({ "demo": { "default_value": "!default-command" } });
    let runner = Arc::new(TestCommandRunner::default());
    let harness = init_harness_with_command_runner(
        environment,
        preset,
        Some(defaults),
        runner.clone(),
    )
    .await;

    let before = [
        command_snapshot_string(&harness.scope, &["demo", "default_value"])
            .expect("preset default command result"),
        command_snapshot_string(&harness.scope, &["demo", "toml_value"])
            .expect("TOML command result"),
        command_snapshot_string(&harness.scope, &["demo", "nested", "value"])
            .expect("nested command result"),
        command_snapshot_array_string(&harness.scope, &["demo", "items"], 0)
            .expect("array command result"),
        command_snapshot_string(&harness.scope, &["demo", "preset_value"])
            .expect("preset override command result"),
        command_snapshot_string(&harness.scope, &["demo", "env_value"])
            .expect("environment command result"),
    ];
    assert!(before[0].starts_with("default-command-output-"));
    assert!(before[1].starts_with("toml-command-output-"));
    assert!(before[2].starts_with("nested-command-output-"));
    assert!(before[3].starts_with("array-command-output-"));
    assert!(before[4].starts_with("preset-command-output-"));
    assert!(before[5].starts_with("environment-command-output-"));
    assert_eq!(runner.calls(), 6);
    assert_eq!(
        command_snapshot_array_string(&harness.scope, &["demo", "items"], 1).as_deref(),
        Some("!literal")
    );
    assert_eq!(
        command_snapshot_array_string(&harness.scope, &["demo", "items"], 2).as_deref(),
        Some("\\!stays")
    );
    assert_eq!(
        command_snapshot_array_string(&harness.scope, &["demo", "items"], 3).as_deref(),
        Some("\\\\!triple")
    );
    assert_eq!(
        command_snapshot_array_string(&harness.scope, &["demo", "items"], 4).as_deref(),
        Some("\\\\server\\share")
    );
    assert_eq!(
        command_snapshot_array_string(&harness.scope, &["demo", "items"], 5).as_deref(),
        Some("\\n")
    );

    for _ in 0..3 {
        assert_eq!(
            command_snapshot_string(&harness.scope, &["demo", "toml_value"]).as_deref(),
            Some(before[1].as_str())
        );
    }
    assert_eq!(runner.calls(), 6, "snapshot reads must not rerun commands");

    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let outcome = reloader.reload_now().await.expect("reload command values");
    assert_eq!(outcome.version, 2);
    assert_eq!(runner.calls(), 12);
    let after = [
        command_snapshot_string(&harness.scope, &["demo", "default_value"])
            .expect("reloaded preset default command result"),
        command_snapshot_string(&harness.scope, &["demo", "toml_value"])
            .expect("reloaded TOML command result"),
        command_snapshot_string(&harness.scope, &["demo", "nested", "value"])
            .expect("reloaded nested command result"),
        command_snapshot_array_string(&harness.scope, &["demo", "items"], 0)
            .expect("reloaded array command result"),
        command_snapshot_string(&harness.scope, &["demo", "preset_value"])
            .expect("reloaded preset override command result"),
        command_snapshot_string(&harness.scope, &["demo", "env_value"])
            .expect("reloaded environment command result"),
    ];
    for (old, new) in before.iter().zip(after.iter()) {
        assert_ne!(old, new, "reload must execute each command again");
    }
}

#[tokio::test]
async fn shell_command_runner_uses_shell_and_strips_only_line_endings() {
    let runner = ShellCommandRunner;
    #[cfg(windows)]
    let output = runner
        .run("echo quoted value")
        .await
        .expect("cmd shell command succeeds");
    #[cfg(not(windows))]
    let output = runner
        .run("printf '%s\\n' 'quoted value  ' | tr '[:lower:]' '[:upper:]'")
        .await
        .expect("sh pipeline succeeds");

    #[cfg(windows)]
    assert_eq!(output, "quoted value");
    #[cfg(not(windows))]
    assert_eq!(output, "QUOTED VALUE  ");

    #[cfg(not(windows))]
    assert_eq!(
        runner
            .run("printf 'val\\r\\n'")
            .await
            .expect("CRLF output succeeds"),
        "val"
    );

    #[cfg(not(windows))]
    {
        let invalid_utf8_command = "printf '\\377'";
        let error = runner
            .run(invalid_utf8_command)
            .await
            .expect_err("invalid UTF-8 stdout is rejected");
        assert!(matches!(&error, CoreError::Config(_)));
        assert!(!error.to_string().contains(invalid_utf8_command));
    }

    #[cfg(windows)]
    let failing_command = "echo private-output 1>&2 & echo private-error 1>&2 & exit /b 7";
    #[cfg(not(windows))]
    let failing_command = "printf private-output; printf private-error >&2; exit 7";
    let error = runner
        .run(failing_command)
        .await
        .expect_err("non-zero exit status is rejected");
    assert!(matches!(&error, CoreError::Config(_)));
    let diagnostic = error.to_string();
    assert!(!diagnostic.contains(failing_command));
    assert!(!diagnostic.contains("private-output"));
    assert!(!diagnostic.contains("private-error"));
}

#[tokio::test]
async fn command_resolution_rejects_empty_and_failed_commands_at_startup() {
    for (value, forbidden) in [
        ("!", "!"),
        ("!failing-secret-command", "failing-secret-command"),
    ] {
        let directory = TempDir::new().expect("unique temporary directory");
        let config_path = directory.path().join("rcode.toml");
        write_file(&config_path, &format!("[demo]\nvalue = '{value}'\n"));
        let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
        let runner = Arc::new(TestCommandRunner::default());
        let error = try_init_with_command_runner(
            environment,
            json!({ "config_loader": { "watch_enabled": false } }),
            runner.clone(),
        )
        .await
        .expect_err("invalid command value must reject startup");

        assert!(matches!(&error, CoreError::Config(_)));
        let diagnostic = error.to_string();
        assert!(diagnostic.contains("demo.value"));
        assert!(!diagnostic.contains(TEST_RUNNER_SECRET_OUTPUT));
        assert!(!diagnostic.contains(forbidden));
        assert_eq!(runner.calls(), if value == "!" { 0 } else { 1 });
    }
}

#[tokio::test]
async fn command_resolution_rejects_empty_and_failed_commands_on_reload() {
    for (value, forbidden) in [
        ("!", "!"),
        ("!failing-secret-command", "failing-secret-command"),
    ] {
        let directory = TempDir::new().expect("unique temporary directory");
        let config_path = directory.path().join("rcode.toml");
        write_file(&config_path, "[demo]\nvalue = 'active'\n");
        let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
        let runner = Arc::new(TestCommandRunner::default());
        let harness = init_harness_with_command_runner(
            environment,
            json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
            None,
            runner.clone(),
        )
        .await;
        let mut failed = harness
            .scope
            .event_bus()
            .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
            .expect("subscribe config.reload.failed");
        let reloader = harness
            .scope
            .require_service::<dyn ConfigReloader>()
            .expect("ConfigReloader service registered");

        write_file(&config_path, &format!("[demo]\nvalue = '{value}'\n"));
        let error = reloader
            .reload_now()
            .await
            .err()
            .expect("invalid command value must reject reload");
        let CoreError::ConfigReloadRejected { reason } = &error else {
            panic!("expected CoreError::ConfigReloadRejected");
        };
        assert_eq!(reason.owner(), "config_loader");
        assert_eq!(reason.field(), "command");
        if value == "!" {
            assert_eq!(reason.code(), "empty");
        } else {
            assert_eq!(reason.code(), "failed");
        }
        let diagnostic = error.to_string();
        assert!(!diagnostic.contains("demo.value"));
        assert!(!diagnostic.contains(TEST_RUNNER_SECRET_OUTPUT));
        assert!(!diagnostic.contains(forbidden));

        let event = recv_event(&mut failed).await;
        assert_eq!(event.payload.active_version, 1);
        assert_eq!(event.payload.reason, reason.to_string());
        assert!(!event.payload.reason.contains("demo.value"));
        assert!(!event.payload.reason.contains(TEST_RUNNER_SECRET_OUTPUT));
        assert!(!event.payload.reason.contains(forbidden));
        assert_eq!(harness.scope.config().version(), 1);
        assert_eq!(demo_value(&harness).as_deref(), Some("active"));
        assert_eq!(runner.calls(), if value == "!" { 0 } else { 1 });
    }
}

#[cfg(unix)]
#[tokio::test]
async fn command_timeout_rejects_startup_and_reload_without_disclosure() {
    let command = "printf private-command-output; exec sleep 30";

    let startup_directory = TempDir::new().expect("unique startup directory");
    let startup_path = startup_directory.path().join("rcode.toml");
    write_file(&startup_path, &format!("[demo]\nvalue = '!{command}'\n"));
    let startup_environment =
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&startup_path));
    let startup = try_init_with_command_runner(
        startup_environment,
        json!({ "config_loader": { "watch_enabled": false } }),
        Arc::new(ShellCommandRunner),
    );

    let reload_directory = TempDir::new().expect("unique reload directory");
    let reload_path = reload_directory.path().join("rcode.toml");
    write_file(&reload_path, "[demo]\nvalue = 'active'\n");
    let reload_environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&reload_path));
    let harness = init_harness_with_command_runner(
        reload_environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        None,
        Arc::new(ShellCommandRunner),
    )
    .await;
    let mut failed = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)
        .expect("subscribe config.reload.failed");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    write_file(&reload_path, &format!("[demo]\nvalue = '!{command}'\n"));

    let (startup_result, reload_result) = tokio::join!(startup, reloader.reload_now());
    let startup_error = startup_result.expect_err("timed-out startup command is rejected");
    assert!(matches!(&startup_error, CoreError::Config(_)));
    let startup_diagnostic = startup_error.to_string();
    assert!(startup_diagnostic.contains("demo.value"));
    assert!(!startup_diagnostic.contains(command));
    assert!(!startup_diagnostic.contains("private-command-output"));

    let reload_error = reload_result
        .err()
        .expect("timed-out reload command is rejected");
    let CoreError::ConfigReloadRejected { reason } = &reload_error else {
        panic!("expected CoreError::ConfigReloadRejected");
    };
    assert_eq!(reason.owner(), "config_loader");
    assert_eq!(reason.field(), "command");
    assert_eq!(reason.code(), "failed");
    let reload_diagnostic = reload_error.to_string();
    assert!(!reload_diagnostic.contains("demo.value"));
    assert!(!reload_diagnostic.contains(command));
    assert!(!reload_diagnostic.contains("private-command-output"));

    let event = recv_event(&mut failed).await;
    assert_eq!(event.payload.active_version, 1);
    assert_eq!(event.payload.reason, reason.to_string());
    assert!(!event.payload.reason.contains("demo.value"));
    assert!(!event.payload.reason.contains(command));
    assert!(!event.payload.reason.contains("private-command-output"));
    assert_eq!(harness.scope.config().version(), 1);
    assert_eq!(demo_value(&harness).as_deref(), Some("active"));
}

#[tokio::test]
async fn editor_overlay_survives_reload_and_rejected_command_stays_private() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\n");
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let runner = Arc::new(TestCommandRunner::default());
    let harness = init_harness_with_command_runner(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        None,
        runner.clone(),
    )
    .await;

    assert_editor_error(
        editor_set(&harness, "demo.value", "'!failing-secret-command'").await,
        EditorError::InvalidInput,
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("initial"));
    assert_eq!(editor(&harness).status().await.unwrap().save.unsaved_entries, 0);
    assert_save_status_paths(
        &editor(&harness).status().await.unwrap().save,
        &[],
        &[],
    );
    assert!(super::lock(&harness.extension.core.state).overlay.is_empty());
    assert_eq!(runner.calls(), 0, "new editor commands are rejected before resolution");

    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'temporary'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("temporary"));

    write_file(&config_path, "[demo]\nvalue = 'fresh source'\n");
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let reload = reloader
        .reload_now()
        .await
        .expect("manual reload rebuilds with the retained overlay");
    assert_eq!(reload.status, ConfigReloadStatus::Unchanged);
    assert_eq!(reload.version, 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("temporary"));

    assert_edit_outcome(
        editor_unset(&harness, "demo.value").await,
        ConfigReloadStatus::Applied,
        3,
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("fresh source"));
    assert_eq!(editor(&harness).status().await.unwrap().save.unsaved_entries, 0);
    assert_save_status_paths(
        &editor(&harness).status().await.unwrap().save,
        &[],
        &[],
    );
    assert_eq!(runner.calls(), 0);
}
#[tokio::test]
async fn editor_replies_correlate_admitted_mutations_but_not_previews() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    let mut activity = harness
        .scope
        .event_bus()
        .subscribe_observer(
            &rcode_protocol::topics::ACTIVITY_COMPLETED,
            ScopeFilter::Exact(harness.scope.id()),
        )
        .expect("activity observer subscribes");
    let service = editor(&harness);

    let empty = service.save(None, OperationSource::Internal).await;
    assert!(empty.operation_id.is_none());
    assert!(matches!(empty.outcome, Ok(SaveOutcome::NoEntries)));
    assert!(activity.drain_observer_snapshot().unwrap().is_empty());

    let set = service
        .set(
            "demo.value".to_string(),
            "'temporary'".to_string(),
            OperationSource::Internal,
        )
        .await;
    let set_id = set.operation_id.expect("admitted set returns its Loader ID");
    assert_eq!(
        set.outcome.expect("set succeeds").reload.status,
        ConfigReloadStatus::Applied
    );
    let completed = activity.drain_observer_snapshot().unwrap();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].payload.operation_id, set_id);
    assert_eq!(completed[0].payload.status, ActivityStatus::Succeeded);

    let unset = service
        .unset("demo.value".to_string(), OperationSource::Internal)
        .await;
    let unset_id = unset.operation_id.expect("admitted unset returns its Loader ID");
    assert_eq!(
        unset.outcome.expect("unset succeeds").reload.status,
        ConfigReloadStatus::Applied
    );
    let completed = activity.drain_observer_snapshot().unwrap();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].payload.operation_id, unset_id);
    assert_eq!(completed[0].payload.status, ActivityStatus::Succeeded);

    let set = service
        .set(
            "demo.value".to_string(),
            "'temporary'".to_string(),
            OperationSource::Internal,
        )
        .await;
    let set_id = set.operation_id.expect("admitted set returns its Loader ID");
    assert_eq!(
        set.outcome.expect("set succeeds").reload.status,
        ConfigReloadStatus::Applied
    );
    let completed = activity.drain_observer_snapshot().unwrap();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].payload.operation_id, set_id);

    let preview = service.save(None, OperationSource::Internal).await;
    assert!(preview.operation_id.is_none());
    let SaveOutcome::ConfirmationRequired {
        token,
        warnings,
        paths,
        masked_paths,
    } = preview.outcome.expect("unknown fields require confirmation")
    else {
        panic!("save preview requires confirmation");
    };
    assert_eq!(paths, vec![ConfigPath::new(["demo", "value"]).unwrap()]);
    assert!(masked_paths.is_empty());
    assert!(warnings.contains(&SaveWarning::UnknownSetting));
    assert!(activity.drain_observer_snapshot().unwrap().is_empty());

    let saved = service.save(Some(token), OperationSource::Internal).await;
    let save_id = saved.operation_id.expect("admitted save returns its Loader ID");
    assert!(matches!(
        saved.outcome.expect("confirmed save succeeds"),
        SaveOutcome::Saved {
            entry_count: 1,
            saved_but_masked: 0
        }
    ));
    let completed = activity.drain_observer_snapshot().unwrap();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].payload.operation_id, save_id);
    assert_eq!(completed[0].payload.status, ActivityStatus::Succeeded);
}

#[tokio::test]
async fn editor_mutations_publish_safe_source_attributed_success_noop_and_failure_messages() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\npoison = false\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    harness
        .scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 5, reject_poison)
        .expect("register validator");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation.message");
    let service = editor(&harness);
    let source = OperationSource::rpc();

    let set = service
        .set(
            "demo.value".to_string(),
            "'private-value'".to_string(),
            source,
        )
        .await;
    assert_edit_outcome(set.outcome, ConfigReloadStatus::Applied, 2);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.set");
    assert_eq!(message.payload.source, source);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert!(message.payload.content.contains("version 2"));
    assert!(!message.payload.content.contains("private-value"));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));

    let no_op = service
        .set(
            "demo.value".to_string(),
            "'private-value'".to_string(),
            source,
        )
        .await;
    assert_edit_outcome(no_op.outcome, ConfigReloadStatus::Unchanged, 2);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.set");
    assert_eq!(message.payload.source, source);
    assert_eq!(message.payload.status, ActivityStatus::NoOp);
    assert!(message.payload.content.contains("version 2"));
    assert!(!message.payload.content.contains("private-value"));

    let unset = service
        .unset("demo.value".to_string(), source)
        .await;
    assert_edit_outcome(unset.outcome, ConfigReloadStatus::Applied, 3);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.unset");
    assert_eq!(message.payload.source, source);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert!(message.payload.content.contains("version 3"));
    let save_source = OperationSource::cli(true);
    let saved_set = service
        .set(
            "demo.value".to_string(),
            "'private-save-value'".to_string(),
            save_source,
        )
        .await;
    assert_edit_outcome(saved_set.outcome, ConfigReloadStatus::Applied, 4);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.set");
    assert_eq!(message.payload.source, save_source);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert!(!message.payload.content.contains("private-save-value"));
    assert!(message.payload.content.contains("version 4"));

    let confirmation = expect_save_confirmation(
        service
            .save(None, save_source)
            .await
            .outcome
            .expect("save preview"),
        &[SaveWarning::UnknownSetting],
    );
    assert!(messages.drain_observer_snapshot().unwrap().is_empty());
    let saved = service.save(Some(confirmation), save_source).await;
    assert!(matches!(
        saved.outcome.expect("confirmed save succeeds"),
        SaveOutcome::Saved {
            entry_count: 1,
            saved_but_masked: 0,
        }
    ));
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.save");
    assert!(message.payload.operation_id.is_some());
    assert_eq!(message.payload.source, save_source);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert!(message.payload.content.contains("1"));
    assert!(message.payload.content.contains("version 4"));
    assert!(!message.payload.content.contains("private-save-value"));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));


    let failed = service
        .set("demo.poison".to_string(), "true".to_string(), source)
        .await;
    assert!(failed.outcome.is_err());
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.set");
    assert_eq!(message.payload.source, source);
    assert_eq!(message.payload.status, ActivityStatus::Failed);
    assert_eq!(
        message.payload.content,
        "Configuration edit failed: test_validator.poison: remove or change the rejected configuration value"
    );
    assert!(message.payload.content.contains("remove or change"));
    assert!(!message.payload.content.contains("test validator"));
    assert!(!message.payload.content.contains("demo.poison"));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));
}

#[tokio::test]
async fn editor_save_preflight_conflict_has_no_operation_id_or_completion() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    let mut activity = harness
        .scope
        .event_bus()
        .subscribe_observer(
            &rcode_protocol::topics::ACTIVITY_COMPLETED,
            ScopeFilter::Exact(harness.scope.id()),
        )
        .expect("activity observer subscribes");
    let service = editor(&harness);
    service
        .set(
            "demo.value".to_string(),
            "'temporary'".to_string(),
            OperationSource::Internal,
        )
        .await
        .outcome
        .expect("overlay edit succeeds");
    assert_eq!(activity.drain_observer_snapshot().unwrap().len(), 1);

    let external_file = "[demo]\nvalue = 'external'\n";
    write_file(&config_path, external_file);
    let conflict = service.save(None, OperationSource::Internal).await;
    assert!(conflict.operation_id.is_none());
    assert!(matches!(conflict.outcome, Err(EditorError::Conflict)));
    assert!(activity.drain_observer_snapshot().unwrap().is_empty());
}

#[tokio::test]
async fn admitted_confirmed_save_conflict_correlates_with_failed_activity() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    let mut activity = harness
        .scope
        .event_bus()
        .subscribe_observer(
            &rcode_protocol::topics::ACTIVITY_COMPLETED,
            ScopeFilter::Exact(harness.scope.id()),
        )
        .expect("activity observer subscribes");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation.message");
    let service = editor(&harness);
    service
        .set(
            "demo.value".to_string(),
            "'temporary'".to_string(),
            OperationSource::Internal,
        )
        .await
        .outcome
        .expect("overlay edit succeeds");
    assert_eq!(activity.drain_observer_snapshot().unwrap().len(), 1);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.source, OperationSource::Internal);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);

    let preview = service.save(None, OperationSource::Internal).await;
    assert!(preview.operation_id.is_none());
    let SaveOutcome::ConfirmationRequired { token, .. } =
        preview.outcome.expect("unknown fields require confirmation")
    else {
        panic!("save preview requires confirmation");
    };
    assert!(activity.drain_observer_snapshot().unwrap().is_empty());
    assert!(messages.drain_observer_snapshot().unwrap().is_empty());

    write_file(&config_path, "[demo]\nvalue = 'external'\n");
    let conflict = service.save(Some(token), OperationSource::Internal).await;
    let operation_id = conflict
        .operation_id
        .expect("admitted confirmed save retains its Loader ID");
    assert!(matches!(conflict.outcome, Err(EditorError::Conflict)));
    let completed = activity.drain_observer_snapshot().unwrap();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].payload.operation_id, operation_id);
    assert_eq!(completed[0].payload.status, ActivityStatus::Failed);
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.kind, "config.save");
    assert_eq!(message.payload.operation_id, Some(operation_id));
    assert_eq!(message.payload.source, OperationSource::Internal);
    assert_eq!(message.payload.status, ActivityStatus::Failed);
    assert_eq!(
        message.payload.content,
        "Configuration save failed: the active TOML file changed on disk; review it and save again"
    );
    assert!(!message.payload.content.contains("external"));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));
}


#[tokio::test]
async fn masked_save_requires_current_confirmation_and_keeps_live_overlay() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo]\nvalue = 'file value'\n";
    write_file(&config_path, initial_file);
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__VALUE", "environment value");
    let harness = init_harness_with_public_demo_fields(
        environment,
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'temporary value'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    let status = editor(&harness).status().await.expect("editor status");
    assert_eq!(status.save.unsaved_entries, 1);
    assert_save_status_paths(&status.save, &[&["demo", "value"]], &[]);
    assert_eq!(status.override_hint, rcode_config_contract::OverrideHint::Present);

    let first_confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("save preview"),
        &[SaveWarning::MaskedEntry],
    );
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), initial_file);
    assert_eq!(harness.scope.config().version(), 2);
    assert_eq!(demo_value(&harness).as_deref(), Some("temporary value"));

    let changed_file = "[demo]\nvalue = 'external'\nmarker = true\n";
    write_file(&config_path, changed_file);
    assert_editor_error(
        editor_save(&harness, Some(first_confirmation)).await,
        EditorError::Conflict,
    );
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), changed_file);

    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let reload = reloader
        .reload_now()
        .await
        .expect("external source change is accepted normally");
    assert_eq!(reload.status, ConfigReloadStatus::Applied);
    assert_eq!(reload.version, 3);
    let current_version = harness.scope.config().version();
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("fresh all-entry plan"),
        &[SaveWarning::MaskedEntry],
    );
    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("matching confirmation publishes the batch"),
        1,
        1,
    );
    let saved_file = std::fs::read_to_string(&config_path).unwrap();
    let saved_document =
        merge::parse_toml_document(&saved_file).expect("saved TOML remains parseable");
    assert_eq!(
        saved_document
            .get("demo")
            .and_then(|demo| demo.get("value"))
            .and_then(Value::as_str),
        Some("temporary value")
    );
    assert!(
        saved_document
            .get("demo")
            .and_then(|demo| demo.get("marker"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("temporary value"));
    assert_eq!(harness.scope.config().version(), current_version);
    let status = editor(&harness).status().await.expect("post-save status");
    assert_eq!(status.save.unsaved_entries, 0);
    assert_eq!(status.save.saved_but_masked_entries, 1);
    assert_save_status_paths(&status.save, &[], &[&["demo", "value"]]);
    assert_eq!(
        super::lock(&harness.extension.core.state)
            .overlay
            .get(&vec!["demo".to_string(), "value".to_string()])
            .and_then(toml::Value::as_str),
        Some("temporary value")
    );
}

#[tokio::test]
async fn save_skips_only_its_exact_watcher_generation_without_resolving_commands() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(
        &config_path,
        "[demo]\nvalue = 'initial'\noverlay = '!overlay-command'\n",
    );
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path));
    let runner = Arc::new(TestCommandRunner::default());
    let harness = init_harness_with_command_runner(
        environment,
        json!({ "config_loader": { "watch_enabled": true, "debounce_ms": 100 } }),
        None,
        runner.clone(),
    )
    .await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation.message");
    let task = start_run(&harness).await;
    assert_eq!(runner.calls(), 1, "the source command resolves during startup");
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'saved literal'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    let _set_event = recv_event(&mut reloaded).await;
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.source, OperationSource::Internal);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert!(message.payload.content.contains("version 2"));
    assert!(!message.payload.content.contains("saved literal"));
    let calls_before_save = runner.calls();
    assert_eq!(calls_before_save, 2, "the existing source command resolves on edit");
    let version = harness.scope.config().version();

    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("save preview"),
        &[SaveWarning::UnknownSetting],
    );
    assert!(messages.drain_observer_snapshot().unwrap().is_empty());
    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("confirmed save publishes without a reload"),
        1,
        0,
    );
    let message = recv_event(&mut messages).await;
    assert!(message.payload.operation_id.is_some());
    assert_eq!(message.payload.source, OperationSource::Internal);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert!(message.payload.content.contains("1"));
    assert!(message.payload.content.contains(&format!("version {version}")));
    assert!(!message.payload.content.contains(config_path.to_string_lossy().as_ref()));
    assert!(!message.payload.content.contains("saved literal"));
    assert_eq!(runner.calls(), calls_before_save, "save must not resolve commands");
    assert_eq!(harness.scope.config().version(), version);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !harness
            .extension
            .core
            .debounce_scheduled
            .load(Ordering::SeqCst)
        {
            tokio::task::yield_now().await;
        }
        while harness
            .extension
            .core
            .debounce_scheduled
            .load(Ordering::SeqCst)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the own-save watcher event is reconciled");
    assert!(
        tokio::time::timeout(Duration::from_millis(300), reloaded.recv())
            .await
            .is_err(),
        "the exact published generation must not propose a redundant reload"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(300), messages.recv())
            .await
            .is_err(),
        "the own-save watcher skip emits no operation message"
    );
    assert_eq!(runner.calls(), calls_before_save);
    assert_eq!(harness.scope.config().version(), version);

    write_file(
        &config_path,
        "[demo]\nvalue = 'different external bytes'\noverlay = '!overlay-command'\n",
    );
    wait_for_demo_value(&harness, &mut reloaded, "different external bytes").await;
    let message = recv_event(&mut messages).await;
    assert_eq!(message.payload.source, OperationSource::Watcher);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert_eq!(
        runner.calls(),
        calls_before_save + 1,
        "changed source resolves once on reload"
    );
    assert_eq!(harness.scope.config().version(), version + 1);
    stop_run(&harness, task).await;
}

#[cfg(unix)]
#[tokio::test]
async fn metadata_only_save_requires_confirmation_and_preserves_current_mode() {
    use std::os::unix::fs::PermissionsExt;

    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo]\nvalue = 'initial'\n";
    write_file(&config_path, initial_file);
    std::fs::set_permissions(&config_path, std::fs::Permissions::from_mode(0o600))
        .expect("set accepted file permissions");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'saved'").await,
        ConfigReloadStatus::Applied,
        2,
    );

    std::fs::set_permissions(&config_path, std::fs::Permissions::from_mode(0o640))
        .expect("change only the target permissions");
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None)
            .await
            .expect("metadata-only target change is planned"),
        &[SaveWarning::TargetMetadataChanged, SaveWarning::UnknownSetting],
    );
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), initial_file);
    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("confirmed metadata-only save succeeds"),
        1,
        0,
    );
    let saved = std::fs::read_to_string(&config_path).expect("saved file is readable");
    let saved_document = merge::parse_toml_document(&saved).expect("saved TOML parses");
    assert_eq!(
        saved_document
            .get("demo")
            .and_then(|demo| demo.get("value"))
            .and_then(Value::as_str),
        Some("saved")
    );
    assert_eq!(
        std::fs::metadata(&config_path)
            .expect("saved metadata is available")
            .permissions()
            .mode()
            & 0o7777,
        0o640
    );
}

#[cfg(unix)]
#[tokio::test]
async fn save_confirmation_is_bound_to_the_prepared_file_identity() {
    use std::os::unix::fs::PermissionsExt;

    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo]\nvalue = 'initial'\n";
    write_file(&config_path, initial_file);
    std::fs::set_permissions(&config_path, std::fs::Permissions::from_mode(0o600))
        .expect("set accepted file permissions");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'saved'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    std::fs::set_permissions(&config_path, std::fs::Permissions::from_mode(0o640))
        .expect("change target permissions before planning");
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("metadata save plan"),
        &[SaveWarning::TargetMetadataChanged, SaveWarning::UnknownSetting],
    );

    let replacement_path = directory.path().join("replacement.toml");
    write_file(&replacement_path, initial_file);
    std::fs::set_permissions(&replacement_path, std::fs::Permissions::from_mode(0o640))
        .expect("match the prepared target permissions");
    std::fs::rename(&replacement_path, &config_path)
        .expect("replace target with an equal-byte regular file");
    assert_editor_error(
        editor_save(&harness, Some(confirmation)).await,
        EditorError::InvalidConfirmation,
    );
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), initial_file);
    assert_eq!(
        std::fs::metadata(&config_path)
            .expect("current metadata is available")
            .permissions()
            .mode()
            & 0o7777,
        0o640
    );
}

#[tokio::test]
async fn confirmed_save_never_overwrites_changed_regular_bytes() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo]\nvalue = 'initial'\n";
    let external_file = "[demo]\nvalue = 'external'\n";
    write_file(&config_path, initial_file);
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__VALUE", "environment");
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'saved'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("masked save plan"),
        &[SaveWarning::MaskedEntry, SaveWarning::UnknownSetting],
    );

    write_file(&config_path, external_file);
    assert_editor_error(
        editor_save(&harness, Some(confirmation)).await,
        EditorError::Conflict,
    );
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), external_file);
}

#[tokio::test]
async fn confirmed_save_rejects_changed_invalid_utf8_regular_bytes() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo]\nvalue = 'initial'\n";
    write_file(&config_path, initial_file);
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__VALUE", "environment");
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'saved'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("masked save plan"),
        &[SaveWarning::MaskedEntry, SaveWarning::UnknownSetting],
    );

    let external_bytes = b"[demo]\nvalue = 'external'\n\xff";
    std::fs::write(&config_path, external_bytes).expect("write invalid UTF-8 external bytes");
    assert_editor_error(
        editor_save(&harness, Some(confirmation)).await,
        EditorError::Conflict,
    );
    assert_eq!(
        std::fs::read(&config_path)
            .expect("external bytes remain")
            .as_slice(),
        external_bytes.as_slice()
    );
}

#[tokio::test]
async fn preset_scalar_ancestor_remains_a_save_mask_with_environment_child_assignment() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo]\nvalue = 'initial'\n";
    write_file(&config_path, initial_file);
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__VALUE", "environment");
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false }, "demo": 7 }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'saved'").await,
        ConfigReloadStatus::Applied,
        2,
    );

    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("preset-mask save plan"),
        &[SaveWarning::MaskedEntry, SaveWarning::UnknownSetting],
    );
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), initial_file);
    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("confirmed preset-mask save"),
        1,
        1,
    );
}

#[tokio::test]
async fn save_retains_overlay_when_fresh_environment_differs_from_accepted_bundle() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\n");
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__VALUE", "accepted environment");
    let harness = init_harness(
        environment.clone(),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'overlay'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    environment.remove("RCODE__DEMO__VALUE");

    let confirmation = expect_save_confirmation(
        editor_save(&harness, None)
            .await
            .expect("save uses a fresh environment sample"),
        &[SaveWarning::UnknownSetting, SaveWarning::MaskedEntry],
    );
    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("confirmed masked save publishes"),
        1,
        1,
    );

    let saved = std::fs::read_to_string(&config_path).expect("saved file is readable");
    let saved_document = merge::parse_toml_document(&saved).expect("saved TOML parses");
    assert_eq!(
        saved_document
            .get("demo")
            .and_then(|demo| demo.get("value"))
            .and_then(Value::as_str),
        Some("overlay")
    );
    assert_eq!(
        super::lock(&harness.extension.core.state)
            .overlay
            .get(&vec!["demo".to_string(), "value".to_string()])
            .and_then(toml::Value::as_str),
        Some("overlay"),
        "fresh-environment comparison does not clear an unproven overlay"
    );
    assert_edit_outcome(
        editor_set(&harness, "demo.other", "'new overlay'").await,
        ConfigReloadStatus::Applied,
        3,
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("overlay"));
}

#[cfg(unix)]
#[tokio::test]
async fn fifo_target_is_never_read_and_requires_confirmation_to_replace() {
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};
    use std::process::Command;

    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\n");
    std::fs::set_permissions(&config_path, std::fs::Permissions::from_mode(0o640))
        .expect("set accepted file permissions");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'saved'").await,
        ConfigReloadStatus::Applied,
        2,
    );

    std::fs::remove_file(&config_path).expect("remove the accepted regular file");
    let status = Command::new("mkfifo")
        .arg(&config_path)
        .status()
        .expect("mkfifo utility is available");
    assert!(status.success(), "FIFO creation succeeds");
    assert!(
        std::fs::symlink_metadata(&config_path)
            .expect("FIFO metadata is available")
            .file_type()
            .is_fifo()
    );

    let preview = tokio::time::timeout(Duration::from_secs(5), editor_save(&harness, None))
        .await
        .expect("FIFO save planning does not block")
        .expect("special target plan is value-free");
    let confirmation = expect_save_confirmation(
        preview,
        &[SaveWarning::TargetMetadataChanged, SaveWarning::UnknownSetting],
    );
    assert_saved(
        tokio::time::timeout(
            Duration::from_secs(5),
            editor_save(&harness, Some(confirmation)),
        )
        .await
        .expect("FIFO publication does not block")
        .expect("confirmed FIFO replacement succeeds"),
        1,
        0,
    );
    let metadata = std::fs::metadata(&config_path).expect("replacement metadata is available");
    assert!(metadata.file_type().is_file());
    assert_eq!(metadata.permissions().mode() & 0o7777, 0o640);
    let saved = std::fs::read_to_string(&config_path).expect("replacement file is readable");
    let saved_document = merge::parse_toml_document(&saved).expect("saved TOML parses");
    assert_eq!(
        saved_document
            .get("demo")
            .and_then(|demo| demo.get("value"))
            .and_then(Value::as_str),
        Some("saved")
    );
}
#[tokio::test]
async fn editor_transactions_join_the_existing_observer_drain_gate() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false, "debounce_ms": 20 } }),
        false,
    )
    .await;
    let gate = Arc::new(ReloadGate::default());
    let hook_gate = Arc::clone(&gate);
    harness
        .scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 5, move |_scope, payload| {
            let gate = Arc::clone(&hook_gate);
            Box::pin(async move {
                let blocked = payload
                    .candidate
                    .raw_section("demo")
                    .and_then(|section| section.get("value"))
                    .and_then(Value::as_str)
                    == Some("blocked");
                if blocked {
                    gate.entered.notify_one();
                    gate.release.notified().await;
                }
                Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
            })
        })
        .expect("register gated validator");

    harness
        .extension
        .quiesce(&harness.scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress seals only watcher and signal ingress");
    harness
        .extension
        .quiesce(&harness.scope, QuiescePhase::DrainProducers)
        .await
        .expect("DrainProducers leaves editor admission open");

    let editor_service = editor(&harness);
    let editor_task = tokio::spawn(async move {
        editor_service
            .set(
                "demo.value".to_string(),
                "'blocked'".to_string(),
                OperationSource::Internal,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .expect("admitted editor operation reaches candidate validation");

    let extension = Arc::clone(&harness.extension);
    let scope = harness.scope.clone();
    let mut drain_task =
        tokio::spawn(async move { extension.quiesce(&scope, QuiescePhase::DrainObservers).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !super::lock(&harness.extension.core.state).reload_gate_closed {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("DrainObservers seals editor admission");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut drain_task)
            .await
            .is_err(),
        "DrainObservers waits for the admitted editor transaction"
    );

    let refused = editor(&harness)
        .set(
            "demo.later".to_string(),
            "'refused'".to_string(),
            OperationSource::Internal,
        )
        .await;
    assert!(refused.operation_id.is_none());
    assert_editor_error(refused.outcome, EditorError::Cancelled);

    gate.release.notify_one();
    let result = editor_task.await.expect("editor task does not panic");
    assert_edit_outcome(result.outcome, ConfigReloadStatus::Applied, 2);
    drain_task
        .await
        .expect("drain task does not panic")
        .expect("DrainObservers waits for the editor operation");
    assert_eq!(demo_value(&harness).as_deref(), Some("blocked"));
    assert_eq!(harness.scope.config().version(), 2);
}

#[tokio::test]
async fn canceled_save_publication_remains_admitted_through_observer_drain() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'saved'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("save preview"),
        &[SaveWarning::UnknownSetting],
    );
    let gate = Arc::new(super::BlockingPublishGate::new());
    *super::lock(&harness.extension.core.blocking_publish_gate) = Some(Arc::clone(&gate));

    harness
        .extension
        .quiesce(&harness.scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress seals only external ingress");
    harness
        .extension
        .quiesce(&harness.scope, QuiescePhase::DrainProducers)
        .await
        .expect("DrainProducers leaves editor publication admitted");
    let editor_service = editor(&harness);
    let publish_task = tokio::spawn(async move {
        editor_service
            .save(Some(confirmation), OperationSource::Internal)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .expect("save reaches its blocking publication phase");
    publish_task.abort();
    assert!(
        publish_task
            .await
            .err()
            .expect("caller task was canceled")
            .is_cancelled()
    );

    let extension = Arc::clone(&harness.extension);
    let scope = harness.scope.clone();
    let mut drain_task =
        tokio::spawn(async move { extension.quiesce(&scope, QuiescePhase::DrainObservers).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !super::lock(&harness.extension.core.state).reload_gate_closed {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("DrainObservers seals editor admission");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut drain_task)
            .await
            .is_err(),
        "DrainObservers waits for the detached blocking publication"
    );

    gate.release();
    drain_task
        .await
        .expect("drain task does not panic")
        .expect("DrainObservers waits through save bookkeeping");
    let saved = std::fs::read_to_string(&config_path).expect("save completed");
    let saved_document = merge::parse_toml_document(&saved).expect("saved TOML parses");
    assert_eq!(
        saved_document
            .get("demo")
            .and_then(|demo| demo.get("value"))
            .and_then(Value::as_str),
        Some("saved")
    );
    assert!(super::lock(&harness.extension.core.state).scope.is_some());
    let editor_service = editor(&harness);
    assert_editor_error(editor_service.status().await, EditorError::Cancelled);
    assert_editor_error(editor_service.inspect(None).await, EditorError::Cancelled);
    assert_editor_error(editor_service.complete_path(&[]).await, EditorError::Cancelled);
    let late_save = editor_service
        .save(None, OperationSource::Internal)
        .await;
    assert!(late_save.operation_id.is_none());
    assert_editor_error(late_save.outcome, EditorError::Cancelled);
    let state = super::lock(&harness.extension.core.state);
    assert!(state.overlay.is_empty());
    let internal_save = state.save_receipts.status(&state.overlay);
    assert_eq!(internal_save.unsaved_entries, 0);
    assert_eq!(internal_save.saved_but_masked_entries, 0);
    assert!(internal_save.unsaved_paths.is_empty());
    assert!(internal_save.saved_but_masked_paths.is_empty());
    assert_eq!(
        state
            .accepted_source_observation
            .as_ref()
            .and_then(|observation| observation.contents()),
        Some(saved.as_str())
    );
    assert!(state.own_published_source.as_ref().is_some_and(|published| {
        published.bytes.as_slice() == saved.as_bytes()
            && published.accepted_source_generation == state.accepted_source_generation
    }));
}

#[tokio::test]
async fn canceled_editor_publishes_conflict_warning_and_action_once() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\n");
    let harness = init_harness_with_conflicting_override_sources(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
    )
    .await;
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe operation messages");
    let mut activity = harness
        .scope
        .event_bus()
        .subscribe_observer(
            &topics::ACTIVITY_COMPLETED,
            ScopeFilter::Exact(harness.scope.id()),
        )
        .expect("subscribe activity completions");
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let hook_entered = Arc::clone(&entered);
    let hook_release = Arc::clone(&release);
    harness
        .scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 5, move |_scope, _payload| {
            let entered = Arc::clone(&hook_entered);
            let release = Arc::clone(&hook_release);
            Box::pin(async move {
                entered.notify_one();
                release.notified().await;
                Ok(HookOutcome::Continue)
            })
        })
        .expect("register blocking editor validator");

    harness
        .extension
        .quiesce(&harness.scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress seals only external ingress");
    harness
        .extension
        .quiesce(&harness.scope, QuiescePhase::DrainProducers)
        .await
        .expect("DrainProducers leaves editor publication admitted");
    let editor_service = editor(&harness);
    let caller = tokio::spawn(async move {
        editor_service
            .set(
                "demo.value".to_string(),
                "'changed'".to_string(),
                OperationSource::Internal,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("editor reaches blocked validation");
    caller.abort();
    assert!(
        caller
            .await
            .err()
            .expect("caller task was canceled")
            .is_cancelled()
    );

    let extension = Arc::clone(&harness.extension);
    let scope = harness.scope.clone();
    let mut drain_task =
        tokio::spawn(async move { extension.quiesce(&scope, QuiescePhase::DrainObservers).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !super::lock(&harness.extension.core.state).reload_gate_closed {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("DrainObservers seals editor admission");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut drain_task)
            .await
            .is_err(),
        "DrainObservers waits for the canceled editor owner's publication"
    );

    release.notify_one();
    drain_task
        .await
        .expect("drain task does not panic")
        .expect("DrainObservers waits through conflict and action publication");
    assert_eq!(demo_value(&harness).as_deref(), Some("changed"));

    let messages = messages
        .drain_observer_snapshot()
        .expect("operation message observer");
    assert_eq!(messages.len(), 2);
    let warning = messages
        .iter()
        .find(|message| message.payload.kind == "config.extension.conflict")
        .expect("one extension conflict warning");
    assert_eq!(warning.payload.status, ActivityStatus::Partial);
    assert_eq!(warning.payload.source, OperationSource::Internal);
    assert!(warning.payload.operation_id.is_none());
    assert!(warning.payload.content.contains("demo.conflict"));
    assert_eq!(warning.payload.content.matches("demo.conflict").count(), 1);
    assert!(!warning.payload.content.contains("left-private-value"));
    assert!(!warning.payload.content.contains("right-private-value"));

    let set_message = messages
        .iter()
        .find(|message| message.payload.kind == "config.set")
        .expect("one set completion message");
    assert_eq!(set_message.payload.source, OperationSource::Internal);
    assert_eq!(set_message.payload.status, ActivityStatus::Succeeded);
    assert!(set_message.payload.operation_id.is_some());
    assert!(!set_message.payload.content.contains("changed"));

    let completed = activity
        .drain_observer_snapshot()
        .expect("activity completion observer");
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].payload.kind, "config.edit");
    assert_eq!(completed[0].payload.status, ActivityStatus::Succeeded);
    assert_eq!(
        set_message.payload.operation_id,
        Some(completed[0].payload.operation_id.clone())
    );
}

#[tokio::test]
async fn root_overlay_survives_watcher_and_sighup_reloads() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\nsource = 'initial'\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": true, "debounce_ms": 1000 } }),
        true,
    )
    .await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let task = start_run(&harness).await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'temporary'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    let _set_event = recv_event(&mut reloaded).await;

    write_file(
        &config_path,
        "[demo]\nvalue = 'watch source'\nsource = 'watch'\n",
    );
    let mut watcher_version = None;
    while watcher_version.is_none() {
        let event = recv_event(&mut reloaded).await;
        watcher_version = (harness
            .scope
            .config()
            .raw_section("demo")
            .and_then(|demo| demo.get("source"))
            .and_then(Value::as_str)
            == Some("watch"))
        .then_some(event.payload.new_version);
    }
    assert_eq!(watcher_version, Some(3));
    assert_eq!(demo_value(&harness).as_deref(), Some("temporary"));

    assert_edit_outcome(
        editor_set(&harness, "config_loader.watch_enabled", "false").await,
        ConfigReloadStatus::Applied,
        4,
    );
    let _settings_event = recv_event(&mut reloaded).await;
    wait_for_watcher(&harness, false).await;

    write_file(
        &config_path,
        "[demo]\nvalue = 'sighup source'\nsource = 'sighup'\n",
    );
    harness
        .signal
        .as_ref()
        .expect("signal sender exists")
        .send(())
        .expect("send injected SIGHUP");
    let mut signal_version = None;
    while signal_version.is_none() {
        let event = recv_event(&mut reloaded).await;
        signal_version = (harness
            .scope
            .config()
            .raw_section("demo")
            .and_then(|demo| demo.get("source"))
            .and_then(Value::as_str)
            == Some("sighup"))
        .then_some(event.payload.new_version);
    }
    assert_eq!(signal_version, Some(5));
    assert!(signal_version > watcher_version);
    assert_eq!(demo_value(&harness).as_deref(), Some("temporary"));

    assert_edit_outcome(
        editor_unset(&harness, "demo.value").await,
        ConfigReloadStatus::Applied,
        6,
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("sighup source"));
    stop_run(&harness, task).await;
}

#[tokio::test]
async fn environment_object_assignment_masks_missing_descendant_on_save() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo.group]\nvalue = 'file value'\n";
    write_file(&config_path, initial_file);
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__GROUP", r#"{"other":1}"#);
    let harness = init_harness_with_public_demo_fields(
        environment,
        json!({ "config_loader": { "watch_enabled": false } }),
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.group.value", "'temporary value'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("masked save preview"),
        &[SaveWarning::MaskedEntry],
    );
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), initial_file);
    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("confirmed masked save"),
        1,
        1,
    );
    let saved = merge::parse_toml_document(
        &std::fs::read_to_string(&config_path).expect("saved file remains readable"),
    )
    .expect("saved TOML parses");
    assert_eq!(
        saved
            .get("demo")
            .and_then(|demo| demo.get("group"))
            .and_then(|group| group.get("value"))
            .and_then(Value::as_str),
        Some("temporary value")
    );
    assert_eq!(
        harness
            .scope
            .config()
            .raw_section("demo")
            .and_then(|demo| demo.get("group"))
            .and_then(|group| group.get("value"))
            .and_then(Value::as_str),
        Some("temporary value")
    );
    let status = editor(&harness).status().await.expect("save status");
    assert_eq!(status.save.unsaved_entries, 0);
    assert_eq!(status.save.saved_but_masked_entries, 1);
    assert_save_status_paths(&status.save, &[], &[&["demo", "group", "value"]]);
}

#[tokio::test]
async fn save_confirmation_is_stale_after_accepted_source_aba() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo]\nvalue = 'A'\n";
    write_file(&config_path, initial_file);
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__VALUE", "environment");
    let harness = init_harness(
        environment,
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'temporary value'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("masked save plan"),
        &[SaveWarning::MaskedEntry, SaveWarning::UnknownSetting],
    );

    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    write_file(&config_path, "[demo]\nvalue = 'B'\n");
    let outcome = reloader.reload_now().await.expect("source B is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, 2);
    write_file(&config_path, initial_file);
    let outcome = reloader
        .reload_now()
        .await
        .expect("source A is accepted as a new generation");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, 2);

    assert_editor_error(
        editor_save(&harness, Some(confirmation)).await,
        EditorError::InvalidConfirmation,
    );
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), initial_file);
    assert_eq!(
        super::lock(&harness.extension.core.state)
            .overlay
            .get(&vec!["demo".to_string(), "value".to_string()])
            .and_then(toml::Value::as_str),
        Some("temporary value")
    );
}

#[tokio::test]
async fn watcher_does_not_suppress_old_owned_bytes_after_source_generation_changes() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": true, "debounce_ms": 40 } }),
        false,
    )
    .await;
    let mut reloaded = harness
        .scope
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let task = start_run(&harness).await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'saved value'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    let _set_event = recv_event(&mut reloaded).await;
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("save preview"),
        &[SaveWarning::UnknownSetting],
    );
    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("save publishes without a Core reload"),
        1,
        0,
    );
    let saved_bytes =
        std::fs::read_to_string(&config_path).expect("saved source is readable");

    tokio::time::timeout(Duration::from_secs(5), async {
        while !harness
            .extension
            .core
            .debounce_scheduled
            .load(Ordering::SeqCst)
        {
            tokio::task::yield_now().await;
        }
        while harness
            .extension
            .core
            .debounce_scheduled
            .load(Ordering::SeqCst)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the own-save watcher event is reconciled");
    let saved_observation = super::persistence::observe_document(&config_path)
        .expect("saved source observation is available");
    {
        let state = super::lock(&harness.extension.core.state);
        assert!(state.own_published_source.as_ref().is_some_and(|published| {
            published.bytes.as_slice()
                == saved_observation
                    .regular_bytes()
                    .expect("saved source is a regular file")
                && published.accepted_source_generation == state.accepted_source_generation
        }));
    }

    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    write_file(&config_path, "[demo]\nvalue = 'external'\n");
    let outcome = reloader
        .reload_now()
        .await
        .expect("different source generation is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 3);
    assert_eq!(demo_value(&harness).as_deref(), Some("external"));
    {
        let state = super::lock(&harness.extension.core.state);
        assert!(state.own_published_source.is_none());
    }

    write_file(&config_path, &saved_bytes);
    let event = wait_for_demo_value(&harness, &mut reloaded, "saved value").await;
    assert_eq!(event.0, 4);
    assert_eq!(demo_value(&harness).as_deref(), Some("saved value"));
    stop_run(&harness, task).await;
}

#[tokio::test]
async fn external_exact_replacement_bytes_do_not_claim_a_failed_save() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo]\nvalue = 0\n";
    write_file(&config_path, initial_file);
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "1").await,
        ConfigReloadStatus::Applied,
        2,
    );
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("save plan"),
        &[SaveWarning::UnknownSetting],
    );
    let path = vec!["demo".to_string(), "value".to_string()];
    let external_replacement =
        super::persistence::edit_document(initial_file, [(path.as_slice(), "1")])
            .expect("replacement bytes are valid")
            .replacement;
    write_file(&config_path, &external_replacement);

    assert_editor_error(
        editor_save(&harness, Some(confirmation)).await,
        EditorError::Conflict,
    );
    assert_eq!(
        std::fs::read_to_string(&config_path).unwrap(),
        external_replacement
    );
    let state = super::lock(&harness.extension.core.state);
    assert_eq!(
        state
            .accepted_source_observation
            .as_ref()
            .and_then(|observation| observation.contents()),
        Some(initial_file)
    );
    assert!(state.own_published_source.is_none());
    assert_eq!(
        state.overlay.get(&path).and_then(toml::Value::as_integer),
        Some(1)
    );
}

#[tokio::test]
async fn unset_uses_accepted_source_when_disk_contains_unaccepted_invalid_toml() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let accepted_file = "[demo]\nvalue = 'accepted source'\n";
    write_file(&config_path, accepted_file);
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'temporary value'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    let invalid_file = "[demo\n";
    write_file(&config_path, invalid_file);

    assert_edit_outcome(
        editor_unset(&harness, "demo.value").await,
        ConfigReloadStatus::Applied,
        3,
    );
    assert_eq!(demo_value(&harness).as_deref(), Some("accepted source"));
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), invalid_file);
    assert_eq!(
        super::lock(&harness.extension.core.state)
            .accepted_source_observation
            .as_ref()
            .and_then(|observation| observation.contents()),
        Some(accepted_file)
    );
}

#[tokio::test]
async fn no_op_and_failed_editor_operations_leave_overlay_and_snapshot_unchanged() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\n");
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;

    assert_edit_outcome(
        editor_unset(&harness, "demo.missing").await,
        ConfigReloadStatus::Unchanged,
        1,
    );
    let status = editor(&harness).status().await.expect("no-op editor status");
    assert_eq!(status.effective_version, 1);
    assert_eq!(status.save.unsaved_entries, 0);
    assert_save_status_paths(&status.save, &[], &[]);
    assert!(super::lock(&harness.extension.core.state).overlay.is_empty());

    harness
        .scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 5, |_scope, payload| {
            Box::pin(async move {
                if payload
                    .candidate
                    .raw_section("demo")
                    .and_then(|section| section.get("value"))
                    .and_then(Value::as_str)
                    == Some("rejected")
                {
                    payload.rejection_reason = Some(ConfigDiagnostic::new(
                        "test_validator",
                        "value",
                        "rejected",
                        "choose a different configuration value",
                    ));
                    return Ok(HookOutcome::ShortCircuit);
                }
                Ok(HookOutcome::Continue)
            })
        })
        .expect("register rejecting test validator");
    assert_editor_error(
        editor_set(&harness, "demo.value", "'rejected'").await,
        EditorError::ValidationRejected(ConfigDiagnostic::new(
            "test_validator",
            "value",
            "rejected",
            "choose a different configuration value",
        )),
    );
    assert_editor_error(
        editor_set(&harness, "demo.value", "[not a value").await,
        EditorError::InvalidInput,
    );
    let status = editor(&harness).status().await.expect("unchanged editor status");
    assert_eq!(status.effective_version, 1);
    assert_eq!(status.save.unsaved_entries, 0);
    assert_save_status_paths(&status.save, &[], &[]);
    assert_eq!(demo_value(&harness).as_deref(), Some("initial"));
    assert!(super::lock(&harness.extension.core.state).overlay.is_empty());
    assert_no_save_entries(editor_save(&harness, None).await.expect("empty save"));
}

#[tokio::test]
async fn editor_save_writes_mixed_masked_and_unmasked_entries_as_one_batch() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo]\nmasked = 'file masked'\nunmasked = 'file unmasked'\n";
    write_file(&config_path, initial_file);
    let harness = init_harness_with_public_demo_fields(
        MapEnvironment::new()
            .with("RCODE_CONFIG", path_string(&config_path))
            .with("RCODE__DEMO__MASKED", "environment"),
        json!({ "config_loader": { "watch_enabled": false } }),
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.masked", "'overlay masked'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    assert_edit_outcome(
        editor_set(&harness, "demo.unmasked", "'overlay unmasked'").await,
        ConfigReloadStatus::Applied,
        3,
    );
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("batch save preview"),
        &[SaveWarning::MaskedEntry, SaveWarning::UnknownSetting],
    );
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), initial_file);
    assert_eq!(harness.scope.config().version(), 3);

    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("confirmed batch save"),
        2,
        1,
    );
    let saved =
        merge::parse_toml_document(&std::fs::read_to_string(&config_path).unwrap())
            .expect("saved batch parses");
    assert_eq!(
        saved
            .get("demo")
            .and_then(|demo| demo.get("masked"))
            .and_then(Value::as_str),
        Some("overlay masked")
    );
    assert_eq!(
        saved
            .get("demo")
            .and_then(|demo| demo.get("unmasked"))
            .and_then(Value::as_str),
        Some("overlay unmasked")
    );
    let status = editor(&harness).status().await.expect("batch save status");
    assert_eq!(status.effective_version, 3);
    assert_eq!(status.save.unsaved_entries, 0);
    assert_eq!(status.save.saved_but_masked_entries, 1);
    assert_save_status_paths(&status.save, &[], &[&["demo", "masked"]]);
    let state = super::lock(&harness.extension.core.state);
    assert!(state
        .overlay
        .contains_key(&vec!["demo".to_string(), "masked".to_string()]));
    assert!(!state
        .overlay
        .contains_key(&vec!["demo".to_string(), "unmasked".to_string()]));
}

#[tokio::test]
async fn editor_save_keeps_the_active_file_when_a_new_path_is_restart_pending() {
    let directory = TempDir::new().expect("unique temporary directory");
    let active_path = directory.path().join("active.toml");
    let pending_path = directory.path().join("pending.toml");
    let active_file = "[demo]\nvalue = 'active'\n";
    let pending_file = "[demo]\nvalue = 'pending file must stay untouched'\n";
    write_file(&active_path, active_file);
    write_file(&pending_path, pending_file);
    let environment = MapEnvironment::new().with("RCODE_CONFIG", path_string(&active_path));
    let harness = init_harness(
        environment.clone(),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.value", "'saved active'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    environment.set("RCODE_CONFIG", path_string(&pending_path));
    let reload = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered")
        .reload_now()
        .await
        .expect("new selected path is restart-required");
    let expected_pending =
        ConfigPath::new(["config_loader", "path"]).expect("static pending path");
    assert_eq!(reload.status, ConfigReloadStatus::Partial);
    assert_eq!(reload.version, 2);
    assert_eq!(reload.pending_paths, vec![expected_pending.clone()]);

    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("active-file save preview"),
        &[SaveWarning::UnknownSetting],
    );
    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("save publishes to the active path"),
        1,
        0,
    );
    let active_saved =
        merge::parse_toml_document(&std::fs::read_to_string(&active_path).unwrap())
            .expect("active target remains valid TOML");
    assert_eq!(
        active_saved
            .get("demo")
            .and_then(|demo| demo.get("value"))
            .and_then(Value::as_str),
        Some("saved active")
    );
    assert_eq!(std::fs::read_to_string(&pending_path).unwrap(), pending_file);
    let status = editor(&harness).status().await.expect("pending save status");
    assert_eq!(status.effective_version, 2);
    assert_eq!(status.pending_paths, vec![expected_pending]);
}

#[tokio::test]
async fn nested_sensitive_and_unknown_values_require_exact_plaintext_confirmation() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo]\nvalue = 'visible'\n";
    write_file(&config_path, initial_file);
    let harness = init_harness_with_editor_scenario_owner(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        Arc::new(TestCommandRunner::default()),
        None,
    )
    .await;
    assert_edit_outcome(
        editor_set(
            &harness,
            "demo.nested",
            "{ ordinary = 'ordinary value', sensitive = 'sensitive value', unknown = 'unknown value' }",
        )
        .await,
        ConfigReloadStatus::Applied,
        2,
    );
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None)
            .await
            .expect("nested save preview"),
        &[
            SaveWarning::PlaintextSensitiveValue,
            SaveWarning::UnknownSetting,
        ],
    );
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), initial_file);
    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("exact nested confirmation publishes"),
        1,
        0,
    );
    let saved = merge::parse_toml_document(&std::fs::read_to_string(&config_path).unwrap())
        .expect("saved nested TOML parses");
    let nested = saved
        .get("demo")
        .and_then(|demo| demo.get("nested"))
        .and_then(Value::as_object)
        .expect("nested table is persisted");
    assert_eq!(
        nested.get("ordinary").and_then(Value::as_str),
        Some("ordinary value")
    );
    assert_eq!(
        nested.get("sensitive").and_then(Value::as_str),
        Some("sensitive value")
    );
    assert_eq!(
        nested.get("unknown").and_then(Value::as_str),
        Some("unknown value")
    );
}

#[tokio::test]
async fn replacing_formatted_array_requires_confirmation_and_preserves_unrelated_text() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo]\nitems = [\n  'old', # replaced subtree comment\n  'second',\n]\n# unrelated comment stays\nmarker = true\n";
    write_file(&config_path, initial_file);
    let harness = init_harness(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        false,
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.items", "['replacement']").await,
        ConfigReloadStatus::Applied,
        2,
    );
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None)
            .await
            .expect("formatted replacement preview"),
        &[
            SaveWarning::ReplacedValueFormattingLoss,
            SaveWarning::UnknownSetting,
        ],
    );
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), initial_file);
    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("confirmed formatting loss publishes"),
        1,
        0,
    );
    let saved_text = std::fs::read_to_string(&config_path).expect("saved file is readable");
    assert!(saved_text.contains("# unrelated comment stays"));
    let saved = merge::parse_toml_document(&saved_text).expect("saved TOML parses");
    assert_eq!(
        saved
            .get("demo")
            .and_then(|demo| demo.get("items"))
            .and_then(Value::as_array)
            .and_then(|items| items.first())
            .and_then(Value::as_str),
        Some("replacement")
    );
}

#[tokio::test]
async fn editor_status_and_inspection_withhold_command_taint_and_unattested_external_writes() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = '!private-command'\n");
    let runner = Arc::new(TestCommandRunner::default());
    let harness = init_harness_with_editor_scenario_owner(
        MapEnvironment::new(),
        json!({ "config_loader": { "watch_enabled": false } }),
        runner.clone(),
        Some(config_path.clone()),
    )
    .await;
    assert_eq!(runner.calls(), 1);
    assert_eq!(
        demo_value(&harness).as_deref(),
        Some("private-command-output-1")
    );

    let service = editor(&harness);
    let inspection = service
        .inspect(Some("demo.value".to_string()))
        .await
        .expect("tainted field inspection");
    assert!(inspection.rows.is_empty());
    let status = service.status().await.expect("value-free tainted status");
    assert_eq!(status.effective_version, 1);
    assert!(status.pending_paths.is_empty());
    assert_eq!(status.save.unsaved_entries, 0);
    assert_eq!(status.save.saved_but_masked_entries, 0);
    assert_save_status_paths(&status.save, &[], &[]);
    assert_eq!(status.override_hint, rcode_config_contract::OverrideHint::None);

    assert_edit_outcome(
        service
            .set(
                "demo.value".to_string(),
                "'safe literal'".to_string(),
                OperationSource::Internal,
            )
            .await
            .outcome,
        ConfigReloadStatus::Applied,
        2,
    );
    assert_eq!(runner.calls(), 1, "literal editor input is not resolved as a command");
    let inspection = service
        .inspect(Some("demo.value".to_string()))
        .await
        .expect("attested literal inspection");
    assert_eq!(inspection.rows.len(), 1);
    assert_eq!(inspection.rows[0].key.name(), "editor_test.demo.value");
    match &inspection.rows[0].effective {
        Disclosure::Known(value) => assert_eq!(value.as_str(), "\"safe literal\""),
        Disclosure::Withheld => panic!("attested literal value is owner-projected"),
    }

    let mut external_candidate = harness.scope.config().document().clone();
    external_candidate
        .entry("demo".to_string())
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .expect("demo configuration is an object")
        .insert("value".to_string(), json!("external private value"));
    let external = harness_source_authority(&harness)
        .propose_reload(&harness.scope, external_candidate)
        .await
        .expect("direct external Core write commits");
    assert_eq!(external.status, ConfigReloadStatus::Applied);
    assert_eq!(external.version, 3);
    assert!(
        service
            .inspect(Some("demo.value".to_string()))
            .await
            .expect("unattested external inspection")
            .rows
            .is_empty()
    );
    let status = service.status().await.expect("unattested status");
    assert_eq!(status.effective_version, 3);
    assert_eq!(status.override_hint, rcode_config_contract::OverrideHint::Unknown);
    assert_eq!(runner.calls(), 1);
}

#[tokio::test]
async fn complete_path_returns_only_safe_exact_static_owner_names() {
    let harness = init_harness(
        MapEnvironment::new(),
        json!({
            "config_loader": {
                "watch_enabled": false,
                "debounce_ms": 347,
                "env_prefix": "private-config-value-canary"
            }
        }),
        false,
    )
    .await;
    let prefix = ["config_loader".to_string()];
    let mut actual = editor(&harness)
        .complete_path(&prefix)
        .await
        .expect("safe static completions")
        .into_iter()
        .map(|candidate| {
            (
                candidate.path,
                candidate.key.name().to_string(),
                candidate.description,
                candidate.syntax,
            )
        })
        .collect::<Vec<_>>();
    actual.sort_by(|left, right| left.0.cmp(&right.0));
    let expected = vec![
        (
            ConfigPath::new(["config_loader", "debounce_ms"]).unwrap(),
            "config_loader.debounce_ms".to_string(),
            "coalesce file-change events before reloading",
            Some(InputSyntax::OneOf(&rcode_config_contract::OneOfSyntax {
                alternatives: &[
                    InputSyntax::Integer(&rcode_config_contract::IntegerSyntax { min: Some(0), max: None, rule: Some("milliseconds") }),
                    InputSyntax::ConstrainedString("nonnegative decimal integer followed by ms, s, m, h, or d; exact checked conversion to milliseconds"),
                ],
                rule: None,
            })),
        ),
        (
            ConfigPath::new(["config_loader", "env_prefix"]).unwrap(),
            "config_loader.env_prefix".to_string(),
            "set the environment variable prefix for configuration overrides",
            Some(InputSyntax::String),
        ),
        (
            ConfigPath::new(["config_loader", "path"]).unwrap(),
            "config_loader.path".to_string(),
            "select the TOML configuration file",
            Some(InputSyntax::ConstrainedString("nonempty file path; expands home; no trailing separator or final . or ..")),
        ),
        (
            ConfigPath::new(["config_loader", "watch_enabled"]).unwrap(),
            "config_loader.watch_enabled".to_string(),
            "reload configuration automatically when the file changes",
            Some(InputSyntax::Bool),
        ),
    ];
    assert_eq!(actual, expected);
    assert!(
        editor(&harness)
            .complete_path(&["config_loader".to_string(), "watch".to_string()])
            .await
            .expect("segment-exact completion")
            .is_empty()
    );
}

#[tokio::test]
async fn editor_latches_terminal_observer_failure_for_every_public_operation() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let accepted_file = "[demo]\nvalue = 'accepted source'\n";
    write_file(&config_path, accepted_file);
    let core = Arc::new(LoaderCore::for_test(
        Arc::new(
            MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        ),
        None,
    ));
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::clone(&core),
    });
    let observer: Arc<dyn Extension> = Arc::new(PanicObserverExtension {
        name: "direct_writer_panic_observer",
        observer_id: "direct-writer-panic",
        panic_message: "observer panic",
    });
    let engine = engine_with_config_loader_extensions(
        Arc::clone(&extension),
        json!({ "config_loader": { "watch_enabled": false } }),
        Some(observer),
    );
    let scope = engine.root_scope();
    engine
        .init()
        .await
        .expect("initialize config loader and direct writer observer");

    let mut direct_candidate = scope.config().document().clone();
    direct_candidate.insert("direct_writer".to_string(), json!(true));
    let direct_error = source_authority_for(&*extension)
        .propose_reload(&scope, direct_candidate)
        .await
        .expect_err("direct writer observer panic is terminal");
    assert!(matches!(
        direct_error,
        CoreError::ConfigObserverPanicked {
            observer_id: "direct-writer-panic",
            version: 2
        }
    ));
    let accepted_generation = super::lock(&core.state).accepted_source_generation;
    let service = scope
        .require_service::<dyn ConfigEditor>()
        .expect("root ConfigEditor service registered");
    let terminal_error = EditorError::TerminalObserverPanic {
        observer_id: "direct-writer-panic",
        effective_version: 2,
    };
    let terminal_set = service
        .set(
            "demo.value".to_string(),
            "'temporary value'".to_string(),
            OperationSource::Internal,
        )
        .await;
    assert!(terminal_set.operation_id.is_none());
    assert_editor_error(terminal_set.outcome, terminal_error.clone());
    assert_editor_error(service.status().await, terminal_error.clone());
    assert_editor_error(service.inspect(None).await, terminal_error.clone());
    assert_editor_error(
        service.complete_path(&["config_loader".to_string()]).await,
        terminal_error.clone(),
    );
    let terminal_unset = service
        .unset("demo.value".to_string(), OperationSource::Internal)
        .await;
    assert!(terminal_unset.operation_id.is_none());
    assert_editor_error(terminal_unset.outcome, terminal_error.clone());
    let terminal_save = service.save(None, OperationSource::Internal).await;
    assert!(terminal_save.operation_id.is_none());
    assert_editor_error(terminal_save.outcome, terminal_error);
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), accepted_file);

    let state = super::lock(&core.state);
    assert!(state.overlay.is_empty());
    assert_eq!(
        state
            .accepted_source_observation
            .as_ref()
            .and_then(|observation| observation.contents()),
        Some(accepted_file)
    );
    assert_eq!(state.accepted_source_generation, accepted_generation);
    drop(state);
    extension.shutdown(&scope).await.expect("shutdown config loader");
}

#[tokio::test]
async fn inspection_uses_one_batch_and_discards_earlier_rows_after_later_short_circuit() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'first'\nlater = 'later'\n");
    let harness = init_harness_with_editor_scenario_owner(
        MapEnvironment::new().with("RCODE_CONFIG", path_string(&config_path)),
        json!({ "config_loader": { "watch_enabled": false } }),
        Arc::new(TestCommandRunner::default()),
        None,
    )
    .await;
    let control = harness
        .scope
        .require_service::<EditorScenarioControl>()
        .expect("scenario presentation control registered");

    let before = control.presentation_dispatches.load(Ordering::SeqCst);
    let inspection = editor(&harness)
        .inspect(None)
        .await
        .expect("complete presentation batch");
    assert_eq!(
        control.presentation_dispatches.load(Ordering::SeqCst),
        before + 1,
        "the owner hook is invoked once for the complete inspection"
    );
    let owner_rows = inspection
        .rows
        .iter()
        .filter_map(|row| match row.key.name() {
            name if name == EDITOR_TEST_VALUE_KEY.name() => Some(name),
            name if name == EDITOR_TEST_LATER_KEY.name() => Some(name),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        owner_rows,
        vec![
            EDITOR_TEST_VALUE_KEY.name(),
            EDITOR_TEST_LATER_KEY.name(),
        ]
    );

    control
        .short_circuit_after_later
        .store(true, Ordering::SeqCst);
    let before_short_circuit = control.presentation_dispatches.load(Ordering::SeqCst);
    let inspection = editor(&harness)
        .inspect(None)
        .await
        .expect("short-circuited batch is a successful empty inspection");
    assert!(
        inspection.rows.is_empty(),
        "a later key short circuit discards all earlier projected rows"
    );
    assert_eq!(
        control.presentation_dispatches.load(Ordering::SeqCst),
        before_short_circuit + 1,
        "short-circuit handling still dispatches exactly one batch"
    );
}

#[tokio::test]
async fn masked_save_receipts_survive_unrelated_unset_and_environment_only_reload() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(
        &config_path,
        "[demo]\nmasked = 'file masked'\nother = 'file other'\n",
    );
    let environment = MapEnvironment::new()
        .with("RCODE_CONFIG", path_string(&config_path))
        .with("RCODE__DEMO__MASKED", "environment masked")
        .with("RCODE__DEMO__OTHER", "environment other");
    let harness = init_harness_with_public_demo_fields(
        environment.clone(),
        json!({ "config_loader": { "watch_enabled": false } }),
    )
    .await;
    assert_edit_outcome(
        editor_set(&harness, "demo.masked", "'saved masked'").await,
        ConfigReloadStatus::Applied,
        2,
    );
    assert_edit_outcome(
        editor_set(&harness, "demo.other", "'saved other'").await,
        ConfigReloadStatus::Applied,
        3,
    );
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None).await.expect("masked batch preview"),
        &[SaveWarning::MaskedEntry],
    );
    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("confirmed masked batch"),
        2,
        2,
    );
    let status = editor(&harness).status().await.expect("published receipt status");
    assert_eq!(status.save.saved_but_masked_entries, 2);
    assert_save_status_paths(
        &status.save,
        &[],
        &[&["demo", "masked"], &["demo", "other"]],
    );

    assert_edit_outcome(
        editor_unset(&harness, "demo.other").await,
        ConfigReloadStatus::Applied,
        4,
    );
    let after_unset = editor(&harness).status().await.expect("receipt after unrelated unset");
    assert_eq!(after_unset.save.unsaved_entries, 0);
    assert_eq!(after_unset.save.saved_but_masked_entries, 1);
    assert_save_status_paths(&after_unset.save, &[], &[&["demo", "masked"]]);

    environment.set("RCODE__DEMO__OTHER", "fresh environment other");
    let reload = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered")
        .reload_now()
        .await
        .expect("environment-only source change is accepted");
    assert_eq!(reload.status, ConfigReloadStatus::Applied);
    assert_eq!(reload.version, 5);
    assert_eq!(
        harness
            .scope
            .config()
            .raw_section("demo")
            .and_then(|demo| demo.get("other"))
            .and_then(Value::as_str),
        Some("fresh environment other")
    );
    let after_environment_reload = editor(&harness)
        .status()
        .await
        .expect("receipt after environment-only reload");
    assert_eq!(after_environment_reload.save.unsaved_entries, 0);
    assert_eq!(after_environment_reload.save.saved_but_masked_entries, 1);
    assert_save_status_paths(
        &after_environment_reload.save,
        &[],
        &[&["demo", "masked"]],
    );
}

#[tokio::test]
async fn nested_empty_environment_table_assignment_masks_the_whole_overlay_entry() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    let initial_file = "[demo.settings]\nkeep = 'file value'\n";
    write_file(&config_path, initial_file);
    let harness = init_harness_with_public_demo_fields(
        MapEnvironment::new()
            .with("RCODE_CONFIG", path_string(&config_path))
            .with("RCODE__DEMO__SETTINGS__SUB", "{}"),
        json!({ "config_loader": { "watch_enabled": false } }),
    )
    .await;
    assert_edit_outcome(
        editor_set(
            &harness,
            "demo.settings",
            "{ sub = { flag = 1 }, added = 'overlay value' }",
        )
        .await,
        ConfigReloadStatus::Applied,
        2,
    );
    let confirmation = expect_save_confirmation(
        editor_save(&harness, None)
            .await
            .expect("nested environment mask preview"),
        &[SaveWarning::MaskedEntry, SaveWarning::UnknownSetting],
    );
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), initial_file);
    assert_saved(
        editor_save(&harness, Some(confirmation))
            .await
            .expect("confirmed nested masked save"),
        1,
        1,
    );
    let saved = merge::parse_toml_document(&std::fs::read_to_string(&config_path).unwrap())
        .expect("saved nested TOML parses");
    let settings = saved
        .get("demo")
        .and_then(|demo| demo.get("settings"))
        .expect("settings table is persisted");
    assert_eq!(
        settings
            .get("sub")
            .and_then(|sub| sub.get("flag"))
            .and_then(Value::as_i64),
        Some(1)
    );
    assert_eq!(
        settings.get("added").and_then(Value::as_str),
        Some("overlay value")
    );
    let status = editor(&harness)
        .status()
        .await
        .expect("nested masked save status");
    assert_eq!(status.save.unsaved_entries, 0);
    assert_eq!(status.save.saved_but_masked_entries, 1);
    assert_save_status_paths(&status.save, &[], &[&["demo", "settings"]]);
}

#[tokio::test]
async fn display_override_hint_tracks_identical_overlay_and_clears_after_save() {
    let directory = TempDir::new().expect("unique temporary directory");
    let config_path = directory.path().join("rcode.toml");
    write_file(&config_path, "[demo]\nvalue = 'initial'\n");
    let harness = init_harness_with_editor_scenario_owner(
        MapEnvironment::new(),
        json!({ "config_loader": { "watch_enabled": false } }),
        Arc::new(TestCommandRunner::default()),
        Some(config_path.clone()),
    )
    .await;
    let service = editor(&harness);
    assert_eq!(
        service.status().await.expect("initial status").override_hint,
        rcode_config_contract::OverrideHint::None
    );

    assert_edit_outcome(
        service
            .set(
                "demo.value".to_string(),
                "'initial'".to_string(),
                OperationSource::Internal,
            )
            .await
            .outcome,
        ConfigReloadStatus::Unchanged,
        1,
    );
    let status = service.status().await.expect("status with accepted overlay");
    assert_eq!(status.effective_version, 1);
    assert_eq!(status.override_hint, rcode_config_contract::OverrideHint::Present);
    assert_eq!(status.save.unsaved_entries, 1);
    assert_save_status_paths(&status.save, &[&["demo", "value"]], &[]);
    let inspection = service
        .inspect(Some("demo.value".to_string()))
        .await
        .expect("inspection retains original snapshot provenance");
    assert_eq!(inspection.rows.len(), 1);
    match &inspection.rows[0].source {
        Disclosure::Known(source) => {
            assert!(
                source.temporary_overlay,
                "identical overlay is still the winning raw source before save"
            );
            assert!(
                !source.file,
                "equal file bytes must not be attributed as the winning source"
            );
        }
        Disclosure::Withheld => panic!("overlay source evidence remains exact for the snapshot"),
    }
    match &inspection.rows[0].origin {
        Disclosure::Known(Some(value)) => assert_eq!(
            value.as_str(),
            "\"initial\"",
            "origin is the next lower file supplier below the identical overlay"
        ),
        other => panic!("expected known file origin before save, got {other:?}"),
    }

    assert_saved(
        service
            .save(None, OperationSource::Internal)
            .await
            .outcome
            .expect("ordinary save needs no warning"),
        1,
        0,
    );
    let inspection = service
        .inspect(Some("demo.value".to_string()))
        .await
        .expect("post-save inspection reflects the published file source");
    assert_eq!(inspection.rows.len(), 1);
    match &inspection.rows[0].source {
        Disclosure::Known(source) => {
            assert!(
                source.file,
                "published file is the winning source after save"
            );
            assert!(
                !source.temporary_overlay,
                "saved overlay entry must not remain the winning source"
            );
        }
        Disclosure::Withheld => panic!("saved file source evidence remains exact"),
    }
    match &inspection.rows[0].origin {
        Disclosure::Known(None) => {}
        other => panic!("saved file must not retain a stale lower origin, got {other:?}"),
    }
    let status = service.status().await.expect("status after overlay is saved");
    assert_eq!(status.effective_version, 1);
    assert_eq!(status.override_hint, rcode_config_contract::OverrideHint::None);
    assert_eq!(status.save.unsaved_entries, 0);
    assert_eq!(status.save.saved_but_masked_entries, 0);
    assert_save_status_paths(&status.save, &[], &[]);
}

#[path = "virtual_files_tests.rs"]
mod virtual_files;

#[path = "config_skill_tests.rs"]
mod config_skill;
