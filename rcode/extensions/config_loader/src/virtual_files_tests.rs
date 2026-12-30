//! Focused acceptance tests for `CFG-ACC-33..37` and `CFG-API-11` through the real
//! `config_loader`-registered `config://` provider (`PROTO-API-04`).

use super::*;
use async_trait::async_trait;
use serde_json::{json, Value};
use rcode_config_contract::{
    ApplyTiming, DisclosurePolicy, FactDeclaration, FieldDeclaration, FieldNull, InputDeclaration,
    InputSyntax, OwnerDeclaration, OwnerRegistration, PersistenceSensitivity, PresentationDeclaration,
    PresentationKey, PresentationRow, RestartDeclaration, SafeDisplayValue, SectionAbsent,
    SectionNull, PartialSection, UnknownFields, CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::ConfigResolutionContext;
use rcode_protocol::{
    AgentContextState, AgentId, ContextMode, FileAction, FileOperation, SessionId, TurnId,
    TurnState, VirtualFileChange, VirtualFileCommit, VirtualFileCommitResult, VirtualFileExpected,
    VirtualFileProvider, VirtualFileRegistry, VirtualFileRequest, VirtualFileSnapshot,
    VirtualFileVersion,
};

// Field paths/facts for the test owner. Every fact produces `Option<String>` from the raw
// candidate field except the explicit defaulted/projected cases below.
macro_rules! vf_string_field {
    ($field:ident, $path:ident, $fact:ident, $compute:ident, $fact_name:literal, $segments:expr) => {
        const $field: FieldKey = FieldKey::new(stringify!($field));
        const $path: FieldPath = FieldPath::new($segments);
        const $fact: FactKey<Option<String>> = FactKey::new($fact_name);
        fn $compute(
            candidate: &Candidate<'_>,
            _inputs: &DeclaredInputs<'_>,
        ) -> CoreResult<Option<String>> {
            vf_raw_string(candidate, &$field)
        }
    };
}

fn vf_raw_string(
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
                "virtual_files test field must contain a string".to_string(),
            )),
        }
    })
}

vf_string_field!(VF_VALUE_FIELD, VF_VALUE_PATH, VF_VALUE_FACT, vf_value_fact, "virtual_files_test.value", &["demo", "value"]);
vf_string_field!(VF_OTHER_FIELD, VF_OTHER_PATH, VF_OTHER_FACT, vf_other_fact, "virtual_files_test.other", &["demo", "other"]);
vf_string_field!(VF_MODE_FIELD, VF_MODE_PATH, VF_MODE_FACT, vf_mode_fact, "virtual_files_test.mode", &["demo", "mode"]);
vf_string_field!(VF_RESTART_FIELD, VF_RESTART_PATH, VF_RESTART_FACT, vf_restart_fact, "virtual_files_test.restart", &["demo", "restart"]);
vf_string_field!(VF_SECRET_RESTART_FIELD, VF_SECRET_RESTART_PATH, VF_SECRET_RESTART_FACT, vf_secret_restart_fact, "virtual_files_test.secret_restart", &["demo", "secret_restart"]);
vf_string_field!(VF_PROJECTED_FIELD, VF_PROJECTED_PATH, VF_PROJECTED_FACT, vf_projected_fact, "virtual_files_test.projected", &["demo", "projected"]);
vf_string_field!(VF_DOT_FIELD, VF_DOT_PATH, VF_DOT_FACT, vf_dot_fact, "virtual_files_test.dot", &["demo", "a.b"]);
vf_string_field!(VF_SPACE_FIELD, VF_SPACE_PATH, VF_SPACE_FACT, vf_space_fact, "virtual_files_test.space", &["demo", "with space"]);
vf_string_field!(VF_SLASH_FIELD, VF_SLASH_PATH, VF_SLASH_FACT, vf_slash_fact, "virtual_files_test.slash", &["demo", "a/b"]);
vf_string_field!(VF_OPTIONAL_FIELD, VF_OPTIONAL_PATH, VF_OPTIONAL_FACT, vf_optional_fact, "virtual_files_test.optional", &["demo", "optional"]);
vf_string_field!(VF_HIDDEN_FIELD, VF_HIDDEN_PATH, VF_HIDDEN_FACT, vf_hidden_fact, "virtual_files_test.hidden", &["demo", "hidden"]);
vf_string_field!(VF_TAINTED_FIELD, VF_TAINTED_PATH, VF_TAINTED_FACT, vf_tainted_fact, "virtual_files_test.tainted", &["demo", "tainted"]);
vf_string_field!(VF_GROUP_FIELD, VF_GROUP_PATH, VF_GROUP_FACT, vf_group_fact, "virtual_files_test.group", &["demo", "group"]);
vf_string_field!(VF_SECRET_FIELD, VF_SECRET_PATH, VF_SECRET_FACT, vf_secret_fact, "virtual_files_test.group.secret", &["demo", "group", "secret"]);
vf_string_field!(VF_CREDENTIAL_FIELD, VF_CREDENTIAL_PATH, VF_CREDENTIAL_FACT, vf_credential_fact, "virtual_files_test.group.credential", &["demo", "group", "credential"]);

const VF_MODE_VALUES: &'static [&'static str] = &["fast", "safe"];
const VF_DEFAULTED_FIELD: FieldKey = FieldKey::new("defaulted");
const VF_DEFAULTED_PATH: FieldPath = FieldPath::new(&["demo", "defaulted"]);
const VF_DEFAULTED_DEFAULT: FactKey<Option<String>> = FactKey::new("virtual_files_test.defaulted.default");
const VF_DEFAULTED_VALUE: FactKey<Option<String>> = FactKey::new("virtual_files_test.defaulted.final");

fn vf_defaulted_default(
    _candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<String>> {
    Ok(Some("built default".to_string()))
}

fn vf_defaulted_value(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<String>> {
    let default = inputs.get(&VF_DEFAULTED_DEFAULT)?;
    let raw = vf_raw_string(candidate, &VF_DEFAULTED_FIELD)?;
    Ok(raw.or_else(|| default.as_ref().clone()))
}

macro_rules! vf_key {
    ($key:ident, $name:literal, $path:ident) => {
        const $key: PresentationKey = PresentationKey::new($name, $path);
    };
}
vf_key!(VF_VALUE_KEY, "virtual_files.value", VF_VALUE_PATH);
vf_key!(VF_OTHER_KEY, "virtual_files.other", VF_OTHER_PATH);
vf_key!(VF_MODE_KEY, "virtual_files.mode", VF_MODE_PATH);
vf_key!(VF_RESTART_KEY, "virtual_files.restart", VF_RESTART_PATH);
vf_key!(VF_SECRET_RESTART_KEY, "virtual_files.secret_restart", VF_SECRET_RESTART_PATH);
vf_key!(VF_DEFAULTED_KEY, "virtual_files.defaulted", VF_DEFAULTED_PATH);
vf_key!(VF_PROJECTED_KEY, "virtual_files.projected", VF_PROJECTED_PATH);
vf_key!(VF_DOT_KEY, "virtual_files.dot", VF_DOT_PATH);
vf_key!(VF_SPACE_KEY, "virtual_files.space", VF_SPACE_PATH);
vf_key!(VF_SLASH_KEY, "virtual_files.slash", VF_SLASH_PATH);
vf_key!(VF_OPTIONAL_KEY, "virtual_files.optional", VF_OPTIONAL_PATH);
vf_key!(VF_TAINTED_KEY, "virtual_files.tainted", VF_TAINTED_PATH);
vf_key!(VF_GROUP_KEY, "virtual_files.group", VF_GROUP_PATH);
vf_key!(VF_SECRET_KEY, "virtual_files.group_secret", VF_SECRET_PATH);
vf_key!(VF_CREDENTIAL_KEY, "virtual_files.group_credential", VF_CREDENTIAL_PATH);

fn vf_restart_compare(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    fn at(document: &ConfigDocument, path: &ConfigPath) -> Option<Value> {
        let mut segments = path.segments().iter();
        let first = segments.next()?;
        let mut current = document.get(first.as_str());
        for segment in segments {
            current = current?.as_object()?.get(segment.as_str());
        }
        current.cloned()
    }
    Ok(at(active, path) == at(desired, path))
}

#[derive(Default)]
struct VirtualFilesControl {
    presentation_dispatches: AtomicUsize,
}

fn vf_declaration(
    key: FieldKey,
    path: FieldPath,
    fact: &FactKey<Option<String>>,
    default: Option<&FactKey<Option<String>>>,
    apply: ApplyTiming,
    restart: Option<RestartDeclaration>,
    sensitivity: PersistenceSensitivity,
) -> FieldDeclaration {
    FieldDeclaration::new(
        key,
        path,
        fact.id(),
        default.map(|default| default.id()),
        if default.is_some() { FieldAbsent::DefaultFact } else { FieldAbsent::Optional },
        FieldNull::TreatAsAbsent,
        apply,
        restart,
        DisclosurePolicy::OwnerSafeProjection,
        sensitivity,
    )
}

fn vf_eval_text(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: &PresentationKey,
    fact: &FactKey<Option<String>>,
) -> CoreResult<Option<String>> {
    let Some(value) = payload.evaluation(owner, key, fact)? else {
        return Ok(None);
    };
    Ok(value.as_ref().clone())
}

fn vf_push_row(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
    key: PresentationKey,
    field_key: FieldKey,
    value: &str,
    default: Disclosure<Option<SafeDisplayValue>>,
    apply: ApplyTiming,
) -> CoreResult<()> {
    let Some(field) = payload
        .request()
        .metadata
        .field_closure()
        .iter()
        .find(|field| *field.key() == field_key)
    else {
        return Ok(());
    };
    let Disclosure::Known(source) = payload.evidence().source(field) else {
        return Ok(());
    };
    payload.push(
        owner,
        PresentationRow::new(
            key,
            default,
            Disclosure::Known(SafeDisplayValue::string(value)),
            Disclosure::Known(apply),
            Disclosure::Known(source),
        ),
    )
}

fn vf_project(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
) -> CoreResult<()> {
    let key = *payload.request().metadata.key();
    let none = Disclosure::Known(None);
    if key == VF_DEFAULTED_KEY {
        let Some(default) = vf_eval_text(payload, owner, &VF_DEFAULTED_KEY, &VF_DEFAULTED_DEFAULT)?
        else {
            return Ok(());
        };
        let Some(value) = vf_eval_text(payload, owner, &VF_DEFAULTED_KEY, &VF_DEFAULTED_VALUE)? else {
            return Ok(());
        };
        return vf_push_row(
            owner,
            payload,
            VF_DEFAULTED_KEY,
            VF_DEFAULTED_FIELD,
            &value,
            Disclosure::Known(Some(SafeDisplayValue::string(default))),
            ApplyTiming::Immediate,
        );
    }
    if key == VF_PROJECTED_KEY {
        if vf_eval_text(payload, owner, &VF_PROJECTED_KEY, &VF_PROJECTED_FACT)?.is_none() {
            return Ok(());
        }
        return vf_push_row(
            owner,
            payload,
            VF_PROJECTED_KEY,
            VF_PROJECTED_FIELD,
            "projected value",
            none,
            ApplyTiming::Immediate,
        );
    }
    let (field_key, fact, apply) = if key == VF_VALUE_KEY {
        (VF_VALUE_FIELD, &VF_VALUE_FACT, ApplyTiming::Immediate)
    } else if key == VF_OTHER_KEY {
        (VF_OTHER_FIELD, &VF_OTHER_FACT, ApplyTiming::Immediate)
    } else if key == VF_MODE_KEY {
        (VF_MODE_FIELD, &VF_MODE_FACT, ApplyTiming::Immediate)
    } else if key == VF_RESTART_KEY {
        (VF_RESTART_FIELD, &VF_RESTART_FACT, ApplyTiming::Restart)
    } else if key == VF_SECRET_RESTART_KEY {
        (VF_SECRET_RESTART_FIELD, &VF_SECRET_RESTART_FACT, ApplyTiming::Restart)
    } else if key == VF_DOT_KEY {
        (VF_DOT_FIELD, &VF_DOT_FACT, ApplyTiming::Immediate)
    } else if key == VF_SPACE_KEY {
        (VF_SPACE_FIELD, &VF_SPACE_FACT, ApplyTiming::Immediate)
    } else if key == VF_SLASH_KEY {
        (VF_SLASH_FIELD, &VF_SLASH_FACT, ApplyTiming::Immediate)
    } else if key == VF_OPTIONAL_KEY {
        (VF_OPTIONAL_FIELD, &VF_OPTIONAL_FACT, ApplyTiming::Immediate)
    } else if key == VF_TAINTED_KEY {
        (VF_TAINTED_FIELD, &VF_TAINTED_FACT, ApplyTiming::Immediate)
    } else if key == VF_GROUP_KEY {
        (VF_GROUP_FIELD, &VF_GROUP_FACT, ApplyTiming::Immediate)
    } else if key == VF_SECRET_KEY {
        (VF_SECRET_FIELD, &VF_SECRET_FACT, ApplyTiming::Immediate)
    } else if key == VF_CREDENTIAL_KEY {
        (VF_CREDENTIAL_FIELD, &VF_CREDENTIAL_FACT, ApplyTiming::Immediate)
    } else {
        return Ok(());
    };
    let Some(value) = vf_eval_text(payload, owner, &key, fact)? else {
        return Ok(());
    };
    vf_push_row(owner, payload, key, field_key, &value, none, apply)
}

struct VirtualFilesOwner {
    control: Arc<VirtualFilesControl>,
}

#[async_trait]
impl Extension for VirtualFilesOwner {
    fn name(&self) -> &str {
        "virtual_files_test_owner"
    }

    fn after(&self) -> &[&str] {
        &["config_loader"]
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.require_service::<BindingRegistry>()?;
        let restart = RestartDeclaration {
            path: VF_RESTART_PATH,
            comparator_id: "virtual_files_test.exact",
            comparator: vf_restart_compare,
        };
        let secret_restart = RestartDeclaration {
            path: VF_SECRET_RESTART_PATH,
            comparator_id: "virtual_files_test.exact",
            comparator: vf_restart_compare,
        };
        let owner = registry.register_owner(OwnerDeclaration::new(
            "virtual_files_test_owner",
            "demo",
            "virtual_files_test_owner.validate",
            SectionAbsent::Defaults,
            SectionNull::TreatAsAbsent,
            PartialSection::FillFieldDefaults,
            UnknownFields::Ignore,
            vec![
                vf_declaration(VF_VALUE_FIELD, VF_VALUE_PATH, &VF_VALUE_FACT, None, ApplyTiming::Immediate, None, PersistenceSensitivity::Ordinary),
                vf_declaration(VF_OTHER_FIELD, VF_OTHER_PATH, &VF_OTHER_FACT, None, ApplyTiming::Immediate, None, PersistenceSensitivity::Ordinary),
                vf_declaration(VF_MODE_FIELD, VF_MODE_PATH, &VF_MODE_FACT, None, ApplyTiming::Immediate, None, PersistenceSensitivity::Ordinary),
                vf_declaration(VF_RESTART_FIELD, VF_RESTART_PATH, &VF_RESTART_FACT, None, ApplyTiming::Restart, Some(restart), PersistenceSensitivity::Ordinary),
                vf_declaration(VF_SECRET_RESTART_FIELD, VF_SECRET_RESTART_PATH, &VF_SECRET_RESTART_FACT, None, ApplyTiming::Restart, Some(secret_restart), PersistenceSensitivity::Sensitive),
                vf_declaration(VF_DEFAULTED_FIELD, VF_DEFAULTED_PATH, &VF_DEFAULTED_VALUE, Some(&VF_DEFAULTED_DEFAULT), ApplyTiming::Immediate, None, PersistenceSensitivity::Ordinary),
                vf_declaration(VF_PROJECTED_FIELD, VF_PROJECTED_PATH, &VF_PROJECTED_FACT, None, ApplyTiming::Immediate, None, PersistenceSensitivity::Ordinary),
                vf_declaration(VF_DOT_FIELD, VF_DOT_PATH, &VF_DOT_FACT, None, ApplyTiming::Immediate, None, PersistenceSensitivity::Ordinary),
                vf_declaration(VF_SPACE_FIELD, VF_SPACE_PATH, &VF_SPACE_FACT, None, ApplyTiming::Immediate, None, PersistenceSensitivity::Ordinary),
                vf_declaration(VF_SLASH_FIELD, VF_SLASH_PATH, &VF_SLASH_FACT, None, ApplyTiming::Immediate, None, PersistenceSensitivity::Ordinary),
                vf_declaration(VF_OPTIONAL_FIELD, VF_OPTIONAL_PATH, &VF_OPTIONAL_FACT, None, ApplyTiming::Immediate, None, PersistenceSensitivity::Ordinary),
                vf_declaration(VF_TAINTED_FIELD, VF_TAINTED_PATH, &VF_TAINTED_FACT, None, ApplyTiming::Immediate, None, PersistenceSensitivity::Ordinary),
                vf_declaration(VF_GROUP_FIELD, VF_GROUP_PATH, &VF_GROUP_FACT, None, ApplyTiming::Immediate, None, PersistenceSensitivity::Ordinary),
                vf_declaration(VF_SECRET_FIELD, VF_SECRET_PATH, &VF_SECRET_FACT, None, ApplyTiming::Immediate, None, PersistenceSensitivity::Sensitive),
                vf_declaration(VF_CREDENTIAL_FIELD, VF_CREDENTIAL_PATH, &VF_CREDENTIAL_FACT, None, ApplyTiming::Immediate, None, PersistenceSensitivity::Credential),
                FieldDeclaration::new(
                    VF_HIDDEN_FIELD,
                    VF_HIDDEN_PATH,
                    VF_HIDDEN_FACT.id(),
                    None,
                    FieldAbsent::Optional,
                    FieldNull::TreatAsAbsent,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::Withhold,
                    PersistenceSensitivity::Ordinary,
                ),
            ],
        ));
        let context = || ConfigResolutionContext::new(None);
        owner.register_fact(FactDeclaration::new(VF_VALUE_FACT, context(), [VF_VALUE_FIELD], [], vf_value_fact))?;
        owner.register_fact(FactDeclaration::new(VF_OTHER_FACT, context(), [VF_OTHER_FIELD], [], vf_other_fact))?;
        owner.register_fact(FactDeclaration::new(VF_MODE_FACT, context(), [VF_MODE_FIELD], [], vf_mode_fact))?;
        owner.register_fact(FactDeclaration::new(VF_RESTART_FACT, context(), [VF_RESTART_FIELD], [], vf_restart_fact))?;
        owner.register_fact(FactDeclaration::new(VF_SECRET_RESTART_FACT, context(), [VF_SECRET_RESTART_FIELD], [], vf_secret_restart_fact))?;
        owner.register_fact(FactDeclaration::new(VF_DEFAULTED_DEFAULT, context(), [], [], vf_defaulted_default))?;
        owner.register_fact(FactDeclaration::new(VF_DEFAULTED_VALUE, context(), [VF_DEFAULTED_FIELD], [InputDeclaration::required(VF_DEFAULTED_DEFAULT)], vf_defaulted_value))?;
        owner.register_fact(FactDeclaration::new(VF_PROJECTED_FACT, context(), [VF_PROJECTED_FIELD], [], vf_projected_fact))?;
        owner.register_fact(FactDeclaration::new(VF_DOT_FACT, context(), [VF_DOT_FIELD], [], vf_dot_fact))?;
        owner.register_fact(FactDeclaration::new(VF_SPACE_FACT, context(), [VF_SPACE_FIELD], [], vf_space_fact))?;
        owner.register_fact(FactDeclaration::new(VF_SLASH_FACT, context(), [VF_SLASH_FIELD], [], vf_slash_fact))?;
        owner.register_fact(FactDeclaration::new(VF_OPTIONAL_FACT, context(), [VF_OPTIONAL_FIELD], [], vf_optional_fact))?;
        owner.register_fact(FactDeclaration::new(VF_TAINTED_FACT, context(), [VF_TAINTED_FIELD], [], vf_tainted_fact))?;
        owner.register_fact(FactDeclaration::new(VF_GROUP_FACT, context(), [VF_GROUP_FIELD], [], vf_group_fact))?;
        owner.register_fact(FactDeclaration::new(VF_SECRET_FACT, context(), [VF_SECRET_FIELD], [], vf_secret_fact))?;
        owner.register_fact(FactDeclaration::new(VF_CREDENTIAL_FACT, context(), [VF_CREDENTIAL_FIELD], [], vf_credential_fact))?;
        owner.register_fact(FactDeclaration::new(VF_HIDDEN_FACT, context(), [VF_HIDDEN_FIELD], [], vf_hidden_fact))?;
        owner.register_presentation(PresentationDeclaration::new(VF_VALUE_KEY, "ordinary public value", [VF_VALUE_FACT.id()], [VF_VALUE_FIELD]).with_syntax(InputSyntax::String))?;
        owner.register_presentation(PresentationDeclaration::new(VF_OTHER_KEY, "another public value", [VF_OTHER_FACT.id()], [VF_OTHER_FIELD]).with_guide(VF_GUIDE))?;
        owner.register_presentation(PresentationDeclaration::new(VF_MODE_KEY, "selector mode", [VF_MODE_FACT.id()], [VF_MODE_FIELD]).with_syntax(InputSyntax::Enum(VF_MODE_VALUES)))?;
        owner.register_presentation(PresentationDeclaration::new(VF_RESTART_KEY, "restart-required value", [VF_RESTART_FACT.id()], [VF_RESTART_FIELD]))?;
        owner.register_presentation(PresentationDeclaration::new(VF_SECRET_RESTART_KEY, "write-only restart value", [VF_SECRET_RESTART_FACT.id()], [VF_SECRET_RESTART_FIELD]))?;
        owner.register_presentation(PresentationDeclaration::new(VF_DEFAULTED_KEY, "defaulted public value", [VF_DEFAULTED_DEFAULT.id(), VF_DEFAULTED_VALUE.id()], [VF_DEFAULTED_FIELD]))?;
        owner.register_presentation(PresentationDeclaration::new(VF_PROJECTED_KEY, "owner projected value", [VF_PROJECTED_FACT.id()], [VF_PROJECTED_FIELD]))?;
        owner.register_presentation(PresentationDeclaration::new(VF_DOT_KEY, "dotted key value", [VF_DOT_FACT.id()], [VF_DOT_FIELD]).with_guide(VF_GUIDE))?;
        owner.register_presentation(PresentationDeclaration::new(VF_SPACE_KEY, "spaced key value", [VF_SPACE_FACT.id()], [VF_SPACE_FIELD]))?;
        owner.register_presentation(PresentationDeclaration::new(VF_SLASH_KEY, "slashed key value", [VF_SLASH_FACT.id()], [VF_SLASH_FIELD]))?;
        owner.register_presentation(PresentationDeclaration::new(VF_OPTIONAL_KEY, "optional public value", [VF_OPTIONAL_FACT.id()], [VF_OPTIONAL_FIELD]))?;
        owner.register_presentation(PresentationDeclaration::new(VF_TAINTED_KEY, "tainted public value", [VF_TAINTED_FACT.id()], [VF_TAINTED_FIELD]))?;
        owner.register_presentation(PresentationDeclaration::new(VF_GROUP_KEY, "enclosing public group", [VF_GROUP_FACT.id()], [VF_GROUP_FIELD]))?;
        owner.register_presentation(PresentationDeclaration::new(VF_SECRET_KEY, "write-only secret", [VF_SECRET_FACT.id()], [VF_SECRET_FIELD]).with_guide(VF_GUIDE))?;
        owner.register_presentation(PresentationDeclaration::new(VF_CREDENTIAL_KEY, "write-only credential", [VF_CREDENTIAL_FACT.id()], [VF_CREDENTIAL_FIELD]))?;
        scope.config_store().declare_restart_required_with_comparator(
            ConfigPath::new(["demo", "restart"])?,
            "virtual_files_test.exact",
            vf_restart_compare,
        )?;
        scope.config_store().declare_restart_required_with_comparator(
            ConfigPath::new(["demo", "secret_restart"])?,
            "virtual_files_test.exact",
            vf_restart_compare,
        )?;
        let owner = Arc::new(owner);
        let control = Arc::clone(&self.control);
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
                    batch.for_owner(&owner, |payload| vf_project(&owner, payload))?;
                    Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
                })
            },
        )?;
        Ok(())
    }
}

const VF_DEFAULT_TOML: &str = r#"[demo]
value = "file value"
other = "file other"
mode = "fast"
restart = "active"
secret_restart = "secret active"
projected = "raw value"
"a.b" = "dotted"
"with space" = "spaced"
"a/b" = "slashed"

[demo.group]
secret = "top-secret"
credential = "cred-value"
"#;

struct VirtualFilesHarness {
    harness: Harness,
    control: Arc<VirtualFilesControl>,
    preinstalled_registry: Option<Arc<VirtualFileRegistry>>,
}

fn vf_engine(
    extension: Arc<ConfigLoaderExtension>,
    initial: Value,
    owner: Option<Arc<dyn Extension>>,
    extras: Vec<Arc<dyn Extension>>,
) -> Engine {
    let loader: Arc<dyn Extension> = extension;
    let mut builder = EngineBuilder::new()
        .with_config_source_coordinator("config_loader")
        .with_initial_config(document(initial))
        .register_arc(loader)
        .expect("register config loader extension");
    if let Some(owner) = owner {
        builder = builder
            .register_arc(owner)
            .expect("register virtual files owner");
    }
    for extra in extras {
        builder = builder
            .register_arc(extra)
            .expect("register extra test extension");
    }
    builder.build().expect("build virtual files engine")
}

async fn vf_harness_with(
    environment: MapEnvironment,
    preset: Value,
    preinstalled_registry: bool,
    runner: Option<Arc<dyn CommandRunner>>,
    extras: Vec<Arc<dyn Extension>>,
) -> VirtualFilesHarness {
    let core = match runner {
        Some(runner) => LoaderCore::for_test_with_runner(Arc::new(environment), None, runner),
        None => LoaderCore::for_test(Arc::new(environment), None),
    };
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(core),
    });
    let control = Arc::new(VirtualFilesControl::default());
    let owner: Arc<dyn Extension> = Arc::new(VirtualFilesOwner {
        control: Arc::clone(&control),
    });
    let engine = vf_engine(Arc::clone(&extension), preset, Some(Arc::clone(&owner)), extras);
    let scope = engine.root_scope();
    let preinstalled_registry = if preinstalled_registry {
        let registry = Arc::new(VirtualFileRegistry::new());
        scope
            .register_service::<VirtualFileRegistry>(Arc::clone(&registry))
            .expect("register canonical root VirtualFileRegistry");
        Some(registry)
    } else {
        None
    };
    engine.init().await.expect("initialize virtual files engine");
    VirtualFilesHarness {
        harness: Harness {
            extension,
            scope,
            signal: None,
            _public_owner: Some(owner),
        },
        control,
        preinstalled_registry,
    }
}

async fn vf_harness(environment: MapEnvironment, preset: Value) -> VirtualFilesHarness {
    vf_harness_with(environment, preset, false, None, Vec::new()).await
}

fn vf_file(contents: &str) -> (TempDir, PathBuf) {
    let directory = TempDir::new().expect("unique temporary directory");
    let path = directory.path().join("rcode.toml");
    write_file(&path, contents);
    (directory, path)
}

fn vf_environment(path: &Path) -> MapEnvironment {
    MapEnvironment::new().with("RCODE_CONFIG", path_string(path))
}

fn vf_preset() -> Value {
    json!({ "config_loader": { "watch_enabled": false } })
}

async fn vf_default_harness() -> (TempDir, VirtualFilesHarness) {
    let (directory, path) = vf_file(VF_DEFAULT_TOML);
    let harness = vf_harness(vf_environment(&path), vf_preset()).await;
    (directory, harness)
}

struct ScopedVirtualFileProvider {
    provider: Arc<dyn VirtualFileProvider>,
    scope: Scope,
}

impl ScopedVirtualFileProvider {
    async fn read(&self, request: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> {
        self.provider.read(&self.scope, request).await
    }

    async fn commit(&self, request: &VirtualFileRequest, commit: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult> {
        self.provider.commit(&self.scope, request, commit).await
    }

    async fn default_action(&self, request: &VirtualFileRequest) -> FileAction {
        self.provider.default_action(request).await
    }
}

fn vf_provider(scope: &Scope) -> Arc<ScopedVirtualFileProvider> {
    Arc::new(ScopedVirtualFileProvider {
        provider: scope
            .require_service::<VirtualFileRegistry>()
            .expect("canonical root VirtualFileRegistry registered")
            .get("config")
            .expect("config provider registered")
            .provider()
            .clone(),
        scope: scope.clone(),
    })
}

fn vf_request(intent: FileOperation, path: &str) -> VirtualFileRequest {
    VirtualFileRequest {
        agent: AgentContextState {
            session_id: SessionId::new("vf-session"),
            agent_id: AgentId::new("vf-agent"),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        },
        turn: TurnState {
            session_id: SessionId::new("vf-session"),
            agent_id: AgentId::new("vf-agent"),
            turn_id: TurnId::new("vf-turn"),
            iteration: 0,
            provider: "test".into(),
            model: "test:default".into(),
            started_at_ms: 1,
        },
        intent,
        path: path.to_string(),
    }
}

async fn vf_read(
    provider: &Arc<ScopedVirtualFileProvider>,
    intent: FileOperation,
    path: &str,
) -> CoreResult<Option<VirtualFileSnapshot>> {
    provider.read(&vf_request(intent, path)).await
}

async fn vf_read_ok(
    provider: &Arc<ScopedVirtualFileProvider>,
    intent: FileOperation,
    path: &str,
) -> VirtualFileSnapshot {
    vf_read(provider, intent, path)
        .await
        .unwrap_or_else(|error| panic!("read {path} failed: {error:?}"))
        .unwrap_or_else(|| panic!("read {path} returned missing"))
}

async fn vf_commit(
    provider: &Arc<ScopedVirtualFileProvider>,
    intent: FileOperation,
    path: &str,
    expected: VirtualFileExpected,
    change: VirtualFileChange,
) -> CoreResult<VirtualFileCommitResult> {
    provider
        .commit(
            &vf_request(intent, path),
            VirtualFileCommit { expected, change },
        )
        .await
}

async fn vf_put(
    provider: &Arc<ScopedVirtualFileProvider>,
    intent: FileOperation,
    path: &str,
    expected: VirtualFileExpected,
    text: &str,
) -> CoreResult<VirtualFileCommitResult> {
    vf_commit(
        provider,
        intent,
        path,
        expected,
        VirtualFileChange::Put { text: text.to_string() },
    )
    .await
}

async fn vf_default_action(
    provider: &Arc<ScopedVirtualFileProvider>,
    intent: FileOperation,
    path: &str,
) -> FileAction {
    provider.default_action(&vf_request(intent, path)).await
}

const VF_GUIDE: &str = "# Synthetic usage guide\n\nIllustrative synthetic example only; see the owning definition for syntax.\n";

const VF_DIAG_UNKNOWN_ROUTE: (&str, &str) = (
    "config virtual file route is not supported",
    "Use config://values/<key>, config://groups/, config://definitions/<key>, or config://guides/<key>.",
);
const VF_DIAG_MISSING_KEY: (&str, &str) = (
    "config virtual file route is missing a key",
    "Use config://values/<key>, config://groups/, config://definitions/<key>, or config://guides/<key>.",
);
const VF_DIAG_GROUPS_SLASH: (&str, &str) = (
    "config groups route requires a trailing slash",
    "Use config://groups/.",
);
const VF_DIAG_CANONICAL: (&str, &str) = (
    "config virtual file path is not canonical",
    "Use a canonical TOML dotted key or prefix with bare ASCII letters, digits, _ or -, or basic-quoted segments for other characters, without whitespace, alternate quote styles, or extra expressions.",
);
const VF_DIAG_READ_ONLY: (&str, &str) = (
    "config metadata routes are read-only",
    "Use Read with config://groups/, config://definitions/<key>, or config://guides/<key>; change settings with config://values/<key>.",
);
const VF_DIAG_WRITE_ONLY: (&str, &str) = (
    "config value is write-only and cannot be read",
    "Use Write with config://values/<key> to replace the value; Read and Edit are not allowed.",
);
const VF_DIAG_INVALID_TOML: (&str, &str) = (
    "config value must be one valid nonexecutable TOML value",
    "Submit exactly one plain TOML value with no key assignment, table header, extra expression, or executable ! string; escape a literal leading ! as \\!.",
);
const VF_DIAG_CONFLICT: (&str, &str) = (
    "config value version does not match the current state",
    "Re-read the target with the same intent to get its current version token, then retry; Missing expectations are not accepted.",
);
const VF_DIAG_UNSUPPORTED: (&str, &str) = (
    "config values support only put changes",
    "Submit a Put to config://values/<key>; Delete and Move are not supported.",
);
const VF_DIAG_FORBIDDEN: (&str, &str) = (
    "config path is not accessible or changeable through the virtual file surface",
    "Use a concrete setting key; config_loader.path, config_loader.env_prefix, and their ancestors are managed through startup configuration sources.",
);
const VF_DIAG_UNAVAILABLE: (&str, &str) = (
    "config value is unavailable",
    "Use config://groups/ to list public keys and config://definitions/<key> for metadata; only declared safely readable settings can be read.",
);
const VF_DIAG_REJECTED: (&str, &str) = (
    "config value was rejected by configuration validation",
    "Match the owning setting's declared syntax and constraints, then retry; use /config set in the CLI for the owner diagnostic.",
);
const VF_DIAG_METADATA: (&str, &str) = (
    "config metadata is unavailable",
    "Verify the registered public owner declarations and retry config://groups/, config://definitions/<key>, or config://guides/<key>.",
);
const VF_DIAG_PROVIDER: (&str, &str) = (
    "config virtual file provider is unavailable",
    "Wait for config_loader startup or shutdown to finish and retry in an active session.",
);

fn vf_error_message<T: std::fmt::Debug>(result: CoreResult<T>, forbidden: &[&str]) -> String {
    let error = result.expect_err("expected a fixed provider error");
    let message = match error {
        CoreError::External { extension, message } => {
            assert_eq!(extension, "config_loader", "provider error extension");
            message
        }
        other => panic!("expected config_loader External error, got {other:?}"),
    };
    assert!(
        !message.is_empty(),
        "provider error message is fixed and nonempty"
    );
    assert_eq!(
        message.matches('\n').count(),
        1,
        "provider error is exactly two lines: {message:?}"
    );
    let (reason, remediation) = message.split_once('\n').expect("provider reason and remediation");
    assert!(!reason.is_empty(), "provider error reason is nonempty");
    assert!(!remediation.is_empty(), "provider error remediation is nonempty");
    assert!(
        reason.chars().all(|character| !character.is_control()),
        "provider reason is terminal-safe: {reason:?}"
    );
    assert!(
        remediation
            .chars()
            .all(|character| !character.is_control()),
        "provider remediation is terminal-safe: {remediation:?}"
    );
    for value in forbidden {
        assert!(
            !reason.contains(value) && !remediation.contains(value),
            "provider error leaked forbidden value {value:?}: {message}"
        );
    }
    message
}

fn vf_error_pair<T: std::fmt::Debug>(
    result: CoreResult<T>,
    expected: (&str, &str),
    forbidden: &[&str],
) -> String {
    let message = vf_error_message(result, forbidden);
    assert_eq!(
        message,
        format!("{}\n{}", expected.0, expected.1),
        "fixed provider diagnostic pair"
    );
    message
}

fn vf_token(snapshot: &VirtualFileSnapshot) -> VirtualFileVersion {
    snapshot.version.clone()
}

fn vf_version(value: &str) -> VirtualFileExpected {
    VirtualFileExpected::Version(VirtualFileVersion(value.to_string()))
}

fn vf_overlay_has(harness: &Harness, path: &[&str]) -> bool {
    let key: Vec<String> = path.iter().map(|segment| (*segment).to_string()).collect();
    crate::lock(&harness.extension.core.state)
        .overlay
        .contains_key(&key)
}

fn vf_demo_raw(harness: &Harness, path: &[&str]) -> Option<Value> {
    let snapshot = harness.scope.config();
    let mut current = snapshot.raw_section("demo")?;
    for segment in path {
        current = current.as_object()?.get(*segment)?;
    }
    Some(current.clone())
}

fn vf_assert_no_events<T: Send + Sync + 'static, U: Send + Sync + 'static>(
    activity: &mut EventReceiver<T>,
    messages: &mut EventReceiver<U>,
) {
    assert!(
        activity.drain_observer_snapshot().expect("drain activity observer").is_empty(),
        "provider operations create no activity completion"
    );
    assert!(
        messages.drain_observer_snapshot().expect("drain operation messages").is_empty(),
        "provider operations create no operation message"
    );
}

struct DummyVirtualFileProvider;

#[async_trait]
impl VirtualFileProvider for DummyVirtualFileProvider {
    async fn read(&self, _scope: &Scope, _request: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> {
        Ok(None)
    }
    async fn commit(
        &self,
        _scope: &Scope,
        _request: &VirtualFileRequest,
        _commit: VirtualFileCommit,
    ) -> CoreResult<VirtualFileCommitResult> {
        Err(CoreError::External {
            extension: "virtual_files".to_string(),
            message: "dummy provider".to_string(),
        })
    }
}

struct NoopExtension;

#[async_trait]
impl Extension for NoopExtension {
    fn name(&self) -> &str {
        "virtual_files_noop"
    }
    async fn init(&self, _scope: &Scope) -> CoreResult<()> {
        Ok(())
    }
}

#[tokio::test]
async fn virtual_files_metadata_routes_and_default_actions() {
    let (_directory, vh) = vf_default_harness().await;
    let harness = &vh.harness;
    let provider = vf_provider(&harness.scope);
    let dispatches_before = vh.control.presentation_dispatches.load(Ordering::SeqCst);
    let version_before = harness.scope.config().version();

    let groups = vf_read_ok(&provider, FileOperation::Read, "groups/").await;
    assert!(groups.feedback.is_none());
    let groups_value: Value = serde_json::from_str(&groups.text).expect("groups JSON parses");
    let array = groups_value.as_array().expect("groups is JSON array");
    for entry in array {
        let object = entry.as_object().expect("groups entry object");
        let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
        keys.sort();
        assert_eq!(keys, vec!["description", "key", "path"]);
    }
    let mut sorted: Vec<(String, String)> = array
        .iter()
        .map(|entry| {
            (
                entry["path"].as_str().unwrap().to_string(),
                entry["key"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    let original = sorted.clone();
    sorted.sort();
    assert_eq!(sorted, original, "groups sorted by (canonical path, key)");
    let paths: Vec<&str> = array
        .iter()
        .map(|entry| entry["path"].as_str().unwrap())
        .collect();
    assert!(paths.contains(&"config_loader.watch_enabled"));
    assert!(paths.contains(&"demo.\"a.b\""));
    assert!(paths.contains(&"demo.\"a/b\""));
    assert!(paths.contains(&"demo.\"with space\""));
    assert!(paths.contains(&"demo.group.secret"));
    assert!(paths.contains(&"demo.group.credential"));
    assert!(array.iter().all(|entry| !entry.to_string().contains("top-secret")));

    let repeated_groups = vf_read_ok(&provider, FileOperation::Read, "groups/").await;
    assert_eq!(repeated_groups.text, groups.text);
    assert_eq!(repeated_groups.version, groups.version);
    assert!(repeated_groups.feedback.is_none());

    let group_prefix = vf_read_ok(&provider, FileOperation::Read, "groups/demo.group").await;
    let prefix_value: Value = serde_json::from_str(&group_prefix.text).expect("prefix JSON");
    let prefix_paths: Vec<&str> = prefix_value
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["path"].as_str().unwrap())
        .collect();
    assert_eq!(
        prefix_paths,
        vec!["demo.group", "demo.group.credential", "demo.group.secret"]
    );

    let quoted_group = vf_read_ok(&provider, FileOperation::Read, "groups/demo.\"a.b\"").await;
    let quoted_value: Value = serde_json::from_str(&quoted_group.text).expect("quoted prefix");
    assert_eq!(quoted_value.as_array().unwrap().len(), 1);
    assert_eq!(quoted_value[0]["path"], "demo.\"a.b\"");
    let empty_group = vf_read_ok(&provider, FileOperation::Read, "groups/no_such_prefix").await;
    assert_eq!(empty_group.text, "[]");

    let definition = vf_read_ok(&provider, FileOperation::Read, "definitions/demo.value").await;
    let definition_value: Value =
        serde_json::from_str(&definition.text).expect("definition JSON");
    assert_eq!(
        definition_value,
        json!({
            "key": "virtual_files.value",
            "path": "demo.value",
            "description": "ordinary public value",
            "syntax": { "kind": "string" }
        })
    );
    let mode = vf_read_ok(&provider, FileOperation::Read, "definitions/demo.mode").await;
    let mode_value: Value = serde_json::from_str(&mode.text).expect("mode definition");
    assert_eq!(
        mode_value["syntax"],
        json!({ "kind": "enum", "values": ["fast", "safe"] })
    );
    let other = vf_read_ok(&provider, FileOperation::Read, "definitions/demo.other").await;
    let other_value: Value = serde_json::from_str(&other.text).expect("other definition");
    assert_eq!(other_value["syntax"], Value::Null);
    assert_eq!(other_value["guide_uri"], "config://guides/demo.other");
    assert!(
        !other.text.contains("Synthetic usage guide"),
        "definitions never embed the guide body"
    );
    let watch = vf_read_ok(
        &provider,
        FileOperation::Read,
        "definitions/config_loader.watch_enabled",
    )
    .await;
    let watch_value: Value = serde_json::from_str(&watch.text).expect("watch definition");
    assert_eq!(watch_value["syntax"], json!({ "kind": "bool" }));
    assert_eq!(
        watch_value["guide_uri"],
        "config://guides/config_loader.watch_enabled"
    );
    for key in [
        "config_loader.path",
        "config_loader.env_prefix",
        "config_loader.watch_enabled",
        "config_loader.debounce_ms",
    ] {
        let definition = vf_read_ok(
            &provider,
            FileOperation::Read,
            &format!("definitions/{key}"),
        )
        .await;
        let definition_value: Value =
            serde_json::from_str(&definition.text).expect("loader definition JSON");
        assert_eq!(definition_value["guide_uri"], format!("config://guides/{key}"));
        let guide = vf_read_ok(&provider, FileOperation::Read, &format!("guides/{key}")).await;
        assert!(!guide.text.trim().is_empty(), "owner guide is nonblank for {key}");
        assert!(guide.text.chars().count() <= 8000);
        assert!(guide
            .text
            .chars()
            .all(|character| character == '\n' || character == '\t' || !character.is_control()));
        assert!(
            !guide.text.contains("rcode.toml"),
            "owner guide must not include current configured data for {key}"
        );
    }
    let quoted_def = vf_read_ok(&provider, FileOperation::Read, "definitions/demo.\"a.b\"").await;
    let quoted_def_value: Value =
        serde_json::from_str(&quoted_def.text).expect("quoted definition");
    assert_eq!(quoted_def_value["path"], "demo.\"a.b\"");
    assert_eq!(
        quoted_def_value["guide_uri"],
        "config://guides/demo.\"a.b\""
    );
    assert!(
        !definition.text.contains("guide_uri"),
        "definition without a guide omits guide_uri"
    );
    assert!(
        vf_read(&provider, FileOperation::Read, "definitions/demo.unknown")
            .await
            .expect("unregistered definition query succeeds")
            .is_none()
    );
    assert!(vf_read(&provider, FileOperation::Read, "definitions/demo")
        .await
        .expect("unregistered root query succeeds")
        .is_none());
    let secret_definition = vf_read_ok(
        &provider,
        FileOperation::Read,
        "definitions/demo.group.secret",
    )
    .await;
    let secret_definition_value: Value =
        serde_json::from_str(&secret_definition.text).expect("secret definition JSON");
    assert_eq!(secret_definition_value["path"], "demo.group.secret");
    assert_eq!(secret_definition_value["description"], "write-only secret");
    assert_eq!(
        secret_definition_value["guide_uri"],
        "config://guides/demo.group.secret"
    );
    assert!(!secret_definition.text.contains("top-secret"));

    let other_guide = vf_read_ok(&provider, FileOperation::Read, "guides/demo.other").await;
    assert_eq!(other_guide.text, VF_GUIDE);
    assert!(other_guide.feedback.is_none());
    assert_ne!(
        other_guide.version, other.version,
        "guide and definition routes carry distinct stable tokens"
    );
    let repeated_guide = vf_read_ok(&provider, FileOperation::Read, "guides/demo.other").await;
    assert_eq!(repeated_guide.text, other_guide.text);
    assert_eq!(repeated_guide.version, other_guide.version);
    let quoted_guide = vf_read_ok(&provider, FileOperation::Read, "guides/demo.\"a.b\"").await;
    assert_eq!(quoted_guide.text, VF_GUIDE);
    let secret_guide = vf_read_ok(&provider, FileOperation::Read, "guides/demo.group.secret").await;
    assert_eq!(secret_guide.text, VF_GUIDE, "write-only metadata may carry a public guide");
    assert!(!secret_guide.text.contains("top-secret"));
    for path in [
        "guides/demo.value",
        "guides/demo.unknown",
        "guides/demo.hidden",
        "guides/demo.group",
        "guides/demo",
    ] {
        assert!(
            vf_read(&provider, FileOperation::Read, path)
                .await
                .unwrap_or_else(|error| panic!("guide query {path} failed: {error:?}"))
                .is_none(),
            "absent, unregistered, nonpublic, or guideless metadata returns no guide: {path}"
        );
    }
    for path in [
        "groups/demo.",
        "groups/demo..group",
        "groups/demo.'a.b'",
        "groups/[demo]",
        "groups/%64emo",
        "groups/demo.group ",
        "groups/demo.group=1",
        "definitions/demo.",
        "definitions/demo..value",
        "definitions/demo.'a.b'",
        "definitions/[demo]",
        "definitions/%64emo",
        "definitions/demo.value=1",
        "definitions/demo.value ",
        "guides/demo.",
        "guides/demo..other",
        "guides/demo.'a.b'",
        "guides/[demo]",
        "guides/%64emo",
        "guides/demo.other=1",
        "guides/demo.other ",
    ] {
        for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
            vf_error_pair(
                vf_read(&provider, intent, path).await,
                VF_DIAG_CANONICAL,
                &[],
            );
        }
    }
    for path in [
        "values",
        "values/",
        "definitions",
        "definitions/",
        "guides",
        "guides/",
    ] {
        for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
            vf_error_pair(
                vf_read(&provider, intent, path).await,
                VF_DIAG_MISSING_KEY,
                &[],
            );
        }
    }
    for path in ["schemas/demo", "schemas/demo.value", "value/demo.value"] {
        for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
            vf_error_pair(
                vf_read(&provider, intent, path).await,
                VF_DIAG_UNKNOWN_ROUTE,
                &[],
            );
        }
    }
    for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
        vf_error_pair(
            vf_read(&provider, intent, "groups").await,
            VF_DIAG_GROUPS_SLASH,
            &[],
        );
    }
    for path in [
        "groups/\"\"",
        "groups/demo.\"\"",
        "definitions/\"\"",
        "definitions/demo.\"\"",
        "guides/\"\"",
        "guides/demo.\"\"",
    ] {
        assert_eq!(
            vf_default_action(&provider, FileOperation::Read, path).await,
            FileAction::Ask,
            "quoted blank metadata route requires approval: {path}"
        );
        for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
            vf_error_pair(
                vf_read(&provider, intent, path).await,
                VF_DIAG_CANONICAL,
                &[],
            );
        }
    }
    for path in ["values/\"\"", "values/demo.\"\""] {
        for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
            vf_error_pair(
                vf_read(&provider, intent, path).await,
                VF_DIAG_CANONICAL,
                &[],
            );
        }
    }
    assert_eq!(
        vh.control.presentation_dispatches.load(Ordering::SeqCst),
        dispatches_before,
        "metadata routes never invoke the presentation hook"
    );

    for path in [
        "groups/",
        "groups/demo",
        "groups/demo.group",
        "definitions/demo.value",
        "definitions/demo.unknown",
        "definitions/demo.\"a.b\"",
        "guides/demo.other",
        "guides/demo.value",
        "guides/demo.unknown",
        "guides/demo.\"a.b\"",
    ] {
        assert_eq!(
            vf_default_action(&provider, FileOperation::Read, path).await,
            FileAction::Allow,
            "metadata Read defaults to Allow for {path}"
        );
        for intent in [FileOperation::Write, FileOperation::Edit] {
            assert_eq!(
                vf_default_action(&provider, intent, path).await,
                FileAction::Ask,
                "non-Read metadata intent requires approval for {path}"
            );
        }
    }
    for path in [
        "values/demo.value",
        "values/demo.\"a.b\"",
        "values",
        "values/",
        "groups",
        "groups//",
        "groups/demo.",
        "definitions",
        "definitions/",
        "definitions/demo.",
        "guides",
        "guides/",
        "guides/demo.",
        "guides/demo.'a.b'",
        "values/demo..value",
        "values/demo.value.",
        "values/demo.'a.b'",
        "values/ demo.value",
        "values/demo.%76alue",
        "values/Demo.value",
        "values/demo.value=1",
        "values/[demo]",
        "schemas/demo.value",
    ] {
        for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
            let action = vf_default_action(&provider, intent, path).await;
            assert_eq!(action, FileAction::Ask, "default_action({intent:?}, {path})");
        }
    }
    assert_eq!(
        vh.control.presentation_dispatches.load(Ordering::SeqCst),
        dispatches_before,
        "default_action performs no value read or presentation dispatch"
    );
    assert_eq!(harness.scope.config().version(), version_before);
}

#[tokio::test]
async fn virtual_files_values_reads_released_projection_and_rejects_write_only() {
    let (_directory, vh) = vf_default_harness().await;
    let harness = &vh.harness;
    let provider = vf_provider(&harness.scope);
    let dispatches_before = vh.control.presentation_dispatches.load(Ordering::SeqCst);
    let version_before = harness.scope.config().version();

    let value = vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await;
    assert_eq!(value.text, "\"file value\"");
    assert!(value.feedback.is_none());
    let value_token = vf_token(&value);
    let repeated = vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await;
    assert_eq!(repeated.version, value_token, "repeated Read reuses the stable token");
    assert_eq!(repeated.text, value.text);
    let edit_preimage = vf_read_ok(&provider, FileOperation::Edit, "values/demo.value").await;
    assert_eq!(edit_preimage.version, value_token, "Read and Edit share one token kind");
    assert_eq!(edit_preimage.text, value.text);
    assert!(edit_preimage.feedback.is_none());
    assert!(
        vh.control.presentation_dispatches.load(Ordering::SeqCst) > dispatches_before,
        "values reads use the released CQC presentation hook"
    );

    let write_preimage = vf_read_ok(&provider, FileOperation::Write, "values/demo.value").await;
    assert_eq!(write_preimage.text, "");
    assert!(write_preimage.feedback.is_none());
    let blind_token = vf_token(&write_preimage);
    assert_ne!(blind_token, value_token, "blind Write token is distinct from readable token");
    let repeated_blind = vf_read_ok(&provider, FileOperation::Write, "values/demo.value").await;
    assert_eq!(repeated_blind.version, blind_token);
    assert_eq!(repeated_blind.text, "");

    assert_eq!(vf_demo_raw(harness, &["defaulted"]), None);
    let defaulted = vf_read_ok(&provider, FileOperation::Read, "values/demo.defaulted").await;
    assert_eq!(defaulted.text, "\"built default\"");
    assert!(defaulted.feedback.is_none());
    assert_eq!(vf_demo_raw(harness, &["projected"]).unwrap(), json!("raw value"));
    let projected = vf_read_ok(&provider, FileOperation::Read, "values/demo.projected").await;
    assert_eq!(projected.text, "\"projected value\"");
    assert_ne!(projected.version, value_token);

    for (path, expected) in [
        ("values/demo.\"a.b\"", "\"dotted\""),
        ("values/demo.\"with space\"", "\"spaced\""),
        ("values/demo.\"a/b\"", "\"slashed\""),
    ] {
        let snapshot = vf_read_ok(&provider, FileOperation::Read, path).await;
        assert_eq!(snapshot.text, expected, "canonical quoted key read {path}");
        assert!(snapshot.feedback.is_none());
    }
    let watch = vf_read_ok(&provider, FileOperation::Read, "values/config_loader.watch_enabled").await;
    assert_eq!(watch.text, "false");

    for path in ["values/demo.optional", "values/demo.unknown", "values/demo.hidden"] {
        vf_error_pair(
            vf_read(&provider, FileOperation::Read, path).await,
            VF_DIAG_UNAVAILABLE,
            &["built default", "top-secret", "file value"],
        );
    }
    for path in [
        "values/demo.group.secret",
        "values/demo.group.credential",
        "values/demo.secret_restart",
        "values/demo.group",
    ] {
        for intent in [FileOperation::Read, FileOperation::Edit] {
            vf_error_pair(
                vf_read(&provider, intent, path).await,
                VF_DIAG_WRITE_ONLY,
                &["top-secret", "cred-value", "secret active", "rotated"],
            );
        }
    }
    for path in [
        "values/config_loader.path",
        "values/config_loader.env_prefix",
        "values/config_loader",
    ] {
        for intent in [FileOperation::Read, FileOperation::Edit, FileOperation::Write] {
            vf_error_pair(
                vf_read(&provider, intent, path).await,
                VF_DIAG_FORBIDDEN,
                &["RCODE__", "rcode.toml"],
            );
        }
    }
    for path in [
        "values/demo..value",
        "values/demo.value.",
        "values/.demo.value",
        "values/demo.\"a.b\".",
        "values/demo.'a.b'",
        "values/demo. \"a.b\"",
        "values/demo.\"a.b\" ",
        "values/ demo.value",
        "values/demo .value",
        "values/demo.%76alue",
        "values/%64emo.value",
        "values/demo.v\u{00e5}lue",
        "values/demo\u{ff0e}value",
        "values/demo.value=1",
        "values/demo.value = 1",
        "values/[demo]",
        "values/demo.value?x",
        "values/demo.value#x",
        "values/demo.value\nextra=1",
        "values/demo.\u{0007}value",
    ] {
        for intent in [FileOperation::Read, FileOperation::Edit, FileOperation::Write] {
            vf_error_pair(
                vf_read(&provider, intent, path).await,
                VF_DIAG_CANONICAL,
                &["file value", "top-secret"],
            );
        }
    }
    for path in ["Values/demo.value", "schemas/demo.value", "value/demo.value"] {
        for intent in [FileOperation::Read, FileOperation::Edit, FileOperation::Write] {
            vf_error_pair(
                vf_read(&provider, intent, path).await,
                VF_DIAG_UNKNOWN_ROUTE,
                &["file value", "top-secret"],
            );
        }
    }
    for intent in [FileOperation::Read, FileOperation::Edit] {
        vf_error_pair(
            vf_read(&provider, intent, "values/Demo.value").await,
            VF_DIAG_UNAVAILABLE,
            &["file value", "top-secret"],
        );
    }
    let uppercase_write = vf_read_ok(&provider, FileOperation::Write, "values/Demo.value").await;
    assert_eq!(
        uppercase_write.text, "",
        "uppercase bare key remains a valid canonical blind-write path"
    );
    assert_eq!(harness.scope.config().version(), version_before);
    assert!(!vf_overlay_has(harness, &["demo", "value"]));
    assert!(!vf_overlay_has(harness, &["demo", "unknown"]));
}

#[tokio::test]
async fn virtual_files_write_only_writes_withhold_value_and_generic_feedback() {
    let (directory, vh) = vf_default_harness().await;
    let harness = &vh.harness;
    let provider = vf_provider(&harness.scope);
    let mut activity = harness
        .scope
        .event_bus()
        .subscribe_observer(&rcode_protocol::topics::ACTIVITY_COMPLETED, ScopeFilter::All)
        .expect("subscribe activity");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe messages");
    let config_path = directory.path().join("rcode.toml");
    let original_file = std::fs::read_to_string(&config_path).expect("read original file");
    let version_before = harness.scope.config().version();

    let value_readable = vf_token(&vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await);
    for (path, forbidden) in [
        ("values/demo.group.secret", "top-secret"),
        ("values/demo.group.credential", "cred-value"),
        ("values/demo.unknown", "unknown"),
        ("values/demo.optional", "optional"),
    ] {
        let first = vf_read_ok(&provider, FileOperation::Write, path).await;
        assert_eq!(first.text, "", "blind preimage text empty for {path}");
        assert!(first.feedback.is_none());
        let second = vf_read_ok(&provider, FileOperation::Write, path).await;
        assert_eq!(second.version, first.version, "blind token stable for {path}");
        assert_ne!(
            first.version, value_readable,
            "blind token distinct from readable token for {path}"
        );
        assert!(!first.version.0.contains(forbidden));
    }
    for path in [
        &["demo", "group", "secret"][..],
        &["demo", "group", "credential"][..],
        &["demo", "unknown"][..],
    ] {
        assert!(!vf_overlay_has(harness, path));
    }
    assert_eq!(harness.scope.config().version(), version_before);
    assert_eq!(
        std::fs::read_to_string(&config_path).expect("read file"),
        original_file
    );

    let secret_blind = vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.group.secret").await);
    let secret_result = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.group.secret",
        vf_version(&secret_blind.0),
        "\"rotated secret\"",
    )
    .await
    .expect("sensitive write accepted");
    assert_eq!(secret_result.actual_text, None);
    assert!(secret_result.content_withheld);
    assert!(secret_result.version.is_some());
    let feedback = secret_result.feedback.as_ref().expect("generic feedback");
    assert!(feedback.message.as_deref().is_some_and(|message| !message.is_empty()));
    assert_eq!(feedback.data, Some(json!({ "status": "accepted", "pending": false })));
    let rendered = format!("{secret_result:?}");
    assert!(!rendered.contains("rotated secret"));
    assert!(!rendered.contains("top-secret"));
    assert_eq!(
        vf_demo_raw(harness, &["group", "secret"]).unwrap(),
        json!("rotated secret")
    );
    assert!(vf_overlay_has(harness, &["demo", "group", "secret"]));
    assert_eq!(harness.scope.config().version(), version_before + 1);
    assert_eq!(
        std::fs::read_to_string(&config_path).expect("read file"),
        original_file,
        "provider commit never writes the active TOML file"
    );

    let credential_blind =
        vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.group.credential").await);
    let credential_result = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.group.credential",
        vf_version(&credential_blind.0),
        "\"new credential\"",
    )
    .await
    .expect("credential write accepted");
    assert_eq!(credential_result.actual_text, None);
    assert!(credential_result.content_withheld);
    assert_eq!(
        credential_result.feedback.as_ref().and_then(|feedback| feedback.data.clone()),
        Some(json!({ "status": "accepted", "pending": false }))
    );
    let rendered = format!("{credential_result:?}");
    assert!(!rendered.contains("new credential"));
    assert!(!rendered.contains("cred-value"));

    let before_pending = harness.scope.config().version();
    let pending_path = ConfigPath::new(["demo", "secret_restart"]).unwrap();
    let restart_blind = vf_token(
        &vf_read_ok(&provider, FileOperation::Write, "values/demo.secret_restart").await,
    );
    let restart_result = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.secret_restart",
        vf_version(&restart_blind.0),
        "\"pending secret\"",
    )
    .await
    .expect("sensitive restart write accepted");
    assert_eq!(restart_result.actual_text, None);
    assert!(restart_result.content_withheld);
    assert_eq!(
        restart_result.feedback.as_ref().and_then(|feedback| feedback.data.clone()),
        Some(json!({ "status": "accepted", "pending": true }))
    );
    let rendered = format!("{restart_result:?}");
    assert!(!rendered.contains("pending secret"));
    assert!(!rendered.contains("secret active"));
    assert_eq!(harness.scope.config().version(), before_pending);
    assert!(harness.scope.config_store().pending_restart_paths().contains(&pending_path));
    assert_eq!(
        vf_demo_raw(harness, &["secret_restart"]).unwrap(),
        json!("secret active")
    );
    vf_error_pair(
        vf_read(&provider, FileOperation::Read, "values/demo.secret_restart").await,
        VF_DIAG_WRITE_ONLY,
        &["pending secret", "secret active"],
    );

    let unknown_blind = vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.unknown").await);
    let unknown_result = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.unknown",
        vf_version(&unknown_blind.0),
        "\"unknown value\"",
    )
    .await
    .expect("unknown write accepted by existing admission");
    assert_eq!(unknown_result.actual_text, None);
    assert!(unknown_result.content_withheld);
    assert_eq!(
        unknown_result.feedback.as_ref().and_then(|feedback| feedback.data.clone()),
        Some(json!({ "status": "accepted" }))
    );
    let rendered = format!("{unknown_result:?}");
    assert!(!rendered.contains("unknown value"));
    assert!(vf_overlay_has(harness, &["demo", "unknown"]));

    vf_assert_no_events(&mut activity, &mut messages);
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), original_file);
}

#[tokio::test]
async fn virtual_files_withheld_write_version_cannot_authorize_edit() {
    let (directory, vh) = vf_default_harness().await;
    let harness = &vh.harness;
    let provider = vf_provider(&harness.scope);
    let config_path = directory.path().join("rcode.toml");
    let original_file = std::fs::read_to_string(&config_path).expect("read original config");
    for (route, raw_path, initial, first, second) in [
        (
            "values/demo.group.secret",
            &["group", "secret"][..],
            "top-secret",
            "rotated secret",
            "second secret",
        ),
        (
            "values/demo.group.credential",
            &["group", "credential"][..],
            "cred-value",
            "rotated credential",
            "second credential",
        ),
    ] {
        assert_eq!(vf_demo_raw(harness, raw_path).unwrap(), json!(initial));
        let blind =
            vf_token(&vf_read_ok(&provider, FileOperation::Write, route).await);
        let first_result = vf_put(
            &provider,
            FileOperation::Write,
            route,
            vf_version(&blind.0),
            &format!("\"{first}\""),
        )
        .await
        .expect("withheld write succeeds");
        assert_eq!(first_result.actual_text, None);
        assert!(first_result.content_withheld);
        let returned = first_result
            .version
            .clone()
            .expect("withheld write returns a version");
        vf_error_pair(
            vf_put(
                &provider,
                FileOperation::Edit,
                route,
                vf_version(&returned.0),
                "\"edit attempt\"",
            )
            .await,
            VF_DIAG_CONFLICT,
            &[initial, first, "edit attempt"],
        );
        assert_eq!(
            vf_demo_raw(harness, raw_path).unwrap(),
            json!(first),
            "rejected Edit leaves the withheld setting unchanged for {route}"
        );
        assert_eq!(
            std::fs::read_to_string(&config_path).unwrap(),
            original_file,
            "rejected Edit does not write the active file for {route}"
        );
        let next_blind =
            vf_read_ok(&provider, FileOperation::Write, route).await;
        assert_eq!(next_blind.text, "");
        let next_result = vf_put(
            &provider,
            FileOperation::Write,
            route,
            vf_version(&next_blind.version.0),
            &format!("\"{second}\""),
        )
        .await
        .expect("Write remains functional after the rejected Edit");
        assert_eq!(next_result.actual_text, None);
        assert!(next_result.content_withheld);
        assert_eq!(
            vf_demo_raw(harness, raw_path).unwrap(),
            json!(second),
            "subsequent Write still updates {route}"
        );
        assert_eq!(
            std::fs::read_to_string(&config_path).unwrap(),
            original_file
        );
    }
    vf_error_pair(
        vf_read(
            &provider,
            FileOperation::Read,
            "values/demo.group.secret",
        )
        .await,
        VF_DIAG_WRITE_ONLY,
        &["second secret"],
    );
}

#[tokio::test]
async fn virtual_files_ordinary_commit_feedback_tokens_cas_and_read_only_routes() {
    let (_directory, vh) = vf_default_harness().await;
    let harness = &vh.harness;
    let provider = vf_provider(&harness.scope);
    let mut activity = harness
        .scope
        .event_bus()
        .subscribe_observer(&rcode_protocol::topics::ACTIVITY_COMPLETED, ScopeFilter::All)
        .expect("subscribe activity");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe messages");
    let initial_version = harness.scope.config().version();

    let read_value = vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await;
    assert_eq!(read_value.text, "\"file value\"");
    let read_value_token = vf_token(&read_value);
    let read_other = vf_read_ok(&provider, FileOperation::Read, "values/demo.other").await;
    assert_eq!(read_other.text, "\"file other\"");
    let read_other_token = vf_token(&read_other);
    let blind_value = vf_read_ok(&provider, FileOperation::Write, "values/demo.value").await;
    assert_eq!(blind_value.text, "");
    let blind_value_token = vf_token(&blind_value);
    assert_ne!(blind_value_token, read_value_token);

    for (intent, path, expected, text, forbidden) in [
        (FileOperation::Edit, "values/demo.value", blind_value_token.clone(), "\"bad\"", "bad"),
        (FileOperation::Write, "values/demo.value", read_value_token.clone(), "\"bad\"", "bad"),
        (FileOperation::Write, "values/demo.other", blind_value_token.clone(), "\"bad\"", "bad"),
        (FileOperation::Edit, "values/demo.other", read_value_token.clone(), "\"bad\"", "bad"),
    ] {
        vf_error_pair(
            vf_put(&provider, intent, path, vf_version(&expected.0), text).await,
            VF_DIAG_CONFLICT,
            &[forbidden],
        );
    }
    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Write,
            "values/demo.value",
            VirtualFileExpected::Missing,
            "\"missing\"",
        )
        .await,
        VF_DIAG_CONFLICT,
        &["missing"],
    );
    assert_eq!(harness.scope.config().version(), initial_version);
    assert!(!vf_overlay_has(harness, &["demo", "value"]));
    assert!(!vf_overlay_has(harness, &["demo", "other"]));

    let edited = vf_put(
        &provider,
        FileOperation::Edit,
        "values/demo.other",
        vf_version(&read_other_token.0),
        "\"edited\"",
    )
    .await
    .expect("ordinary edit commit succeeds");
    assert_eq!(edited.actual_text.as_deref(), Some("\"edited\""));
    assert!(!edited.content_withheld);
    let edited_feedback = edited.feedback.as_ref().expect("ordinary edit feedback");
    assert!(edited_feedback.message.as_deref().is_some_and(|message| !message.is_empty()));
    assert_eq!(
        edited_feedback.data,
        Some(json!({ "status": "applied", "pending": false, "value": "\"edited\"" }))
    );
    let edited_token = edited.version.clone().expect("post-acceptance token");
    assert_eq!(harness.scope.config().version(), initial_version + 1);
    assert_eq!(vf_demo_raw(harness, &["other"]).unwrap(), json!("edited"));
    assert!(vf_overlay_has(harness, &["demo", "other"]));
    let after_edit = vf_read_ok(&provider, FileOperation::Read, "values/demo.other").await;
    assert_eq!(after_edit.text, "\"edited\"");
    assert_eq!(after_edit.version, edited_token);
    assert_eq!(
        vf_read_ok(&provider, FileOperation::Edit, "values/demo.other").await.version,
        edited_token
    );

    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Edit,
            "values/demo.value",
            vf_version(&read_value_token.0),
            "\"stale\"",
        )
        .await,
        VF_DIAG_CONFLICT,
        &["stale"],
    );
    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Write,
            "values/demo.value",
            vf_version(&blind_value_token.0),
            "\"stale\"",
        )
        .await,
        VF_DIAG_CONFLICT,
        &["stale"],
    );

    let fresh_value = vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await;
    assert_eq!(fresh_value.text, "\"file value\"");
    assert_ne!(fresh_value.version, read_value_token);
    let fresh_blind = vf_read_ok(&provider, FileOperation::Write, "values/demo.value").await;
    assert_eq!(fresh_blind.text, "");
    assert_ne!(fresh_blind.version, fresh_value.version);
    assert_ne!(fresh_blind.version, blind_value_token);

    let written = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.value",
        vf_version(&fresh_blind.version.0),
        "\"written\"",
    )
    .await
    .expect("ordinary write commit succeeds");
    assert_eq!(written.actual_text.as_deref(), Some("\"written\""));
    assert!(!written.content_withheld);
    assert_eq!(
        written.feedback.as_ref().and_then(|feedback| feedback.data.clone()),
        Some(json!({ "status": "applied", "pending": false, "value": "\"written\"" }))
    );
    let written_token = written.version.clone().expect("post-write readable token");
    assert_eq!(harness.scope.config().version(), initial_version + 2);
    let after_write = vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await;
    assert_eq!(after_write.text, "\"written\"");
    assert_eq!(after_write.version, written_token);
    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Edit,
            "values/demo.value",
            vf_version(&fresh_value.version.0),
            "\"stale\"",
        )
        .await,
        VF_DIAG_CONFLICT,
        &["stale"],
    );
    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Write,
            "values/demo.value",
            vf_version(&fresh_blind.version.0),
            "\"stale\"",
        )
        .await,
        VF_DIAG_CONFLICT,
        &["stale"],
    );

    let stable_write = vf_read_ok(&provider, FileOperation::Write, "values/demo.value").await;
    for bad in [
        "",
        "   ",
        "42\nextra = 7",
        "value = 1",
        "[demo]",
        "\"!command\"",
        "[{ nested = [\"!command\"] }]",
    ] {
        vf_error_pair(
            vf_put(
                &provider,
                FileOperation::Write,
                "values/demo.value",
                vf_version(&stable_write.version.0),
                bad,
            )
            .await,
            VF_DIAG_INVALID_TOML,
            &["42", "!command"],
        );
        assert_eq!(harness.scope.config().version(), initial_version + 2);
        assert_eq!(vf_demo_raw(harness, &["value"]).unwrap(), json!("written"));
    }
    let escaped = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.value",
        vf_version(&stable_write.version.0),
        r#"'\!literal'"#,
    )
    .await
    .expect("escaped ! literal remains a literal and keeps the token valid");
    let escaped_read = vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await;
    assert_eq!(escaped.actual_text.as_deref(), Some(escaped_read.text.as_str()));
    assert_eq!(escaped.version.clone().unwrap(), escaped_read.version);
    assert!(!escaped.content_withheld);

    let current_read = vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await;
    let current_token = vf_version(&current_read.version.0);
    vf_error_pair(
        vf_commit(
            &provider,
            FileOperation::Edit,
            "values/demo.value",
            current_token.clone(),
            VirtualFileChange::Delete,
        )
        .await,
        VF_DIAG_UNSUPPORTED,
        &[],
    );
    vf_error_pair(
        vf_commit(
            &provider,
            FileOperation::Edit,
            "values/demo.value",
            current_token.clone(),
            VirtualFileChange::Move {
                destination: "values/demo.other".to_string(),
                destination_expected: VirtualFileExpected::Missing,
                text: "\"moved\"".to_string(),
            },
        )
        .await,
        VF_DIAG_UNSUPPORTED,
        &["moved"],
    );
    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Read,
            "values/demo.value",
            current_token.clone(),
            "\"read\"",
        )
        .await,
        VF_DIAG_UNSUPPORTED,
        &["read"],
    );
    assert_eq!(vf_demo_raw(harness, &["value"]).unwrap(), json!("!literal"));

    for path in [
        "groups/",
        "groups/demo",
        "definitions/demo.value",
        "guides/demo.other",
    ] {
        for intent in [FileOperation::Write, FileOperation::Edit] {
            vf_error_pair(
                vf_read(&provider, intent, path).await,
                VF_DIAG_READ_ONLY,
                &[],
            );
        }
        vf_error_pair(
            vf_put(
                &provider,
                FileOperation::Write,
                path,
                vf_version(&current_read.version.0),
                "\"metadata\"",
            )
            .await,
            VF_DIAG_READ_ONLY,
            &["\"metadata\""],
        );
        vf_error_pair(
            vf_commit(
                &provider,
                FileOperation::Edit,
                path,
                vf_version(&current_read.version.0),
                VirtualFileChange::Delete,
            )
            .await,
            VF_DIAG_READ_ONLY,
            &[],
        );
        vf_error_pair(
            vf_commit(
                &provider,
                FileOperation::Edit,
                path,
                vf_version(&current_read.version.0),
                VirtualFileChange::Move {
                    destination: "values/demo.other".to_string(),
                    destination_expected: VirtualFileExpected::Missing,
                    text: "\"moved\"".to_string(),
                },
            )
            .await,
            VF_DIAG_READ_ONLY,
            &["moved"],
        );
    }

    vf_assert_no_events(&mut activity, &mut messages);
}

#[tokio::test]
async fn virtual_files_pending_only_cas_and_epoch_advancement() {
    let (_directory, vh) = vf_default_harness().await;
    let harness = &vh.harness;
    let provider = vf_provider(&harness.scope);
    let initial_version = harness.scope.config().version();

    let value_token = vf_token(&vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await);
    assert_editor_error(
        editor_set(harness, "demo.value", "\"!bad\"").await,
        EditorError::InvalidInput,
    );
    assert_eq!(
        vf_token(&vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await),
        value_token,
        "rejected editor proposal does not advance the epoch"
    );
    assert_edit_outcome(
        editor_set(harness, "demo.other", "\"edited\"").await,
        ConfigReloadStatus::Applied,
        initial_version + 1,
    );
    assert_ne!(
        vf_token(&vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await),
        value_token,
        "accepted editor mutation advances the epoch"
    );
    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Edit,
            "values/demo.value",
            vf_version(&value_token.0),
            "\"stale\"",
        )
        .await,
        VF_DIAG_CONFLICT,
        &["stale"],
    );

    let before_pending_version = harness.scope.config().version();
    let restart_read = vf_read_ok(&provider, FileOperation::Read, "values/demo.restart").await;
    assert_eq!(restart_read.text, "\"active\"");
    let restart_blind =
        vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.restart").await);
    let value_before_pending =
        vf_token(&vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await);
    let pending = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.restart",
        vf_version(&restart_blind.0),
        "\"pending value\"",
    )
    .await
    .expect("pending-only restart commit succeeds");
    assert_eq!(pending.actual_text.as_deref(), Some("\"pending value\""));
    assert!(!pending.content_withheld);
    assert_eq!(
        pending.feedback.as_ref().and_then(|feedback| feedback.data.clone()),
        Some(json!({
            "status": "partial",
            "pending": true,
            "value": "\"pending value\""
        }))
    );
    let pending_token = pending.version.clone().expect("post-acceptance token");
    assert_eq!(harness.scope.config().version(), before_pending_version);
    assert!(harness
        .scope
        .config_store()
        .pending_restart_paths()
        .contains(&ConfigPath::new(["demo", "restart"]).unwrap()));
    assert_eq!(vf_demo_raw(harness, &["restart"]).unwrap(), json!("active"));
    let pending_read = vf_read_ok(&provider, FileOperation::Read, "values/demo.restart").await;
    assert_eq!(pending_read.text, "\"pending value\"");
    assert_eq!(pending_read.version, pending_token);

    assert_ne!(
        vf_token(&vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await),
        value_before_pending,
        "pending-only accepted proposal advances the epoch for other keys"
    );
    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Edit,
            "values/demo.value",
            vf_version(&value_before_pending.0),
            "\"stale\"",
        )
        .await,
        VF_DIAG_CONFLICT,
        &["stale"],
    );
    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Write,
            "values/demo.restart",
            vf_version(&restart_blind.0),
            "\"again\"",
        )
        .await,
        VF_DIAG_CONFLICT,
        &["again"],
    );
    let fresh_restart_blind =
        vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.restart").await);
    assert_ne!(fresh_restart_blind, restart_blind);
    assert_eq!(
        vf_read_ok(&provider, FileOperation::Read, "values/demo.restart").await.text,
        "\"pending value\""
    );

    let token_before_clear =
        vf_token(&vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await);
    let cleared = vf_put(
        &provider,
        FileOperation::Edit,
        "values/demo.restart",
        vf_version(&pending_read.version.0),
        "\"active\"",
    )
    .await
    .expect("clearing pending restart value succeeds");
    assert_eq!(cleared.actual_text.as_deref(), Some("\"active\""));
    assert!(!cleared.content_withheld);
    assert_eq!(
        cleared.feedback.as_ref().and_then(|feedback| feedback.data.clone()),
        Some(json!({
            "status": "unchanged",
            "pending": false,
            "value": "\"active\""
        }))
    );
    assert!(harness.scope.config_store().pending_restart_paths().is_empty());
    assert_eq!(harness.scope.config().version(), before_pending_version);
    assert_eq!(
        vf_read_ok(&provider, FileOperation::Read, "values/demo.restart").await.text,
        "\"active\""
    );
    assert_ne!(
        vf_token(&vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await),
        token_before_clear,
        "accepted Unchanged proposal also advances the epoch"
    );
}

#[tokio::test]
async fn virtual_files_save_semantics_and_provider_never_writes_or_emits() {
    let (_directory, path) = vf_file(
        "# keep leading comment\n[demo]\nvalue = \"file value\"\nother = \"file other\"\n\n[demo.group]\n",
    );
    let vh = vf_harness(vf_environment(&path), vf_preset()).await;
    let harness = &vh.harness;
    let provider = vf_provider(&harness.scope);
    let mut activity = harness
        .scope
        .event_bus()
        .subscribe_observer(&rcode_protocol::topics::ACTIVITY_COMPLETED, ScopeFilter::All)
        .expect("subscribe activity");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe messages");
    let original_file = std::fs::read_to_string(&path).expect("read original config");
    let version_after_startup = harness.scope.config().version();

    let blind_value = vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.value").await);
    let value_commit = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.value",
        vf_version(&blind_value.0),
        "\"virtual value\"",
    )
    .await
    .expect("ordinary virtual write accepted");
    assert_eq!(value_commit.actual_text.as_deref(), Some("\"virtual value\""));
    assert!(!value_commit.content_withheld);
    let read_other = vf_read_ok(&provider, FileOperation::Read, "values/demo.other").await;
    let other_commit = vf_put(
        &provider,
        FileOperation::Edit,
        "values/demo.other",
        vf_version(&read_other.version.0),
        "\"virtual other\"",
    )
    .await
    .expect("ordinary virtual edit accepted");
    assert_eq!(other_commit.actual_text.as_deref(), Some("\"virtual other\""));
    let secret_blind =
        vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.group.secret").await);
    let secret_commit = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.group.secret",
        vf_version(&secret_blind.0),
        "\"virtual secret\"",
    )
    .await
    .expect("sensitive virtual write accepted");
    assert!(secret_commit.content_withheld);
    assert_eq!(secret_commit.actual_text, None);
    let credential_blind =
        vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.group.credential").await);
    let credential_commit = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.group.credential",
        vf_version(&credential_blind.0),
        "\"virtual credential\"",
    )
    .await
    .expect("credential virtual write accepted");
    assert!(credential_commit.content_withheld);
    assert_eq!(credential_commit.actual_text, None);

    assert_eq!(
        std::fs::read_to_string(&path).expect("read file after provider commits"),
        original_file,
        "provider commits never write the active TOML file"
    );
    vf_assert_no_events(&mut activity, &mut messages);

    for (segments, expected) in [
        (&["value"][..], json!("virtual value")),
        (&["other"][..], json!("virtual other")),
    ] {
        assert_eq!(vf_demo_raw(harness, segments).unwrap(), expected);
    }
    assert!(vf_overlay_has(harness, &["demo", "value"]));
    assert!(vf_overlay_has(harness, &["demo", "other"]));
    assert!(vf_overlay_has(harness, &["demo", "group", "secret"]));
    assert!(vf_overlay_has(harness, &["demo", "group", "credential"]));
    assert_eq!(version_after_startup, 1);
    assert!(
        harness.scope.config().version() > version_after_startup,
        "effective virtual commits advance the configuration version"
    );

    let service = editor(harness);
    let status = service.status().await.expect("status with virtual overlay entries");
    assert_save_status_paths(
        &status.save,
        &[
            &["demo", "group", "credential"],
            &["demo", "group", "secret"],
            &["demo", "other"],
            &["demo", "value"],
        ],
        &[],
    );
    assert_eq!(status.save.unsaved_entries, 4);
    assert_eq!(status.save.saved_but_masked_entries, 0);

    let preview = editor_save(harness, None)
        .await
        .expect("save preview with sensitive and credential overlay entries");
    let SaveOutcome::ConfirmationRequired {
        token,
        warnings,
        paths,
        masked_paths,
    } = preview
    else {
        panic!("sensitive and credential entries require confirmation");
    };
    assert_eq!(warnings.len(), 2);
    assert!(warnings.contains(&SaveWarning::PlaintextSensitiveValue));
    assert!(warnings.contains(&SaveWarning::PlaintextCredential));
    assert!(masked_paths.is_empty());
    let expected_paths: Vec<ConfigPath> = [
        &["demo", "value"][..],
        &["demo", "other"][..],
        &["demo", "group", "secret"][..],
        &["demo", "group", "credential"][..],
    ]
    .iter()
    .map(|path| ConfigPath::new(path.iter().copied()).unwrap())
    .collect();
    for path in &expected_paths {
        assert!(paths.contains(path), "save preview includes {path:?}");
    }
    assert_eq!(paths.len(), expected_paths.len());
    assert_eq!(
        std::fs::read_to_string(&path).expect("read file after preview"),
        original_file,
        "save preview does not write the file"
    );

    let token_before_save =
        vf_token(&vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await);
    let saved = editor_save(harness, Some(token))
        .await
        .expect("confirmed save succeeds");
    assert_saved(saved, 4, 0);
    let saved_file = std::fs::read_to_string(&path).expect("read saved file");
    assert!(
        saved_file.starts_with("# keep leading comment"),
        "comment preserved through save"
    );
    let parsed: toml::Value = toml::from_str(&saved_file).expect("saved TOML parses");
    let demo = parsed
        .get("demo")
        .and_then(toml::Value::as_table)
        .expect("saved demo table");
    assert_eq!(
        demo.get("value").and_then(toml::Value::as_str),
        Some("virtual value")
    );
    assert_eq!(
        demo.get("other").and_then(toml::Value::as_str),
        Some("virtual other")
    );
    let group = demo
        .get("group")
        .and_then(toml::Value::as_table)
        .expect("saved demo.group table");
    assert_eq!(
        group.get("secret").and_then(toml::Value::as_str),
        Some("virtual secret")
    );
    assert_eq!(
        group.get("credential").and_then(toml::Value::as_str),
        Some("virtual credential")
    );
    let after_save = editor(&vh.harness).status().await.expect("status after save");
    assert_eq!(after_save.save.unsaved_entries, 0);
    assert_eq!(after_save.save.saved_but_masked_entries, 0);
    assert_save_status_paths(&after_save.save, &[], &[]);
    assert!(!vf_overlay_has(harness, &["demo", "value"]));
    assert!(!vf_overlay_has(harness, &["demo", "other"]));
    assert!(!vf_overlay_has(harness, &["demo", "group", "secret"]));
    assert!(!vf_overlay_has(harness, &["demo", "group", "credential"]));

    let after_save_read = vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await;
    assert_eq!(after_save_read.text, "\"virtual value\"");
    assert_ne!(
        after_save_read.version, token_before_save,
        "save publication advances the token epoch"
    );
    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Read,
            "values/demo.value",
            vf_version(&token_before_save.0),
            "\"stale\"",
        )
        .await,
        VF_DIAG_UNSUPPORTED,
        &["stale"],
    );
    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Edit,
            "values/demo.value",
            vf_version(&token_before_save.0),
            "\"stale\"",
        )
        .await,
        VF_DIAG_CONFLICT,
        &["stale"],
    );
    vf_error_pair(
        vf_read(&provider, FileOperation::Read, "values/demo.group.secret").await,
        VF_DIAG_WRITE_ONLY,
        &["virtual secret"],
    );
}

#[tokio::test]
async fn virtual_files_command_tainted_values_fail_closed_without_value() {
    let (directory, path) = vf_file("[demo]\ntainted = \"!virtual-files-secret\"\n");
    let runner = Arc::new(TestCommandRunner::default());
    let runner_dyn: Arc<dyn CommandRunner> = runner.clone();
    let vh = vf_harness_with(
        vf_environment(&path),
        vf_preset(),
        false,
        Some(runner_dyn),
        Vec::new(),
    )
    .await;
    let provider = vf_provider(&vh.harness.scope);
    vf_error_pair(
        vf_read(&provider, FileOperation::Read, "values/demo.tainted").await,
        VF_DIAG_UNAVAILABLE,
        &[
            "virtual-files-secret",
            "virtual-files-secret-output-1",
            "output-1",
        ],
    );
    vf_error_pair(
        vf_read(&provider, FileOperation::Edit, "values/demo.tainted").await,
        VF_DIAG_UNAVAILABLE,
        &["virtual-files-secret", "output-1"],
    );
    assert!(runner.calls() >= 1, "the command value was resolved for the candidate");
    let _ = directory;
}

#[tokio::test]
async fn virtual_files_validation_metadata_and_provider_failures_use_fixed_pairs() {
    // Validation rejection shows the fixed pair without leaking owner diagnostics or state.
    let (_validation_dir, validation_vh) = vf_default_harness().await;
    let validation_harness = &validation_vh.harness;
    let validation_provider = vf_provider(&validation_harness.scope);
    let validation_version = validation_harness.scope.config().version();
    validation_harness
        .scope
        .hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            5,
            |_scope, payload: &mut ConfigValidationPayload| {
                let reject = payload
                    .candidate
                    .raw_section("demo")
                    .and_then(|section| section.get("value"))
                    .and_then(Value::as_str)
                    == Some("rejected");
                Box::pin(async move {
                    if reject {
                        payload.rejection_reason = Some(ConfigDiagnostic::new(
                            "test_validator",
                            "value",
                            "rejected",
                            "use an accepted value",
                        ));
                        Ok(HookOutcome::ShortCircuit)
                    } else {
                        Ok(HookOutcome::Continue)
                    }
                })
            },
        )
        .expect("register rejecting validator");
    let blind = vf_token(
        &vf_read_ok(&validation_provider, FileOperation::Write, "values/demo.value").await,
    );
    vf_error_pair(
        vf_put(
            &validation_provider,
            FileOperation::Write,
            "values/demo.value",
            vf_version(&blind.0),
            "\"rejected\"",
        )
        .await,
        VF_DIAG_REJECTED,
        &["\"rejected\"", "use an accepted value"],
    );
    assert_eq!(
        validation_harness.scope.config().version(),
        validation_version,
        "validation rejection leaves snapshot and pending set unchanged"
    );
    assert_eq!(
        vf_demo_raw(validation_harness, &["value"]).unwrap(),
        json!("file value")
    );
    assert!(!vf_overlay_has(validation_harness, &["demo", "value"]));
    assert_eq!(
        vf_token(
            &vf_read_ok(&validation_provider, FileOperation::Write, "values/demo.value").await
        ),
        blind,
        "validation rejection leaves accepted epoch and tokens unchanged"
    );

    // A broken public graph fails metadata and value reads closed while default_action stays
    // metadata-safe for canonical routes.
    let (_metadata_dir, metadata_vh) = vf_default_harness().await;
    let metadata_harness = &metadata_vh.harness;
    let metadata_provider = vf_provider(&metadata_harness.scope);
    let metadata_version = metadata_harness.scope.config().version();
    let registry = metadata_harness
        .scope
        .require_service::<BindingRegistry>()
        .expect("root binding registry");
    let _duplicate_owner = registry.register_owner(OwnerDeclaration::new(
        "virtual_files_duplicate_owner",
        "demo",
        "virtual_files_duplicate_owner.validate",
        SectionAbsent::Defaults,
        SectionNull::TreatAsAbsent,
        PartialSection::FillFieldDefaults,
        UnknownFields::Ignore,
        Vec::new(),
    ));
    assert_eq!(
        vf_default_action(&metadata_provider, FileOperation::Read, "groups/").await,
        FileAction::Allow,
        "default_action stays metadata-safe while content fails closed on graph errors"
    );
    assert_eq!(
        vf_default_action(&metadata_provider, FileOperation::Read, "guides/demo.other").await,
        FileAction::Allow,
        "guides default_action stays metadata-safe while content fails closed on graph errors"
    );
    for path in [
        "groups/",
        "definitions/demo.value",
        "guides/demo.other",
        "values/demo.value",
    ] {
        vf_error_pair(
            vf_read(&metadata_provider, FileOperation::Read, path).await,
            VF_DIAG_METADATA,
            &[],
        );
    }
    assert_eq!(
        metadata_harness.scope.config().version(),
        metadata_version,
        "metadata verification failure mutates no state"
    );

    // Shutdown releases the retained scope and later provider calls fail with the fixed pair.
    let (_shutdown_dir, shutdown_vh) = vf_default_harness().await;
    let shutdown_harness = &shutdown_vh.harness;
    let shutdown_provider = vf_provider(&shutdown_harness.scope);
    shutdown_harness
        .extension
        .shutdown(&shutdown_harness.scope)
        .await
        .expect("extension shutdown succeeds");
    vf_error_pair(
        vf_read(&shutdown_provider, FileOperation::Read, "values/demo.value").await,
        VF_DIAG_PROVIDER,
        &[],
    );
    vf_error_pair(
        vf_put(
            &shutdown_provider,
            FileOperation::Write,
            "values/demo.value",
            VirtualFileExpected::Missing,
            "\"after shutdown\"",
        )
        .await,
        VF_DIAG_PROVIDER,
        &["after shutdown"],
    );
}

#[tokio::test]
async fn virtual_files_registration_lifecycle_and_failure_cleanup() {
    let (directory, path) = vf_file(VF_DEFAULT_TOML);
    let vh = vf_harness_with(
        vf_environment(&path),
        vf_preset(),
        true,
        None,
        Vec::new(),
    )
    .await;
    let preinstalled = vh
        .preinstalled_registry
        .as_ref()
        .expect("test installed canonical registry before init");
    let resolved = vh
        .harness
        .scope
        .require_service::<VirtualFileRegistry>()
        .expect("canonical registry resolved");
    assert!(
        Arc::ptr_eq(preinstalled, &resolved),
        "config_loader reuses the root VirtualFileRegistry instead of replacing it"
    );
    let first_provider = vf_provider(&vh.harness.scope);
    assert_eq!(
        vf_read_ok(&first_provider, FileOperation::Read, "values/demo.value").await.text,
        "\"file value\""
    );
    let instance_id = resolved.get("config").unwrap().instance_id();
    drop(vh);
    let _ = directory;

    let noop: Arc<dyn Extension> = Arc::new(NoopExtension);
    let no_loader_engine = EngineBuilder::new()
        .with_initial_config(document(json!({})))
        .register_arc(noop)
        .expect("register noop extension")
        .build()
        .expect("build minimal engine");
    let registry = Arc::new(VirtualFileRegistry::new());
    no_loader_engine
        .root_scope()
        .register_service::<VirtualFileRegistry>(Arc::clone(&registry))
        .expect("register root virtual file registry");
    no_loader_engine.init().await.expect("minimal engine initializes");
    assert!(
        registry.get("config").is_none(),
        "composition without config_loader registers no config provider"
    );
    assert!(
        no_loader_engine
            .root_scope()
            .service::<dyn rcode_config_contract::ConfigEditor>()
            .is_none(),
        "composition without config_loader installs no configuration editor"
    );

    let (directory2, path2) = vf_file(VF_DEFAULT_TOML);
    let core = LoaderCore::for_test(Arc::new(vf_environment(&path2)), None);
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(core),
    });
    let control = Arc::new(VirtualFilesControl::default());
    let owner: Arc<dyn Extension> = Arc::new(VirtualFilesOwner { control });
    let engine = vf_engine(
        Arc::clone(&extension),
        vf_preset(),
        Some(owner),
        Vec::new(),
    );
    let existing_registry = Arc::new(VirtualFileRegistry::new());
    existing_registry
        .register("config", Arc::new(DummyVirtualFileProvider))
        .expect("install preexisting config provider");
    let existing_handle = existing_registry.get("config").unwrap();
    let existing_instance = existing_handle.instance_id();
    engine
        .root_scope()
        .register_service::<VirtualFileRegistry>(Arc::clone(&existing_registry))
        .expect("register occupied root virtual file registry");
    let error = engine
        .init()
        .await
        .expect_err("duplicate config registration must fail initialization");
    match error {
        CoreError::External { extension, .. } => {
            assert_eq!(extension, "virtual_files");
        }
        other => panic!("expected VirtualFileRegistry External error, got {other:?}"),
    }
    let resolved = engine
        .root_scope()
        .require_service::<VirtualFileRegistry>()
        .expect("preinstalled registry remains registered after failure");
    assert!(Arc::ptr_eq(&resolved, &existing_registry));
    let retained = resolved.get("config").expect("preexisting provider remains");
    assert_eq!(retained.instance_id(), existing_instance);
    assert!(
        retained
            .provider()
            .read(&engine.root_scope(), &vf_request(FileOperation::Read, "groups/"))
            .await
            .expect("dummy provider still callable")
            .is_none(),
        "failed duplicate registration leaves the preexisting provider untouched"
    );
    assert!(
        engine.root_scope().cancellation().is_cancelled(),
        "root scope is cancelled after failed engine init"
    );
    assert!(
        crate::lock(&extension.core.state).scope.is_none(),
        "registration failure runs loader shutdown cleanup and releases the root scope"
    );
    assert_ne!(existing_instance, instance_id);
    let _ = directory2;
}

#[tokio::test]
async fn virtual_files_quiesce_gate_drains_stalled_commit_and_detached_settlement() {
    let (_directory, vh) = vf_default_harness().await;
    let harness = &vh.harness;
    let provider = vf_provider(&harness.scope);
    harness
        .extension
        .quiesce(&harness.scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress succeeds");
    harness
        .extension
        .quiesce(&harness.scope, QuiescePhase::DrainProducers)
        .await
        .expect("DrainProducers succeeds");
    let allowed = vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await;
    assert_eq!(
        allowed.text, "\"file value\"",
        "StopIngress and DrainProducers leave provider admission intact"
    );

    let gate = Arc::new(ReloadGate {
        entered: Notify::new(),
        release: Notify::new(),
    });
    let hook_gate = Arc::clone(&gate);
    harness
        .scope
        .hooks()
        .register(
            &HOOK_CONFIG_VALIDATE,
            1,
            move |_scope, payload: &mut ConfigValidationPayload| {
                let gate = Arc::clone(&hook_gate);
                let blocks = payload
                    .candidate
                    .raw_section("demo")
                    .and_then(|section| section.get("value"))
                    .and_then(Value::as_str)
                    == Some("blocked");
                Box::pin(async move {
                    if blocks {
                        gate.entered.notify_one();
                        gate.release.notified().await;
                    }
                    Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
                })
            },
        )
        .expect("register stalled validation hook");

    let initial_version = harness.scope.config().version();
    let blind = vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.value").await);
    let request = vf_request(FileOperation::Write, "values/demo.value");
    let task_provider = Arc::clone(&provider);
    let commit_task = tokio::spawn(async move {
        task_provider
            .commit(
                &request,
                VirtualFileCommit {
                    expected: vf_version(&blind.0),
                    change: VirtualFileChange::Put {
                        text: "\"blocked\"".to_string(),
                    },
                },
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .expect("provider commit reaches validation hook while holding transaction guard");
    commit_task.abort();
    assert!(
        commit_task
            .await
            .expect_err("caller future cancelled")
            .is_cancelled()
    );

    let extension = Arc::clone(&harness.extension);
    let scope = harness.scope.clone();
    let drain_fut = extension.quiesce(&scope, QuiescePhase::DrainObservers);
    tokio::pin!(drain_fut);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut drain_fut)
            .await
            .is_err(),
        "DrainObservers waits for the detached stalled transaction instead of cancelling it"
    );
    let sealed_read = vf_read(&provider, FileOperation::Read, "values/demo.value")
        .await
        .expect_err("new provider reads are refused after the DrainObservers seal");
    assert!(matches!(sealed_read, CoreError::Cancelled));
    let sealed_write = vf_read(&provider, FileOperation::Write, "values/demo.value")
        .await
        .expect_err("new provider write preimages are refused after the seal");
    assert!(matches!(sealed_write, CoreError::Cancelled));
    let sealed_commit = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.value",
        VirtualFileExpected::Missing,
        "\"sealed\"",
    )
    .await
    .expect_err("new provider commits are refused after the seal");
    assert!(matches!(sealed_commit, CoreError::Cancelled));
    assert_eq!(harness.scope.config().version(), initial_version);

    gate.release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), drain_fut)
        .await
        .expect("DrainObservers completes once the detached commit settles")
        .expect("DrainObservers returns Ok");
    assert_eq!(
        vf_demo_raw(harness, &["value"]).unwrap(),
        json!("blocked"),
        "detached commit completed its accepted bookkeeping after caller cancellation"
    );
    assert!(vf_overlay_has(harness, &["demo", "value"]));
    assert_eq!(harness.scope.config().version(), initial_version + 1);
    assert!(matches!(
        vf_read(&provider, FileOperation::Read, "values/demo.value")
            .await
            .expect_err("seal remains closed after drain completes"),
        CoreError::Cancelled
    ));
}

#[tokio::test]
async fn virtual_files_terminal_observer_panic_disables_provider_without_leaking() {
    let (_directory, path) = vf_file(VF_DEFAULT_TOML);
    let core = LoaderCore::for_test(Arc::new(vf_environment(&path)), None);
    let extension = Arc::new(ConfigLoaderExtension {
        core: Arc::new(core),
    });
    let control = Arc::new(VirtualFilesControl::default());
    let owner: Arc<dyn Extension> = Arc::new(VirtualFilesOwner {
        control: Arc::clone(&control),
    });
    let panic_sentinel = "virtual_files_observer_panic_sentinel_secret";
    let extra: Arc<dyn Extension> = Arc::new(PanicObserverExtension {
        name: "virtual_files_panic_extension",
        observer_id: "virtual_files_panic_observer",
        panic_message: panic_sentinel,
    });
    let engine = vf_engine(
        Arc::clone(&extension),
        vf_preset(),
        Some(Arc::clone(&owner)),
        vec![extra],
    );
    engine.init().await.expect("init with terminal observer");
    let harness = Harness {
        extension,
        scope: engine.root_scope(),
        signal: None,
        _public_owner: Some(owner),
    };
    let provider = vf_provider(&harness.scope);
    let mut activity = harness
        .scope
        .event_bus()
        .subscribe_observer(&rcode_protocol::topics::ACTIVITY_COMPLETED, ScopeFilter::All)
        .expect("subscribe activity");
    let mut messages = harness
        .scope
        .event_bus()
        .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("subscribe messages");
    let initial_version = harness.scope.config().version();
    let blind = vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.value").await);

    let error = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.value",
        vf_version(&blind.0),
        "\"panic value\"",
    )
    .await
    .expect_err("observer panic surfaces as terminal error");
    let (observer_id, version) = match error {
        CoreError::ConfigObserverPanicked { observer_id, version } => (observer_id, version),
        other => panic!("expected ConfigObserverPanicked, got {other:?}"),
    };
    assert_eq!(observer_id, "virtual_files_panic_observer");
    assert_eq!(version, initial_version + 1);
    let rendered = format!("{error:?}");
    assert!(!rendered.contains(panic_sentinel));
    assert!(!rendered.contains("panic value"));
    assert!(!vf_overlay_has(&harness, &["demo", "value"]));

    let read_error = vf_read(&provider, FileOperation::Read, "values/demo.value")
        .await
        .expect_err("later reads return the terminal panic latch");
    match read_error {
        CoreError::ConfigObserverPanicked {
            observer_id: latched_observer,
            version: latched_version,
        } => {
            assert_eq!(latched_observer, "virtual_files_panic_observer");
            assert_eq!(latched_version, version);
        }
        other => panic!("expected latched ConfigObserverPanicked, got {other:?}"),
    }
    let write_error = vf_read(&provider, FileOperation::Write, "values/demo.value")
        .await
        .expect_err("later write preimages return the terminal panic latch");
    assert!(matches!(write_error, CoreError::ConfigObserverPanicked { .. }));
    let commit_error = vf_put(
        &provider,
        FileOperation::Write,
        "values/demo.value",
        VirtualFileExpected::Missing,
        "\"later\"",
    )
    .await
    .expect_err("later commits return the terminal panic latch");
    assert!(matches!(commit_error, CoreError::ConfigObserverPanicked { .. }));
    vf_assert_no_events(&mut activity, &mut messages);
    let save_error = match editor_save(&harness, None).await {
        Err(error) => error,
        Ok(_) => panic!("terminal panic disables editor save"),
    };
    assert!(matches!(
        save_error,
        EditorError::TerminalObserverPanic { .. }
    ));
    assert!(matches!(
        vf_default_action(&provider, FileOperation::Read, "groups/").await,
        FileAction::Allow
    ));
}

#[tokio::test]
async fn virtual_files_reload_epoch_invalidation_and_rejected_reload_preservation() {
    let (_directory, path) = vf_file(VF_DEFAULT_TOML);
    let vh = vf_harness(vf_environment(&path), vf_preset()).await;
    let harness = &vh.harness;
    let provider = vf_provider(&harness.scope);
    let reloader = harness
        .scope
        .require_service::<dyn ConfigReloader>()
        .expect("ConfigReloader service registered");
    let read_token =
        vf_token(&vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await);
    let blind_token =
        vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.value").await);

    write_file(&path, "[demo\nvalue = \"broken\"\n");
    reloader
        .reload_now()
        .await
        .expect_err("malformed TOML reload is rejected");
    let after_failed_read =
        vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await;
    assert_eq!(after_failed_read.text, "\"file value\"");
    assert_eq!(
        after_failed_read.version, read_token,
        "rejected reload leaves epoch and tokens unchanged"
    );
    assert_eq!(
        vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.value").await),
        blind_token
    );

    write_file(
        &path,
        "[demo]\nvalue = \"reloaded\"\nrestart = \"active\"\nsecret_restart = \"secret active\"\n",
    );
    let outcome = reloader
        .reload_now()
        .await
        .expect("valid file reload succeeds");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    let reloaded_read = vf_read_ok(&provider, FileOperation::Read, "values/demo.value").await;
    assert_eq!(reloaded_read.text, "\"reloaded\"");
    assert_ne!(
        reloaded_read.version, read_token,
        "accepted reload advances the token epoch"
    );
    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Edit,
            "values/demo.value",
            vf_version(&read_token.0),
            "\"stale\"",
        )
        .await,
        VF_DIAG_CONFLICT,
        &["stale"],
    );
    vf_error_pair(
        vf_put(
            &provider,
            FileOperation::Write,
            "values/demo.value",
            vf_version(&blind_token.0),
            "\"stale\"",
        )
        .await,
        VF_DIAG_CONFLICT,
        &["stale"],
    );
    let fresh_blind =
        vf_token(&vf_read_ok(&provider, FileOperation::Write, "values/demo.value").await);
    assert_ne!(fresh_blind, blind_token);
    assert_ne!(fresh_blind, reloaded_read.version);
}

// === END ===
