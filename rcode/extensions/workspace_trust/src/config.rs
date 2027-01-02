//! Global `workspace_trust.enabled` CQC leaf and `config.validate` participation (`WTR-API-02`).
//!
//! Only the master `enabled` leaf is declared here for W03; the instruction leaves and their
//! providers belong to W06 and extend this owner declaration without being rejected as unknown.

use rcode_config_contract::{
    ApplyTiming, BindingRegistry, Candidate, DeclaredInputs, DisclosurePolicy, FactDeclaration,
    FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, InputDeclaration,
    OwnerDeclaration, PartialSection, PersistenceSensitivity, SectionAbsent, SectionNull,
    UnknownFields,
};
use rcode_core::{
    ConfigDiagnostic, ConfigResolutionContext, CoreError, CoreResult, HookOutcome, Scope,
    HOOK_CONFIG_VALIDATE,
};
use serde_json::Value;
use std::sync::Arc;

pub(crate) const SECTION: &str = "workspace_trust";
const OWNER: &str = "workspace_trust";
const VALIDATOR_ID: &str = "workspace_trust.validate";

const ENABLED_FIELD: FieldKey = FieldKey::new("enabled");
const ENABLED_PATH: FieldPath = FieldPath::new(&["workspace_trust", "enabled"]);

static ENABLED_DEFAULT: FactKey<bool> = FactKey::new("workspace_trust.enabled.default");
static ENABLED_VALUE: FactKey<bool> = FactKey::new("workspace_trust.enabled.value");

pub(crate) fn enabled_from_document(document: &rcode_core::ConfigDocument) -> bool {
    document
        .get(SECTION)
        .and_then(Value::as_object)
        .and_then(|section| section.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(true)
}

/// Reads the live master switch from root `ConfigStore::current()` (never pinned/project views).
pub(crate) fn master_enabled(root: &Scope) -> bool {
    enabled_from_document(root.config_store().current().document())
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
        // W06 instruction keys share this section and are declared by their own slice.
        UnknownFields::Ignore,
        vec![FieldDeclaration::new(
            ENABLED_FIELD,
            ENABLED_PATH,
            ENABLED_VALUE.id(),
            Some(ENABLED_DEFAULT.id()),
            FieldAbsent::DefaultFact,
            FieldNull::Reject,
            ApplyTiming::Immediate,
            None,
            DisclosurePolicy::OwnerSafeProjection,
            PersistenceSensitivity::Ordinary,
        )],
    ));

    owner.register_fact(FactDeclaration::new(
        ENABLED_DEFAULT,
        ConfigResolutionContext::new(None),
        [],
        [],
        default_enabled,
    ))?;
    owner.register_fact(FactDeclaration::new(
        ENABLED_VALUE,
        ConfigResolutionContext::new(None),
        [ENABLED_FIELD],
        [InputDeclaration::required(ENABLED_DEFAULT)],
        enabled_value,
    ))?;

    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
        Box::pin(async move {
            let valid = match payload.candidate.document().get(SECTION) {
                None => true,
                Some(Value::Object(section)) => {
                    section.get("enabled").is_none_or(|value| value.is_boolean())
                }
                Some(_) => false,
            };
            if !valid {
                payload.rejection_reason = Some(ConfigDiagnostic::new(
                    OWNER,
                    "workspace_trust.enabled",
                    "invalid_boolean",
                    "workspace_trust.enabled must be a boolean when present",
                ));
                return Ok(HookOutcome::ShortCircuit);
            }
            Ok(HookOutcome::Continue)
        })
    })?;
    Ok(())
}

fn default_enabled(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(true)
}

fn enabled_value(candidate: &Candidate<'_>, inputs: &DeclaredInputs<'_>) -> CoreResult<bool> {
    let raw = candidate.with_raw_field(&ENABLED_FIELD, |document, path| {
        let segments = path.segments();
        let section = document.get(segments[0]).and_then(Value::as_object);
        Ok(section.and_then(|map| map.get(segments[1]).cloned()))
    })?;
    match raw {
        None => Ok(*inputs.get(&ENABLED_DEFAULT)?),
        Some(Value::Bool(value)) => Ok(value),
        Some(_) => Err(CoreError::Config(
            "workspace_trust.enabled must be a boolean".to_string(),
        )),
    }
}
