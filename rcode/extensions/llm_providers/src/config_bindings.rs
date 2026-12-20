//! Owner-local typed configuration bindings for configured providers.

use crate::config::{resolve_section_value, LlmProvidersConfig};
use rcode_config_contract::{
    ApplyTiming, BindingGraph, BindingRegistry, DisclosurePolicy, FactDeclaration, FactKey,
    FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, InputDeclaration,
    OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity, SectionAbsent,
    SectionNull, UnknownFields,
};
use rcode_core::{ConfigDocument, ConfigResolutionContext, CoreError, CoreResult, Scope};
use serde_json::Value;
use std::sync::Arc;

const OWNER: &str = "llm_providers";
const VALIDATOR: &str = "llm_providers.validate";
const SECTION_FIELD: FieldKey = FieldKey::new("section");
const SECTION_PATH: FieldPath = FieldPath::new(&["llm_providers"]);
const APPLY_TIMING: ApplyTiming = ApplyTiming::NextUse;
pub(crate) const CONFIG_FACT: FactKey<LlmProvidersConfig> = FactKey::new("llm_providers.config");
const EMPTY_CONFIG_FACT: FactKey<LlmProvidersConfig> = FactKey::new("llm_providers.empty_config");
pub(crate) const GRAPH_REJECTION: &str =
    "llm_providers: configuration binding graph is invalid";

pub(crate) fn register(
    scope: &Scope,
) -> CoreResult<(Arc<BindingRegistry>, OwnerRegistration)> {
    let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
    let owner = registry.register_owner(OwnerDeclaration::new(
        OWNER,
        OWNER,
        VALIDATOR,
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Ignore,
        vec![FieldDeclaration::new(
            SECTION_FIELD,
            SECTION_PATH,
            CONFIG_FACT.id(),
            Some(EMPTY_CONFIG_FACT.id()),
            FieldAbsent::DefaultFact,
            FieldNull::Reject,
            APPLY_TIMING,
            None,
            DisclosurePolicy::OwnerSafeProjection,
            PersistenceSensitivity::Credential,
        )
        .with_protected_subtree()],
    ));
    owner.register_fact(FactDeclaration::new(
        EMPTY_CONFIG_FACT,
        ConfigResolutionContext::new(None),
        [],
        [],
        empty_config,
    ))?;
    owner.register_fact(FactDeclaration::new(
        CONFIG_FACT,
        ConfigResolutionContext::new(None),
        [SECTION_FIELD],
        [InputDeclaration::required(EMPTY_CONFIG_FACT)],
        resolve_config,
    ))?;
    Ok((registry, owner))
}

pub(crate) fn evaluate(
    registry: &BindingRegistry,
    owner: &OwnerRegistration,
    snapshot: Arc<rcode_core::ConfigSnapshot>,
) -> CoreResult<Arc<LlmProvidersConfig>> {
    let graph = registry
        .verify()
        .map_err(|_| CoreError::Config(GRAPH_REJECTION.to_string()))?;
    evaluate_verified(owner, &graph, snapshot)
}

pub(crate) fn evaluate_verified(
    owner: &OwnerRegistration,
    graph: &BindingGraph,
    snapshot: Arc<rcode_core::ConfigSnapshot>,
) -> CoreResult<Arc<LlmProvidersConfig>> {
    let evaluation = owner.evaluation(graph, snapshot)?;
    evaluation.get(&CONFIG_FACT)
}

fn empty_config(
    _candidate: &rcode_config_contract::Candidate<'_>,
    _inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<LlmProvidersConfig> {
    Ok(LlmProvidersConfig::default())
}

fn resolve_config(
    candidate: &rcode_config_contract::Candidate<'_>,
    inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<LlmProvidersConfig> {
    candidate.with_raw_field(&SECTION_FIELD, |document, path| {
        match value_at(document, path) {
            Some(section) => resolve_section_value(Some(section)),
            None => inputs
                .get(&EMPTY_CONFIG_FACT)
                .map(|default| default.as_ref().clone()),
        }
    })
}

fn value_at<'a>(document: &'a ConfigDocument, path: &FieldPath) -> Option<&'a Value> {
    let mut segments = path.segments().iter();
    let mut value = document.get(*segments.next()?)?;
    for segment in segments {
        value = value.get(*segment)?;
    }
    Some(value)
}



