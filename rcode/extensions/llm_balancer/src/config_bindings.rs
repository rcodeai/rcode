//! Owner-local configuration metadata and presentation (BAL-API-01).
use std::sync::Arc;
use rcode_config_contract::{ApplyTiming, BindingRegistry, ConfigPresentationPayload, Disclosure, DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, InputDeclaration, MemberScalar, MemberSelection, MemberValue, OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity, PresentationBatch, PresentationDeclaration, PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent, SectionNull, SourceFlags, UnknownFields, CONFIG_CONTRACT_PRESENTATION};
use rcode_core::{ConfigResolutionContext, CoreResult, HookOutcome, Scope};
use crate::config::{self, Config};

const SECTION: FieldKey = FieldKey::new("section");
const PROVIDERS: FieldKey = FieldKey::new("providers");
const SECTION_PATH: FieldPath = FieldPath::new(&["llm_balancer"]);
const PROVIDERS_PATH: FieldPath = FieldPath::new(&["llm_balancer", "providers"]);
const DEFAULT: FactKey<Config> = FactKey::new("llm_balancer.default");
const VALUE: FactKey<Config> = FactKey::new("llm_balancer.value");
const PRESENTATION: PresentationKey = PresentationKey::new("llm_balancer.providers", PROVIDERS_PATH);
const GROUPS: MemberSelection = MemberSelection::Map(&MemberSelection::Fields(&[
    ("members", MemberSelection::Array(&MemberSelection::Scalar)),
    ("exclude", MemberSelection::Array(&MemberSelection::Scalar)),
    ("strategy", MemberSelection::Scalar),
    ("models", MemberSelection::Map(&MemberSelection::Map(&MemberSelection::Scalar))),
    ("failover", MemberSelection::Fields(&[
        ("http_status", MemberSelection::Array(&MemberSelection::Scalar)),
        ("network_error", MemberSelection::Scalar),
        ("timeout", MemberSelection::Scalar),
        ("cooldown_secs", MemberSelection::Scalar),
        ("respect_retry_after", MemberSelection::Scalar),
        ("usage", MemberSelection::Array(&MemberSelection::Fields(&[
            ("limit", MemberSelection::Scalar),
            ("remaining_ratio_below", MemberSelection::Scalar),
            ("remaining_below", MemberSelection::Scalar),
        ]))),
    ])),
]));

pub(crate) fn register(scope: &Scope) -> CoreResult<()> {
    let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
    let owner = registry.register_owner(OwnerDeclaration::new(
        "llm_balancer", "llm_balancer", "llm_balancer.validate",
        SectionAbsent::Defaults, SectionNull::Reject, PartialSection::FillFieldDefaults, UnknownFields::Reject,
        vec![
            FieldDeclaration::new(SECTION, SECTION_PATH, VALUE.id(), Some(DEFAULT.id()), FieldAbsent::DefaultFact, FieldNull::Reject, ApplyTiming::NextUse, None, DisclosurePolicy::Withhold, PersistenceSensitivity::Ordinary),
            FieldDeclaration::new(PROVIDERS, PROVIDERS_PATH, VALUE.id(), Some(DEFAULT.id()), FieldAbsent::DefaultFact, FieldNull::Reject, ApplyTiming::NextUse, None, DisclosurePolicy::OwnerSafeProjection, PersistenceSensitivity::Ordinary),
        ],
    ));
    owner.register_fact(FactDeclaration::new(DEFAULT, ConfigResolutionContext::new(None), [], [], |_, _| Ok(Config::default())))?;
    owner.register_fact(FactDeclaration::new(VALUE, ConfigResolutionContext::new(None), [SECTION], [InputDeclaration::required(DEFAULT)], |candidate, inputs| {
        candidate.with_raw_field(&SECTION, |document, _| match document.get("llm_balancer") {
            Some(value) => config::parse_section(Some(value)),
            None => inputs.get(&DEFAULT).map(|value| value.as_ref().clone()),
        })
    }))?;
    owner.register_presentation(PresentationDeclaration::new(PRESENTATION, "configure virtual provider groups and routing policy", [], []).with_member_selection(GROUPS))?;
    scope.hooks().register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_, batch: &mut PresentationBatch| {
        let owner = owner.clone();
        Box::pin(async move {
            batch.for_owner(&owner, |payload| present(payload, &owner))?;
            Ok(HookOutcome::Continue)
        })
    })?;
    Ok(())
}

fn present(payload: &mut ConfigPresentationPayload, owner: &OwnerRegistration) -> CoreResult<()> {
    if *payload.request().metadata.key() != PRESENTATION { return Ok(()); }
    let default = SafeDisplayValue::inline_table(Vec::new());
    if payload.is_default_only() { return payload.push(owner, PresentationRow::default_only(PRESENTATION, Some(default))); }
    let Some(members) = payload.selected_members(owner, &PRESENTATION)? else { return Ok(()); };
    let Some(value) = project(members) else { return Ok(()); };
    let mut source = SourceFlags::default();
    for field in payload.request().metadata.field_closure() {
        let Disclosure::Known(flags) = payload.evidence().source(field) else { return Ok(()); };
        source.built_in_default |= flags.built_in_default; source.preset_default |= flags.preset_default;
        source.file |= flags.file; source.preset_override |= flags.preset_override;
        source.environment_override |= flags.environment_override; source.extension_override |= flags.extension_override;
        source.temporary_overlay |= flags.temporary_overlay; source.session_override |= flags.session_override; source.agent_override |= flags.agent_override;
    }
    payload.push(owner, PresentationRow::new(PRESENTATION, Disclosure::Known(Some(default)), Disclosure::Known(value), Disclosure::Known(ApplyTiming::NextUse), Disclosure::Known(source)))
}
fn project(value: MemberValue<'_>) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent => Some(SafeDisplayValue::inline_table(Vec::new())),
        MemberValue::Null => None,
        MemberValue::Scalar(MemberScalar::Boolean(v)) => Some(SafeDisplayValue::boolean(v)),
        MemberValue::Scalar(MemberScalar::Integer(v)) => Some(SafeDisplayValue::integer(v)),
        MemberValue::Scalar(MemberScalar::Unsigned(v)) => Some(SafeDisplayValue::integer(v)),
        MemberValue::Scalar(MemberScalar::Float(v)) if v.is_finite() => Some(SafeDisplayValue::float(v)),
        MemberValue::Scalar(MemberScalar::Float(_)) => None,
        MemberValue::Scalar(MemberScalar::String(v)) => Some(SafeDisplayValue::string(v)),
        MemberValue::Array(items) => Some(SafeDisplayValue::array(items.into_iter().map(project).collect::<Option<_>>()?)),
        MemberValue::Map(items) => {
            let entries = items.into_iter().map(|(key, value)| Some((key.to_owned(), project(value)?))).collect::<Option<_>>()?;
            Some(SafeDisplayValue::inline_table(entries))
        }
        MemberValue::Fields(fields) => {
            let entries = fields.into_iter().filter(|(_, value)| !matches!(value, MemberValue::Absent)).map(|(key, value)| Some((key.to_owned(), project(value)?))).collect::<Option<_>>()?;
            Some(SafeDisplayValue::inline_table(entries))
        }
    }
}
