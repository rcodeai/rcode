//! Owner-local configuration validation and presentation (CTX-API-04, CQC-API-02).
use std::sync::Arc;
use rcode_config_contract::{ApplyTiming, ArraySyntax, BindingRegistry, ConfigPresentationPayload, Disclosure, DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, FloatSyntax, InputDeclaration, InputSyntax, MemberScalar, MemberSelection, MemberValue, ObjectFieldSyntax, ObjectSyntax, OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity, PresentationBatch, PresentationDeclaration, PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent, SectionNull, SourceFlags, UnknownFields, CONFIG_CONTRACT_PRESENTATION};
use rcode_core::{ConfigResolutionContext, CoreError, CoreResult, HookOutcome, Scope, HOOK_CONFIG_VALIDATE};
use crate::config::{self, ContextConfig};

const SECTION: FieldKey = FieldKey::new("section");
const PATH: FieldPath = FieldPath::new(&["context_management"]);
const DEFAULT: FactKey<ContextConfig> = FactKey::new("context_management.default");
const VALUE: FactKey<ContextConfig> = FactKey::new("context_management.value");
const PRESENTATION: PresentationKey = PresentationKey::new("context_management", PATH);
const MEMBERS: MemberSelection = MemberSelection::Fields(&[
    ("triggers", MemberSelection::Array(&MemberSelection::Scalar)),
    ("strategy_order", MemberSelection::Array(&MemberSelection::Scalar)),
    ("threshold", MemberSelection::Scalar),
    ("output_reserve_ratio", MemberSelection::Scalar),
    ("recovery_target_ratio", MemberSelection::Scalar),
    ("summary_target", MemberSelection::Scalar),
]);
const RATIO: InputSyntax = InputSyntax::Float(&FloatSyntax { min: Some("0.0"), max: Some("1.0"), finite: true, rule: Some("strictly between zero and one") });
const SYNTAX: InputSyntax = InputSyntax::Object(&ObjectSyntax {
    unknown_fields: UnknownFields::Reject,
    rule: Some("recovery_target_ratio must be below threshold"),
    fields: &[
        ObjectFieldSyntax { name: "triggers", required: false, syntax: InputSyntax::Array(&ArraySyntax { items: InputSyntax::ConstrainedString("usage_threshold or context_overflow"), min_items: Some(1), max_items: None, unique: true, rule: None }) },
        ObjectFieldSyntax { name: "strategy_order", required: false, syntax: InputSyntax::Array(&ArraySyntax { items: InputSyntax::ConstrainedString("lowercase strategy name"), min_items: Some(1), max_items: None, unique: false, rule: None }) },
        ObjectFieldSyntax { name: "threshold", required: false, syntax: RATIO },
        ObjectFieldSyntax { name: "output_reserve_ratio", required: false, syntax: RATIO },
        ObjectFieldSyntax { name: "recovery_target_ratio", required: false, syntax: RATIO },
        ObjectFieldSyntax { name: "summary_target", required: false, syntax: InputSyntax::ConstrainedString("complete physical model target or @preset") },
    ],
});

pub(crate) fn register(scope: &Scope) -> CoreResult<()> {
    let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
    let owner = registry.register_owner(OwnerDeclaration::new(
        "context_management", "context_management", "context_management.validate",
        SectionAbsent::Defaults, SectionNull::Reject, PartialSection::FillFieldDefaults, UnknownFields::Reject,
        vec![FieldDeclaration::new(SECTION, PATH, VALUE.id(), Some(DEFAULT.id()), FieldAbsent::DefaultFact, FieldNull::Reject, ApplyTiming::NextUse, None, DisclosurePolicy::OwnerSafeProjection, PersistenceSensitivity::Ordinary)],
    ));
    owner.register_fact(FactDeclaration::new(DEFAULT, ConfigResolutionContext::new(None), [], [], |_, _| Ok(ContextConfig::default())))?;
    owner.register_fact(FactDeclaration::new(VALUE, ConfigResolutionContext::new(None), [SECTION], [InputDeclaration::required(DEFAULT)], |candidate, inputs| {
        candidate.with_raw_field(&SECTION, |document, _| match document.get("context_management") {
            Some(value) => config::parse_section(Some(value)).map_err(|e| CoreError::Config(e.to_string())),
            None => inputs.get(&DEFAULT).map(|value| value.as_ref().clone()),
        })
    }))?;
    owner.register_presentation(PresentationDeclaration::new(PRESENTATION, "configure context management policy", [], []).with_member_selection(MEMBERS).with_syntax(SYNTAX))?;
    let presentation_owner = owner.clone();
    scope.hooks().register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_, batch: &mut PresentationBatch| {
        let owner = presentation_owner.clone();
        Box::pin(async move { batch.for_owner(&owner, |payload| present(payload, &owner))?; Ok(HookOutcome::Continue) })
    })?;
    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_, payload| {
        let registry = registry.clone();
        Box::pin(async move {
            if let Err(error) = registry.verify() {
                payload.rejection_reason = Some(error.diagnostic("context_management"));
                return Ok(HookOutcome::ShortCircuit);
            }
            if let Err(error) = config::parse_section(payload.candidate.raw_section("context_management")) {
                payload.rejection_reason = Some(error);
                return Ok(HookOutcome::ShortCircuit);
            }
            Ok(HookOutcome::Continue)
        })
    })?;
    Ok(())
}

fn present(payload: &mut ConfigPresentationPayload, owner: &OwnerRegistration) -> CoreResult<()> {
    if *payload.request().metadata.key() != PRESENTATION { return Ok(()); }
    let default = SafeDisplayValue::inline_table(vec![
        ("triggers".into(), SafeDisplayValue::array(vec![SafeDisplayValue::string(crate::config::TRIGGER_USAGE_THRESHOLD), SafeDisplayValue::string(crate::config::TRIGGER_CONTEXT_OVERFLOW)])),
        ("strategy_order".into(), SafeDisplayValue::array(vec![SafeDisplayValue::string("native"), SafeDisplayValue::string("incremental_summary")])),
        ("threshold".into(), SafeDisplayValue::float(0.9)),
        ("output_reserve_ratio".into(), SafeDisplayValue::float(0.15)),
        ("recovery_target_ratio".into(), SafeDisplayValue::float(0.65)),
    ]);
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
        MemberValue::Map(items) => Some(SafeDisplayValue::inline_table(items.into_iter().map(|(key, value)| Some((key.to_owned(), project(value)?))).collect::<Option<_>>()?)),
        MemberValue::Fields(fields) => Some(SafeDisplayValue::inline_table(fields.into_iter().filter(|(_, value)| !matches!(value, MemberValue::Absent | MemberValue::Null)).map(|(key, value)| Some((key.to_owned(), project(value)?))).collect::<Option<_>>()?)),
    }
}
