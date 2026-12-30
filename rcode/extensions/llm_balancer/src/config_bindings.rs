//! Owner-local configuration metadata and presentation (BAL-API-01).
use std::sync::Arc;
use rcode_config_contract::{ApplyTiming, BindingRegistry, ConfigPresentationPayload, Disclosure, DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, InputDeclaration, MemberScalar, MemberSelection, MemberValue, OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity, PresentationBatch, PresentationDeclaration, PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent, SectionNull, SourceFlags, UnknownFields, CONFIG_CONTRACT_PRESENTATION};
use rcode_config_contract::{ArraySyntax, FloatSyntax, InputSyntax, IntegerSyntax, MapKeyCompletion, MapKeySyntax, MapSyntax, ObjectFieldSyntax, ObjectSyntax, OneOfSyntax};
use rcode_core::{ConfigResolutionContext, CoreResult, CountResolver, HookOutcome, Scope};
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
    ("context_window", MemberSelection::Scalar),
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

// Spec: BAL-API-01, CQC-API-02
const PATTERN: InputSyntax = InputSyntax::ConstrainedString("nonempty pattern without control characters");
const MAPPINGS: InputSyntax = InputSyntax::Map(&MapSyntax {
    key: MapKeySyntax { non_empty: true, rule: Some("member pattern without control characters") },
    value: InputSyntax::ConstrainedString("nonempty physical model name without control characters"),
    key_completion: MapKeyCompletion::None, rule: Some("at least one member mapping is required"),
});
const GROUP_SYNTAX: InputSyntax = InputSyntax::Map(&MapSyntax {
    key: MapKeySyntax { non_empty: true, rule: Some("nonempty group ID without control characters or wildcard characters; existing ID validation") },
    key_completion: MapKeyCompletion::ConfiguredIds, rule: None,
    value: InputSyntax::Object(&ObjectSyntax {
        unknown_fields: UnknownFields::Reject, rule: Some("member patterns select enabled physical provider IDs"),
        fields: &[
            ObjectFieldSyntax { name: "members", required: true, syntax: InputSyntax::Array(&ArraySyntax { items: PATTERN, min_items: Some(1), max_items: None, unique: false, rule: Some("control-free patterns of enabled physical provider IDs") }) },
            ObjectFieldSyntax { name: "exclude", required: false, syntax: InputSyntax::Array(&ArraySyntax { items: PATTERN, min_items: None, max_items: None, unique: false, rule: Some("control-free patterns of enabled physical provider IDs") }) },
            ObjectFieldSyntax { name: "strategy", required: false, syntax: InputSyntax::Enum(&["least_sessions"]) },
            ObjectFieldSyntax { name: "models", required: false, syntax: InputSyntax::Map(&MapSyntax {
                key: MapKeySyntax { non_empty: true, rule: Some("model alias without control characters") },
                value: MAPPINGS, key_completion: MapKeyCompletion::None, rule: None,
            }) },
            ObjectFieldSyntax { name: "context_window", required: false, syntax: InputSyntax::OneOf(&OneOfSyntax {
                alternatives: &[
                    InputSyntax::Integer(&IntegerSyntax { min: Some(1), max: None, rule: None }),
                    InputSyntax::ConstrainedString("strict base-1000 count string in k, m, g or t (decimals allowed); converted count must be positive"),
                ],
                rule: None,
            }) },
            ObjectFieldSyntax { name: "failover", required: false, syntax: InputSyntax::Object(&ObjectSyntax {
                unknown_fields: UnknownFields::Reject, rule: None,
                fields: &[
                    ObjectFieldSyntax { name: "http_status", required: false, syntax: InputSyntax::Array(&ArraySyntax {
                        items: InputSyntax::Integer(&IntegerSyntax { min: Some(400), max: Some(599), rule: None }),
                        min_items: None, max_items: None, unique: false, rule: None,
                    }) },
                    ObjectFieldSyntax { name: "network_error", required: false, syntax: InputSyntax::Bool },
                    ObjectFieldSyntax { name: "timeout", required: false, syntax: InputSyntax::Bool },
                    ObjectFieldSyntax { name: "cooldown_secs", required: false, syntax: InputSyntax::Integer(&IntegerSyntax { min: Some(0), max: None, rule: None }) },
                    ObjectFieldSyntax { name: "respect_retry_after", required: false, syntax: InputSyntax::Bool },
                    ObjectFieldSyntax { name: "usage", required: false, syntax: InputSyntax::Array(&ArraySyntax {
                        min_items: None, max_items: None, unique: false, rule: None,
                        items: InputSyntax::Object(&ObjectSyntax {
                            unknown_fields: UnknownFields::Reject, rule: Some("exactly one remaining threshold is required"),
                            fields: &[
                                ObjectFieldSyntax { name: "limit", required: true, syntax: PATTERN },
                                ObjectFieldSyntax { name: "remaining_ratio_below", required: false, syntax: InputSyntax::Float(&FloatSyntax { min: Some("0.0"), max: Some("1.0"), finite: true, rule: None }) },
                                ObjectFieldSyntax { name: "remaining_below", required: false, syntax: InputSyntax::Float(&FloatSyntax { min: Some("0.0"), max: None, finite: true, rule: None }) },
                            ],
                        }),
                    }) },
                ],
            }) },
        ],
    }),
});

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
    owner.register_presentation(PresentationDeclaration::new(PRESENTATION, "configure virtual provider groups and routing policy", [], []).with_member_selection(GROUPS).with_syntax(GROUP_SYNTAX))?;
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
            let entries = fields.into_iter().filter(|(_, value)| !matches!(value, MemberValue::Absent)).map(|(key, value)| {
                let display = if key == "context_window" {
                    match value {
                        MemberValue::Scalar(MemberScalar::String(raw)) => {
                            let tokens = CountResolver::new().resolve(&serde_json::Value::String(raw.to_owned()), "llm_balancer.context_window").ok()?;
                            (tokens > 0).then(|| SafeDisplayValue::integer(tokens))?
                        }
                        other => project(other)?,
                    }
                } else {
                    project(value)?
                };
                Some((key.to_owned(), display))
            }).collect::<Option<_>>()?;
            Some(SafeDisplayValue::inline_table(entries))
        }
    }
}

#[cfg(test)]
mod syntax_tests {
    use super::*;

    // Spec: BAL-API-01, BAL-ACC-01, CQC-API-02
    #[test]
    fn balancer_syntax_limits_configured_keys_to_root() {
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        register(&scope).unwrap();
        let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
        let graph = registry.verify().unwrap();
        let syntax = graph.presentation_metadata_iter()
            .find(|metadata| *metadata.key() == PRESENTATION).unwrap().syntax().unwrap();
        let InputSyntax::Map(root) = syntax else { panic!("expected map") };
        assert_eq!(root.key_completion, MapKeyCompletion::ConfiguredIds);
        let InputSyntax::Object(group) = root.value else { panic!("expected group") };
        let InputSyntax::OneOf(window_one_of) = group.fields.iter().find(|field| field.name == "context_window").unwrap().syntax else { panic!("expected context window one_of") };
        assert_eq!(window_one_of.alternatives.len(), 2);
        let InputSyntax::Integer(window) = window_one_of.alternatives[0] else { panic!("expected integer alternative") };
        assert_eq!(window.min, Some(1));
        assert!(matches!(window_one_of.alternatives[1], InputSyntax::ConstrainedString(_)));
        let InputSyntax::Map(aliases) = group.fields.iter().find(|field| field.name == "models").unwrap().syntax else { panic!("expected aliases") };
        assert_eq!(aliases.key_completion, MapKeyCompletion::None);
        let InputSyntax::Map(mappings) = aliases.value else { panic!("expected mappings") };
        assert_eq!(mappings.key_completion, MapKeyCompletion::None);
        let InputSyntax::Object(failover) = group.fields.iter().find(|field| field.name == "failover").unwrap().syntax else { panic!("expected failover") };
        let InputSyntax::Array(usage) = failover.fields.iter().find(|field| field.name == "usage").unwrap().syntax else { panic!("expected usage") };
        let InputSyntax::Object(rule) = usage.items else { panic!("expected usage rule") };
        assert!(rule.rule.unwrap().contains("exactly one"));
        let InputSyntax::Float(ratio) = rule.fields.iter().find(|field| field.name == "remaining_ratio_below").unwrap().syntax else { panic!("expected ratio") };
        assert_eq!((ratio.min, ratio.max, ratio.finite), (Some("0.0"), Some("1.0"), true));
    }
}
