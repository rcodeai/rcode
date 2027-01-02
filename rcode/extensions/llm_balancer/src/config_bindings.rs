//! Owner-local configuration metadata and presentation (BAL-API-01).
use std::sync::Arc;
use rcode_config_contract::{ApplyTiming, BindingRegistry, ConfigPresentationPayload, Disclosure, DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, InputDeclaration, MemberScalar, MemberSelection, MemberValue, OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity, PresentationBatch, PresentationDeclaration, PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent, SectionNull, SourceFlags, UnknownFields, CONFIG_CONTRACT_PRESENTATION};
use rcode_config_contract::{ArraySyntax, FloatSyntax, InputSyntax, IntegerSyntax, MapKeyCompletion, MapKeySyntax, MapSyntax, ObjectFieldSyntax, ObjectSyntax, OneOfSyntax, ValueCompletion};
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
    ("preference", MemberSelection::Array(&MemberSelection::Scalar)),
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

// Spec: BAL-API-01, BAL-API-02, BAL-API-04, CQC-API-02
const PROVIDERS_GUIDE: &str = r#"Defines virtual provider groups under `llm_balancer.providers`, keyed by group provider ID. A group is a routing provider, not an inference provider; only matching enabled physical provider IDs perform inference. An absent section is an empty map. Group IDs must be nonempty and free of control and wildcard characters, and unknown group or nested fields are rejected. Group IDs are configuration choices; this guide never embeds current provider, model, or quota-limit identifiers. Discover enabled physical provider IDs and reported quota limit IDs with the shared `/usage` command; inspect the current model catalog with the shared `/model` command (`/model ls`, `/model refresh`).

Membership:
- `members` is a required nonempty array of nonempty, control-free patterns matched against enabled physical provider IDs by complete, case-sensitive ID; `*` matches zero or more Unicode scalar characters, `?` matches exactly one, and every other character is literal. Duplicate resolved members count once. Virtual providers, including the group itself, are never included, and an explicit non-wildcard virtual member is rejected. Patterns are validated against static declarations, including disabled and unavailable providers, and dynamic provider IDs. Patterns are open selectors: they need not match a currently listed ID, and membership is reconciled when enabled providers change. Discover currently enabled physical provider IDs with `/usage` or the `/model` catalog.
- `exclude` is an optional array of the same patterns; exclusion wins over every inclusion and overrides `members`.
- `strategy` accepts `cache_aware` (the default) or `least_sessions`. Strategy changes hot-reload without restart: a reusable per-agent segment keeps its remembered eligible `cache_aware` member affinity across the change while a new agent segment or advanced `segment_epoch` uses the new strategy immediately. Segment bindings and persisted `provider_routes_v1` session preferences never convert into one another. Other field changes take effect on the next unpinned resolution. Reconcile membership when enabled providers change; an empty resolved member set makes the group unavailable instead of routing outside it.

- `preference` is an optional nonempty array of up to five unique keys: `remaining_ratio_desc`, `in_flight_asc`, `active_segments_asc`, `sessions_asc`, `parent_account_last`. New or reselected bindings compare candidates lexicographically in listed order before the strategy's original ranking and random tie; sticky, pinned, intent and session-preference paths are unaffected. `remaining_ratio_desc` ranks fresh per-member ratios descending (unknown last) and triggers one concurrent refreshing quota query for candidates lacking a usable ratio. Absent leaves ranking unchanged; hot reload applies without restart.

`models` maps a logical alias to nonempty pattern-to-physical-model mappings. For a declared alias, only matching mapped members qualify; an unmapped model name passes through unchanged and keeps its thinking level. Aliases shadow same-named physical catalog entries, and an alias is never inferred from a catalog display name. Pattern precedence for a member: an exact member ID wins, then the pattern with the most literal characters, then the fewest wildcards. Equal-ranked patterns that map the same member to different physical models are rejected for every candidate member before publication; equal-ranked identical targets are allowed. Use the shared `/model` catalog (`/model ls`, `/model refresh`) to inspect currently listed physical model IDs and advertised thinking levels; this guide never embeds configured or discovered identifiers.

`context_window` accepts a positive integer token count or a strict base-1000 count string with unit `k`, `m`, `g`, or `t` (decimals allowed, exact positive conversion). It overrides the derived catalog limit for aliases and pass-through models. Without it, a group advertises the minimum known positive window of all eligible mapped physical targets only when every target has a known positive value; any unknown target or no eligible target leaves the window unknown. The window is metadata, not a dispatch allowlist, and physical metadata still governs routing.

`failover` controls failure and quota policy:
- Triggers apply only to a matching typed failure before visible progress: `http_status` lists HTTP codes in `400..=599` (default `[429]`), `network_error` and `timeout` default `false`, and `cooldown_secs` is a nonnegative default cooldown in seconds (default `60`).
- A matching failure excludes the failed member for the cooldown and selects another eligible untried member without suspending the request to wait. `respect_retry_after` (default `true`) extends cooldown when a longer valid upstream retry delay is present. Exhaustion hands off to the ordered fallback path; failover never multiplies retries for the same failure. A classified context-overflow response goes to the runtime recovery path before group failover or cooldown even when its status matches; cancellation is never a failover signal.
- `usage` is an array of quota rules, default empty. Each rule requires `limit` (an open pattern over stable limit IDs reported for that member, using the same complete case-sensitive `*` and `?` matching as membership; discover current limit IDs and freshness with `/usage`) and exactly one of `remaining_ratio_below` (finite, in `[0.0, 1.0]`) or `remaining_below` (finite, nonnegative). Exclude a member on a strict below-threshold match against fresh applicable provider-scoped observations; missing, expired, unsupported, or failed observations never imply exhaustion, and a model-specific exclusion must not penalize unrelated models.

Adding, replacing, and removing groups applies on committed reload without restart; a rejected reload keeps assignments, catalog, and cooldowns unchanged. Removing a group prevents new admissions while already admitted calls may finish.

Synthetic TOML example (illustrative values, not defaults or current identifiers):

```toml
[llm_balancer.providers.example_group]
members = ["example-provider-*", "example-backup"]
exclude = ["example-provider-disabled"]
strategy = "least_sessions"
preference = ["remaining_ratio_desc", "in_flight_asc"]
context_window = "64k"

[llm_balancer.providers.example_group.models."example-chat"]
"example-provider-*" = "upstream-chat"
"example-backup" = "upstream-backup-chat"

[llm_balancer.providers.example_group.failover]
http_status = [429, 503]
network_error = true
timeout = true
cooldown_secs = 30
respect_retry_after = true

[[llm_balancer.providers.example_group.failover.usage]]
limit = "example-limit-*"
remaining_ratio_below = 0.1
```
"#;
const PATTERN: InputSyntax = InputSyntax::SuggestedString {
    rule: "nonempty pattern without control characters",
    completion: ValueCompletion::PhysicalProviders,
};
const MAPPINGS: InputSyntax = InputSyntax::Map(&MapSyntax {
    key: MapKeySyntax { non_empty: true, rule: Some("member pattern without control characters") },
    value: InputSyntax::SuggestedString {
        rule: "nonempty physical model name without control characters",
        completion: ValueCompletion::Models,
    },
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
            ObjectFieldSyntax { name: "strategy", required: false, syntax: InputSyntax::Enum(&["cache_aware", "least_sessions"]) },
            ObjectFieldSyntax { name: "preference", required: false, syntax: InputSyntax::Array(&ArraySyntax {
                items: InputSyntax::Enum(config::PREFERENCE_KEYS), min_items: Some(1), max_items: Some(5), unique: true,
                rule: Some("ordered unique ranking keys applied on new or reselected bindings before the strategy ranking"),
            }) },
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
    owner.register_presentation(PresentationDeclaration::new(PRESENTATION, "configure virtual provider groups and routing policy", [], []).with_member_selection(GROUPS).with_syntax(GROUP_SYNTAX).with_guide(PROVIDERS_GUIDE))?;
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
        source = source.union(flags);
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
        let InputSyntax::Enum(strategies) = group.fields.iter().find(|field| field.name == "strategy").unwrap().syntax else { panic!("expected strategy enum") };
        assert_eq!(strategies, ["cache_aware", "least_sessions"]);
        assert_eq!(config::parse_section(None).unwrap().providers.len(), 0);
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

        let metadata = graph.presentation_metadata_iter()
            .find(|metadata| *metadata.key() == PRESENTATION)
            .expect("providers presentation metadata");
        let guide = metadata.guide().expect("providers usage guide");
        assert!(!guide.trim().is_empty());
        assert!(guide.chars().count() <= 8_000);
        assert!(guide.chars().all(|character| !character.is_control() || character == '\n' || character == '\t'));
        assert!(guide.contains("```toml"));
        assert!(metadata.guide_sources().is_empty());
        assert!(guide.contains("enabled physical provider IDs"));
        assert!(guide.contains("stable limit IDs"));
        assert!(guide.contains("/usage"));
        assert!(guide.contains("/model"));
    }

    // Spec: BAL-API-01, BAL-ACC-08
    #[test]
    fn bal_pref_recursive_syntax_contract() {
        let InputSyntax::Map(root) = GROUP_SYNTAX else { panic!("expected map") };
        let InputSyntax::Object(group) = root.value else { panic!("expected group object") };
        let field = group.fields.iter().find(|field| field.name == "preference").expect("preference field");
        assert!(!field.required);
        let InputSyntax::Array(array) = field.syntax else { panic!("expected preference array") };
        assert_eq!((array.min_items, array.max_items, array.unique), (Some(1), Some(5), true));
        let InputSyntax::Enum(keys) = array.items else { panic!("expected preference enum") };
        assert_eq!(keys, ["remaining_ratio_desc", "in_flight_asc", "active_segments_asc", "sessions_asc", "parent_account_last"]);
    }
}
