use super::*;
use rcode_core::{ConfigDocument, ConfigSnapshot, CoreError, HookErrorPolicy, HookKey, Scope};
use rcode_protocol::{AgentId, ModelSpec, SessionId, TurnId};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Arc;

type Calls = Arc<AtomicUsize>;
type RenderFn =
    Box<dyn for<'a, 'b> Fn(&'a PromptContext<'b>) -> CoreResult<Option<String>> + Send + Sync>;

fn calls() -> Calls {
    Arc::new(AtomicUsize::new(0))
}

struct TestProvider {
    id: &'static str,
    kind: PromptSectionKind,
    order: i32,
    placement: PromptPlacement,
    calls: Calls,
    render_fn: RenderFn,
}

impl SystemPromptProvider for TestProvider {
    fn id(&self) -> &'static str {
        self.id
    }

    fn kind(&self) -> PromptSectionKind {
        self.kind.clone()
    }

    fn order(&self) -> i32 {
        self.order
    }

    fn placement(&self) -> PromptPlacement {
        self.placement
    }

    fn render(&self, ctx: &PromptContext<'_>) -> CoreResult<Option<String>> {
        self.calls.fetch_add(1, AtomicOrdering::SeqCst);
        (self.render_fn)(ctx)
    }
}

fn provider_with(
    id: &'static str,
    kind: PromptSectionKind,
    order: i32,
    placement: PromptPlacement,
    calls: Calls,
    render: impl for<'a, 'b> Fn(&'a PromptContext<'b>) -> CoreResult<Option<String>>
        + Send
        + Sync
        + 'static,
) -> Arc<dyn SystemPromptProvider> {
    Arc::new(TestProvider {
        id,
        kind,
        order,
        placement,
        calls,
        render_fn: Box::new(render),
    })
}

fn text_provider(
    id: &'static str,
    kind: PromptSectionKind,
    order: i32,
    placement: PromptPlacement,
    content: Option<&str>,
) -> Arc<dyn SystemPromptProvider> {
    let content = content.map(str::to_string);
    provider_with(
        id,
        kind,
        order,
        placement,
        calls(),
        move |_| -> CoreResult<Option<String>> { Ok(content.clone()) },
    )
}

fn section(
    id: &str,
    kind: PromptSectionKind,
    order: i32,
    placement: PromptPlacement,
    content: &str,
) -> PromptSection {
    PromptSection {
        id: id.to_string(),
        kind,
        order,
        placement,
        content: content.to_string(),
        source: "test".to_string(),
    }
}

/// Test-side validation of hook-mutated `volatile_sections`: only `TurnVolatile` entries with
/// unique IDs (`SPM-API-03`). Runtime acceptance owns this check in production.
fn validate_volatile_sections(sections: &[PromptSection]) -> CoreResult<()> {
    validate_sections(sections)?;
    if sections
        .iter()
        .any(|section| section.placement != PromptPlacement::TurnVolatile)
    {
        return Err(CoreError::Config(
            "volatile prompt sections must use turn_volatile placement".to_string(),
        ));
    }
    Ok(())
}

struct ContextFixture {
    scope: Scope,
    config: Arc<ConfigSnapshot>,
}

impl ContextFixture {
    fn new() -> Self {
        let scope = Scope::new_root(ConfigDocument::new());
        let config = scope.config();
        Self { scope, config }
    }

    fn context(&self) -> PromptContext<'_> {
        PromptContext {
            scope: &self.scope,
            session_id: None,
            session_meta: None,
            agent: None,
            turn: None,
            primary_model: None,
            active_model: None,
            workspace_policy: None,
            pinned_config: self.config.as_ref(),
            iteration: 0,
        }
    }
}

#[test]
fn taxonomy_and_placement_names_priorities_match_contract() {
    assert_eq!(PromptSectionKind::GenericRules.priority(), 10);
    assert_eq!(PromptSectionKind::ProjectRules.priority(), 20);
    assert_eq!(PromptSectionKind::Role.priority(), 30);
    assert_eq!(PromptSectionKind::SkillUsage.priority(), 40);
    assert_eq!(PromptSectionKind::Context.priority(), 50);
    assert_eq!(PromptSectionKind::Custom("custom_kind".to_string()).priority(), 60);

    assert_eq!(PromptSectionKind::GenericRules.as_str(), "generic_rules");
    assert_eq!(PromptSectionKind::ProjectRules.as_str(), "project_rules");
    assert_eq!(PromptSectionKind::Role.as_str(), "role");
    assert_eq!(PromptSectionKind::SkillUsage.as_str(), "skill_usage");
    assert_eq!(PromptSectionKind::Context.as_str(), "context");
    assert_eq!(
        PromptSectionKind::Custom("custom_kind".to_string()).as_str(),
        "custom_kind"
    );

    assert_eq!(PromptPlacement::StaticPrefix.priority(), 0);
    assert_eq!(PromptPlacement::TurnVolatile.priority(), 1);
    assert_eq!(PromptPlacement::StaticPrefix.as_str(), "static_prefix");
    assert_eq!(PromptPlacement::TurnVolatile.as_str(), "turn_volatile");

    assert_eq!(
        PromptBudget::default(),
        PromptBudget {
            max_static_chars: None,
            max_volatile_chars: None,
        }
    );
}

#[test]
fn identifier_and_custom_kind_validation_matches_grammar() {
    for valid in ["a", "0", "a0", "a.b", "a_b", "a-b", "a0._-z"] {
        assert!(validate_identifier(valid).is_ok(), "expected valid: {valid}");
    }
    let longest = "a".repeat(64);
    assert!(validate_identifier(&longest).is_ok());
    let too_long = "a".repeat(65);
    assert!(matches!(
        validate_identifier(&too_long),
        Err(CoreError::Config(_))
    ));

    let invalid_ids = [
        "", "A", ".a", "-a", "_a", "a/b", "a\\b", "a b", "a\nb", "a\tb", "a\u{0}b",
        "é", "a:b",
    ];
    for invalid in invalid_ids {
        assert!(
            matches!(validate_identifier(invalid), Err(CoreError::Config(_))),
            "expected invalid: {invalid:?}"
        );
    }

    for valid in ["custom", "a0", "a_b", "a-b", "a_b-c9"] {
        assert!(
            validate_custom_kind(valid).is_ok(),
            "expected valid custom kind: {valid}"
        );
    }
    let custom_too_long = "a".repeat(65);
    assert!(matches!(
        validate_custom_kind(&custom_too_long),
        Err(CoreError::Config(_))
    ));
    let invalid_kinds = [
        "",
        "A",
        "a.b",
        "a/b",
        "a b",
        "-a",
        "_a",
        "a\u{0}b",
        "role",
        "generic_rules",
        "project_rules",
        "skill_usage",
        "context",
    ];
    for invalid in invalid_kinds {
        assert!(
            matches!(validate_custom_kind(invalid), Err(CoreError::Config(_))),
            "expected invalid custom kind: {invalid:?}"
        );
    }
}

#[test]
fn register_validates_ids_and_custom_kinds_without_mutation() {
    let registry = SystemPromptRegistry::new();
    assert!(registry.provider_ids().is_empty());
    registry
        .register(text_provider(
            "keep",
            PromptSectionKind::GenericRules,
            0,
            PromptPlacement::StaticPrefix,
            Some("keep"),
        ))
        .unwrap();

    let too_long: &'static str = concat!(
        "aaaaaaaaaa",
        "aaaaaaaaaa",
        "aaaaaaaaaa",
        "aaaaaaaaaa",
        "aaaaaaaaaa",
        "aaaaaaaaaa",
        "aaaaa"
    );
    for invalid_id in [
        "",
        "Upper",
        ".leading",
        "has/slash",
        "has space",
        "has\nnewline",
        too_long,
    ] {
        let render_calls = calls();
        let provider = provider_with(
            invalid_id,
            PromptSectionKind::GenericRules,
            0,
            PromptPlacement::StaticPrefix,
            render_calls.clone(),
            |_| -> CoreResult<Option<String>> { Ok(Some("x".to_string())) },
        );
        assert!(matches!(registry.register(provider), Err(CoreError::Config(_))));
        assert_eq!(render_calls.load(AtomicOrdering::SeqCst), 0);
    }

    for invalid_kind in [
        "",
        "Upper",
        "has.dot",
        "role",
        "generic_rules",
        "project_rules",
        "skill_usage",
        "context",
    ] {
        let provider = provider_with(
            "valid-id",
            PromptSectionKind::Custom(invalid_kind.to_string()),
            0,
            PromptPlacement::StaticPrefix,
            calls(),
            |_| -> CoreResult<Option<String>> { Ok(Some("x".to_string())) },
        );
        assert!(matches!(registry.register(provider), Err(CoreError::Config(_))));
    }
    assert_eq!(registry.provider_ids(), vec!["keep"]);

    registry
        .register(text_provider(
            "custom-ok",
            PromptSectionKind::Custom("custom_kind".to_string()),
            0,
            PromptPlacement::StaticPrefix,
            Some("custom"),
        ))
        .unwrap();
    let duplicate = text_provider(
        "keep",
        PromptSectionKind::Role,
        9,
        PromptPlacement::StaticPrefix,
        Some("replacement"),
    );
    assert!(matches!(registry.register(duplicate), Err(CoreError::Config(_))));
    assert_eq!(registry.provider_ids(), vec!["custom-ok", "keep"]);

    let fixture = ContextFixture::new();
    let ctx = fixture.context();
    let collected = registry
        .collect(&ctx, PromptPlacement::StaticPrefix)
        .unwrap();
    assert_eq!(collected.len(), 2);
    let keep = collected.iter().find(|entry| entry.id == "keep").unwrap();
    assert_eq!(keep.content, "keep");
    assert_eq!(keep.kind, PromptSectionKind::GenericRules);
}

#[test]
fn collect_and_compose_are_deterministic_across_registration_and_input_orders() {
    let specs: [(&'static str, PromptSectionKind, i32, PromptPlacement, &'static str); 7] = [
        (
            "alpha",
            PromptSectionKind::Role,
            1,
            PromptPlacement::StaticPrefix,
            "role alpha",
        ),
        (
            "beta",
            PromptSectionKind::Role,
            -1,
            PromptPlacement::StaticPrefix,
            "role beta",
        ),
        (
            "gamma",
            PromptSectionKind::GenericRules,
            0,
            PromptPlacement::StaticPrefix,
            "generic",
        ),
        (
            "delta",
            PromptSectionKind::SkillUsage,
            5,
            PromptPlacement::TurnVolatile,
            "skills",
        ),
        (
            "epsilon",
            PromptSectionKind::Context,
            2,
            PromptPlacement::TurnVolatile,
            "context",
        ),
        (
            "zeta",
            PromptSectionKind::ProjectRules,
            1,
            PromptPlacement::StaticPrefix,
            "project",
        ),
        (
            "eta",
            PromptSectionKind::Custom("custom_kind".to_string()),
            0,
            PromptPlacement::TurnVolatile,
            "custom",
        ),
    ];
    let fixture = ContextFixture::new();
    let ctx = fixture.context();
    let config_section = PromptSection {
        id: "config-rule".to_string(),
        kind: PromptSectionKind::Custom("config_rule".to_string()),
        order: 0,
        placement: PromptPlacement::StaticPrefix,
        content: "configured rule".to_string(),
        source: "config".to_string(),
    };
    let orders: [[usize; 7]; 3] = [
        [0, 1, 2, 3, 4, 5, 6],
        [6, 5, 4, 3, 2, 1, 0],
        [3, 0, 6, 2, 5, 1, 4],
    ];
    let mut baseline: Option<(Vec<PromptSection>, Vec<PromptSection>, ComposedPrompt)> = None;

    for (permutation, order) in orders.iter().enumerate() {
        let registry = SystemPromptRegistry::new();
        for &index in order {
            let (id, kind, order_value, placement, content) = &specs[index];
            registry
                .register(text_provider(
                    *id,
                    kind.clone(),
                    *order_value,
                    *placement,
                    Some(*content),
                ))
                .unwrap();
        }

        let static_sections = registry
            .collect(&ctx, PromptPlacement::StaticPrefix)
            .unwrap();
        let volatile_sections = registry
            .collect(&ctx, PromptPlacement::TurnVolatile)
            .unwrap();

        let static_ids: Vec<&str> = static_sections.iter().map(|entry| entry.id.as_str()).collect();
        assert_eq!(static_ids, vec!["gamma", "zeta", "beta", "alpha"]);
        let volatile_ids: Vec<&str> = volatile_sections
            .iter()
            .map(|entry| entry.id.as_str())
            .collect();
        assert_eq!(volatile_ids, vec!["delta", "epsilon", "eta"]);
        assert!(static_sections
            .iter()
            .chain(volatile_sections.iter())
            .all(|entry| entry.source == entry.id));

        let mut sections = Vec::new();
        sections.extend(static_sections.clone());
        sections.extend(volatile_sections.clone());
        sections.push(config_section.clone());
        if permutation % 2 == 1 {
            sections.reverse();
        }
        validate_sections(&sections).unwrap();

        let composed = SystemPromptRegistry::compose(sections, &PromptBudget::default());
        assert_eq!(
            composed.static_prefix.as_deref(),
            Some("generic\n\nproject\n\nrole beta\n\nrole alpha\n\nconfigured rule")
        );
        let composed_volatile_ids: Vec<&str> = composed
            .volatile_tail
            .iter()
            .map(|entry| entry.id.as_str())
            .collect();
        assert_eq!(composed_volatile_ids, vec!["delta", "epsilon", "eta"]);
        assert!(composed.omissions.is_empty());

        if let Some((base_static, base_volatile, base_composed)) = &baseline {
            assert_eq!(&static_sections, base_static);
            assert_eq!(&volatile_sections, base_volatile);
            assert_eq!(&composed, base_composed);
        } else {
            baseline = Some((static_sections, volatile_sections, composed));
        }
    }
}

#[test]
fn section_validation_rejects_duplicates_and_invalid_fields_fail_closed() {
    let valid = section(
        "alpha",
        PromptSectionKind::GenericRules,
        0,
        PromptPlacement::StaticPrefix,
        "rules",
    );
    assert!(validate_sections(std::slice::from_ref(&valid)).is_ok());

    let duplicate_same_tier = section(
        "alpha",
        PromptSectionKind::Role,
        0,
        PromptPlacement::StaticPrefix,
        "other",
    );
    assert!(matches!(
        validate_sections(&[valid.clone(), duplicate_same_tier]),
        Err(CoreError::Config(_))
    ));

    let duplicate_other_tier = section(
        "alpha",
        PromptSectionKind::Role,
        0,
        PromptPlacement::TurnVolatile,
        "other",
    );
    assert!(matches!(
        validate_sections(&[valid.clone(), duplicate_other_tier]),
        Err(CoreError::Config(_))
    ));

    let mut invalid_id = valid.clone();
    invalid_id.id = "Invalid Id".to_string();
    assert!(matches!(
        validate_section(&invalid_id),
        Err(CoreError::Config(_))
    ));

    let mut invalid_source = valid.clone();
    invalid_source.source = "bad/source".to_string();
    assert!(matches!(
        validate_section(&invalid_source),
        Err(CoreError::Config(_))
    ));

    let mut invalid_kind = valid.clone();
    invalid_kind.kind = PromptSectionKind::Custom("role".to_string());
    assert!(matches!(
        validate_section(&invalid_kind),
        Err(CoreError::Config(_))
    ));

    for blank in ["", " ", "\n\t", "\u{2003}"] {
        let mut invalid_content = valid.clone();
        invalid_content.content = blank.to_string();
        assert!(matches!(
            validate_section(&invalid_content),
            Err(CoreError::Config(_))
        ));
    }
}

#[test]
fn render_static_prefix_preserves_slice_order_and_filters_placement() {
    let sections = vec![
        section(
            "first",
            PromptSectionKind::Role,
            50,
            PromptPlacement::StaticPrefix,
            "one",
        ),
        section(
            "ignored",
            PromptSectionKind::Role,
            -50,
            PromptPlacement::TurnVolatile,
            "volatile",
        ),
        section(
            "second",
            PromptSectionKind::GenericRules,
            -50,
            PromptPlacement::StaticPrefix,
            "two",
        ),
    ];
    assert_eq!(
        render_static_prefix(&sections).as_deref(),
        Some("one\n\ntwo")
    );

    let volatile_only = vec![section(
        "only",
        PromptSectionKind::Context,
        0,
        PromptPlacement::TurnVolatile,
        "x",
    )];
    assert_eq!(render_static_prefix(&volatile_only), None);
    assert_eq!(render_static_prefix(&[]), None);
}

#[test]
fn compose_enforces_independent_budgets_by_whole_section_omission() {
    let sections = vec![
        section(
            "a-top",
            PromptSectionKind::GenericRules,
            0,
            PromptPlacement::StaticPrefix,
            "12345",
        ),
        section(
            "b-mid",
            PromptSectionKind::ProjectRules,
            0,
            PromptPlacement::StaticPrefix,
            "éé",
        ),
        section(
            "c-low",
            PromptSectionKind::Role,
            0,
            PromptPlacement::StaticPrefix,
            "你好",
        ),
        section(
            "v-first",
            PromptSectionKind::SkillUsage,
            0,
            PromptPlacement::TurnVolatile,
            "v1",
        ),
        section(
            "v-second",
            PromptSectionKind::Context,
            0,
            PromptPlacement::TurnVolatile,
            "v2",
        ),
    ];
    validate_sections(&sections).unwrap();

    let full = SystemPromptRegistry::compose(
        sections.clone(),
        &PromptBudget {
            max_static_chars: Some(13),
            max_volatile_chars: Some(6),
        },
    );
    assert_eq!(
        full.static_prefix.as_deref(),
        Some("12345\n\néé\n\n你好")
    );
    assert_eq!(full.static_prefix.as_ref().unwrap().chars().count(), 13);
    let full_volatile_ids: Vec<&str> = full
        .volatile_tail
        .iter()
        .map(|entry| entry.id.as_str())
        .collect();
    assert_eq!(full_volatile_ids, vec!["v-first", "v-second"]);
    assert!(full.omissions.is_empty());

    let trim_one = SystemPromptRegistry::compose(
        sections.clone(),
        &PromptBudget {
            max_static_chars: Some(12),
            max_volatile_chars: Some(5),
        },
    );
    assert_eq!(trim_one.static_prefix.as_deref(), Some("12345\n\néé"));
    assert_eq!(trim_one.static_prefix.as_ref().unwrap().chars().count(), 9);
    assert_eq!(trim_one.omissions.len(), 2);
    assert_eq!(trim_one.omissions[0].id, "c-low");
    assert_eq!(trim_one.omissions[0].kind, PromptSectionKind::Role);
    assert_eq!(trim_one.omissions[0].placement, PromptPlacement::StaticPrefix);
    assert_eq!(trim_one.omissions[0].char_len, 2);
    assert_eq!(trim_one.omissions[0].reason, PromptOmissionReason::BudgetExceeded);
    assert_eq!(trim_one.omissions[1].id, "v-second");
    assert_eq!(trim_one.omissions[1].placement, PromptPlacement::TurnVolatile);
    assert_eq!(trim_one.omissions[1].char_len, 2);
    let trim_one_volatile_ids: Vec<&str> = trim_one
        .volatile_tail
        .iter()
        .map(|entry| entry.id.as_str())
        .collect();
    assert_eq!(trim_one_volatile_ids, vec!["v-first"]);
    assert_eq!(trim_one.volatile_tail[0].content, "v1");

    let exact_static_boundary = SystemPromptRegistry::compose(
        sections.clone(),
        &PromptBudget {
            max_static_chars: Some(9),
            max_volatile_chars: None,
        },
    );
    assert_eq!(
        exact_static_boundary.static_prefix.as_deref(),
        Some("12345\n\néé")
    );
    assert_eq!(exact_static_boundary.omissions.len(), 1);
    assert_eq!(exact_static_boundary.omissions[0].id, "c-low");
    let boundary_volatile_ids: Vec<&str> = exact_static_boundary
        .volatile_tail
        .iter()
        .map(|entry| entry.id.as_str())
        .collect();
    assert_eq!(boundary_volatile_ids, vec!["v-first", "v-second"]);

    let trim_static = SystemPromptRegistry::compose(
        sections.clone(),
        &PromptBudget {
            max_static_chars: Some(8),
            max_volatile_chars: None,
        },
    );
    assert_eq!(trim_static.static_prefix.as_deref(), Some("12345"));
    let trim_static_omitted: Vec<&str> = trim_static
        .omissions
        .iter()
        .map(|entry| entry.id.as_str())
        .collect();
    assert_eq!(trim_static_omitted, vec!["c-low", "b-mid"]);
    assert_eq!(trim_static.omissions[0].char_len, 2);
    assert_eq!(trim_static.omissions[1].char_len, 2);

    let trim_both = SystemPromptRegistry::compose(
        sections.clone(),
        &PromptBudget {
            max_static_chars: Some(4),
            max_volatile_chars: Some(5),
        },
    );
    assert_eq!(trim_both.static_prefix, None);
    let trim_both_volatile_ids: Vec<&str> = trim_both
        .volatile_tail
        .iter()
        .map(|entry| entry.id.as_str())
        .collect();
    assert_eq!(trim_both_volatile_ids, vec!["v-first"]);
    let trim_both_omitted: Vec<(&str, usize, PromptPlacement)> = trim_both
        .omissions
        .iter()
        .map(|entry| (entry.id.as_str(), entry.char_len, entry.placement))
        .collect();
    assert_eq!(
        trim_both_omitted,
        vec![
            ("c-low", 2, PromptPlacement::StaticPrefix),
            ("b-mid", 2, PromptPlacement::StaticPrefix),
            ("a-top", 5, PromptPlacement::StaticPrefix),
            ("v-second", 2, PromptPlacement::TurnVolatile),
        ]
    );

    let zero_caps = SystemPromptRegistry::compose(
        sections,
        &PromptBudget {
            max_static_chars: Some(0),
            max_volatile_chars: Some(0),
        },
    );
    assert_eq!(zero_caps.static_prefix, None);
    assert!(zero_caps.volatile_tail.is_empty());
    assert_eq!(zero_caps.omissions.len(), 5);
    assert_eq!(
        zero_caps
            .omissions
            .iter()
            .map(|entry| entry.char_len)
            .collect::<Vec<_>>(),
        vec![2, 2, 5, 2, 2]
    );
}

#[test]
fn collect_filters_tiers_drops_blank_outputs_and_respects_placement() {
    let static_calls = calls();
    let volatile_calls = calls();
    let none_calls = calls();
    let blank_calls = calls();
    let registry = SystemPromptRegistry::new();
    registry
        .register(provider_with(
            "static-one",
            PromptSectionKind::GenericRules,
            0,
            PromptPlacement::StaticPrefix,
            static_calls.clone(),
            |_| -> CoreResult<Option<String>> { Ok(Some("static".to_string())) },
        ))
        .unwrap();
    registry
        .register(provider_with(
            "volatile-one",
            PromptSectionKind::Context,
            0,
            PromptPlacement::TurnVolatile,
            volatile_calls.clone(),
            |_| -> CoreResult<Option<String>> { Ok(Some("volatile".to_string())) },
        ))
        .unwrap();
    registry
        .register(provider_with(
            "none-one",
            PromptSectionKind::Role,
            0,
            PromptPlacement::StaticPrefix,
            none_calls.clone(),
            |_| -> CoreResult<Option<String>> { Ok(None) },
        ))
        .unwrap();
    registry
        .register(provider_with(
            "blank-one",
            PromptSectionKind::ProjectRules,
            0,
            PromptPlacement::StaticPrefix,
            blank_calls.clone(),
            |_| -> CoreResult<Option<String>> { Ok(Some("  \n\t \u{2003}".to_string())) },
        ))
        .unwrap();

    let fixture = ContextFixture::new();
    let ctx = fixture.context();
    let static_sections = registry
        .collect(&ctx, PromptPlacement::StaticPrefix)
        .unwrap();
    assert_eq!(static_sections.len(), 1);
    assert_eq!(static_sections[0].id, "static-one");
    assert_eq!(static_sections[0].source, "static-one");
    assert_eq!(static_sections[0].content, "static");
    assert_eq!(static_calls.load(AtomicOrdering::SeqCst), 1);
    assert_eq!(none_calls.load(AtomicOrdering::SeqCst), 1);
    assert_eq!(blank_calls.load(AtomicOrdering::SeqCst), 1);
    assert_eq!(volatile_calls.load(AtomicOrdering::SeqCst), 0);

    let volatile_sections = registry
        .collect(&ctx, PromptPlacement::TurnVolatile)
        .unwrap();
    assert_eq!(volatile_sections.len(), 1);
    assert_eq!(volatile_sections[0].id, "volatile-one");
    assert_eq!(volatile_calls.load(AtomicOrdering::SeqCst), 1);
    assert_eq!(static_calls.load(AtomicOrdering::SeqCst), 1);
}

#[test]
fn collect_propagates_provider_errors_fail_closed() {
    let registry = SystemPromptRegistry::new();
    registry
        .register(text_provider(
            "a-ok",
            PromptSectionKind::GenericRules,
            0,
            PromptPlacement::StaticPrefix,
            Some("ok"),
        ))
        .unwrap();
    registry
        .register(provider_with(
            "b-fail",
            PromptSectionKind::ProjectRules,
            0,
            PromptPlacement::StaticPrefix,
            calls(),
            |_| -> CoreResult<Option<String>> {
                Err(CoreError::Config("render failed".to_string()))
            },
        ))
        .unwrap();
    registry
        .register(text_provider(
            "c-ok",
            PromptSectionKind::Role,
            0,
            PromptPlacement::StaticPrefix,
            Some("ok2"),
        ))
        .unwrap();

    let fixture = ContextFixture::new();
    let ctx = fixture.context();
    assert!(matches!(
        registry.collect(&ctx, PromptPlacement::StaticPrefix),
        Err(CoreError::Config(_))
    ));
}

#[test]
fn collect_releases_locks_before_rendering() {
    let registry = Arc::new(SystemPromptRegistry::new());
    let reentered = calls();
    let weak = Arc::downgrade(&registry);
    let reentered_flag = reentered.clone();
    let provider = provider_with(
        "reentrant",
        PromptSectionKind::Role,
        0,
        PromptPlacement::StaticPrefix,
        calls(),
        move |_| -> CoreResult<Option<String>> {
            let registry = weak.upgrade().expect("registry alive");
            reentered_flag.fetch_add(1, AtomicOrdering::SeqCst);
            registry.register(text_provider(
                "registered-inside",
                PromptSectionKind::GenericRules,
                0,
                PromptPlacement::StaticPrefix,
                Some("inside"),
            ))?;
            Ok(Some("rendered".to_string()))
        },
    );
    registry.register(provider).unwrap();

    let fixture = ContextFixture::new();
    let ctx = fixture.context();
    let sections = registry
        .collect(&ctx, PromptPlacement::StaticPrefix)
        .unwrap();
    assert_eq!(sections.len(), 1);
    assert_eq!(sections[0].id, "reentrant");
    assert_eq!(reentered.load(AtomicOrdering::SeqCst), 1);
    assert_eq!(
        registry.provider_ids(),
        vec!["reentrant", "registered-inside"]
    );
}

#[test]
fn hook_contract_and_payload_validation_match_spec() {
    let key: &HookKey<BeforeIterationPromptPayload> = &hooks::BEFORE_ITERATION;
    assert_eq!(key.name(), "system_prompt.before_iteration");
    assert_eq!(key.error_policy(), HookErrorPolicy::FailFast);

    let mut payload = BeforeIterationPromptPayload {
        session_id: SessionId::new("session-1"),
        agent_id: AgentId::new("agent-1"),
        turn_id: TurnId::new("turn-1"),
        iteration: 1,
        primary_model: ModelSpec {
            provider: "provider".to_string(),
            model: "model".to_string(),
            thinking_level: None,
        },
        volatile_sections: vec![section(
            "base",
            PromptSectionKind::Context,
            0,
            PromptPlacement::TurnVolatile,
            "base",
        )],
    };
    assert!(validate_volatile_sections(&payload.volatile_sections).is_ok());

    payload.volatile_sections.push(section(
        "added",
        PromptSectionKind::Role,
        -1,
        PromptPlacement::TurnVolatile,
        "notice",
    ));
    payload.volatile_sections.swap(0, 1);
    payload.volatile_sections[1].content = "updated".to_string();
    assert!(validate_volatile_sections(&payload.volatile_sections).is_ok());

    payload.volatile_sections.push(section(
        "static",
        PromptSectionKind::Role,
        0,
        PromptPlacement::StaticPrefix,
        "static",
    ));
    assert!(matches!(
        validate_volatile_sections(&payload.volatile_sections),
        Err(CoreError::Config(_))
    ));
    payload.volatile_sections.pop();

    payload.volatile_sections.push(section(
        "base",
        PromptSectionKind::Role,
        5,
        PromptPlacement::TurnVolatile,
        "duplicate",
    ));
    assert!(matches!(
        validate_volatile_sections(&payload.volatile_sections),
        Err(CoreError::Config(_))
    ));
    payload.volatile_sections.pop();

    payload.volatile_sections.push(section(
        "Bad Id",
        PromptSectionKind::GenericRules,
        0,
        PromptPlacement::TurnVolatile,
        "invalid",
    ));
    assert!(matches!(
        validate_volatile_sections(&payload.volatile_sections),
        Err(CoreError::Config(_))
    ));
    payload.volatile_sections.pop();

    payload.volatile_sections.push(section(
        "custom-bad",
        PromptSectionKind::Custom("context".to_string()),
        0,
        PromptPlacement::TurnVolatile,
        "invalid",
    ));
    assert!(matches!(
        validate_volatile_sections(&payload.volatile_sections),
        Err(CoreError::Config(_))
    ));
    payload.volatile_sections.pop();
    assert!(validate_volatile_sections(&payload.volatile_sections).is_ok());

    assert_eq!(payload.session_id.0, "session-1");
    assert_eq!(payload.agent_id.0, "agent-1");
    assert_eq!(payload.turn_id.0, "turn-1");
    assert_eq!(payload.iteration, 1);
    assert_eq!(payload.primary_model.provider, "provider");
    assert_eq!(payload.primary_model.model, "model");
}
