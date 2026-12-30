//! Owner-local typed configuration bindings for configured providers.

use crate::config::{resolve_section_value, LlmProvidersConfig};
use rcode_config_contract::{
    ApplyTiming, BindingGraph, BindingRegistry, ConfigPresentationPayload, Disclosure,
    DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull,
    FieldPath, InputDeclaration, MemberScalar, MemberSelection, MemberValue, OwnerDeclaration,
    OwnerRegistration, PartialSection, PersistenceSensitivity, PresentationBatch,
    PresentationDeclaration, PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent,
    SectionNull, SourceFlags, UnknownFields, CONFIG_CONTRACT_PRESENTATION,
};
use rcode_config_contract::{ArraySyntax, InputSyntax, IntegerSyntax, MapKeyCompletion, MapKeySyntax, MapSyntax, ObjectFieldSyntax, ObjectSyntax, OneOfSyntax};
use rcode_core::{
    ConfigDocument, ConfigResolutionContext, CoreError, CoreResult, CountResolver,
    DurationResolver, DurationUnit, HookOutcome, Scope,
};
use serde_json::Value;
use std::collections::HashSet;
use std::sync::{Arc, LazyLock};

const OWNER: &str = "llm_providers";
const VALIDATOR: &str = "llm_providers.validate";
const SECTION_FIELD: FieldKey = FieldKey::new("section");
const PROVIDERS_FIELD: FieldKey = FieldKey::new("providers");
const USAGE_FIELD: FieldKey = FieldKey::new("usage_cache_secs");
const SECTION_PATH: FieldPath = FieldPath::new(&["llm_providers"]);
const PROVIDERS_PATH: FieldPath = FieldPath::new(&["llm_providers", "providers"]);
const USAGE_PATH: FieldPath = FieldPath::new(&["llm_providers", "usage_cache_secs"]);
const APPLY_TIMING: ApplyTiming = ApplyTiming::NextUse;
const DEFAULT_TIMEOUT_FIELD: &str = "default_timeout_ms";
pub(crate) const CONFIG_FACT: FactKey<LlmProvidersConfig> = FactKey::new("llm_providers.config");
const EMPTY_CONFIG_FACT: FactKey<LlmProvidersConfig> = FactKey::new("llm_providers.empty_config");
const USAGE_PRESENTATION: PresentationKey =
    PresentationKey::new("llm_providers.usage_cache_secs", USAGE_PATH);
const PRESENTATION_KEY: PresentationKey =
    PresentationKey::new("llm_providers.providers", PROVIDERS_PATH);
const PRESENTATION_DESCRIPTION: &str =
    "configure LLM provider entries and their nonsecret settings";
// Spec: LLM-API-02, LLM-API-05, CQC-API-02
static PROVIDERS_GUIDE: LazyLock<String> = LazyLock::new(build_providers_guide);

fn providers_guide() -> &'static str {
    &PROVIDERS_GUIDE
}

fn build_providers_guide() -> String {
    let mut guide = String::new();
    guide.push_str("Configures physical provider entries under `llm_providers.providers`. Map keys are provider registration IDs; only entries present in this map are registered, and an absent or empty section registers no providers. Provider registration IDs are configuration choices, not a discovered catalog; this guide never embeds current provider or model identifiers. To inspect the current model catalog, enabled physical providers, and advertised model IDs and thinking levels, use the shared `/model` command (`/model ls`, `/model refresh`); to inspect provider quotas and available limit identities, use `/usage`.\n\n");
    let enabled = crate::provider_kind_descriptors()
        .iter()
        .filter(|descriptor| descriptor.enabled())
        .collect::<Vec<_>>();
    if enabled.is_empty() {
        guide.push_str("No adapter kinds are enabled in this build, so no provider entries can be registered.\n");
    } else {
        guide.push_str("Each entry requires an enabled adapter `kind`. Adapter kinds enabled in this build:\n");
        for descriptor in &enabled {
            guide.push_str(&format!(
                "- `{}` ({}, Cargo feature `{}`; ",
                descriptor.kind(),
                descriptor.protocol(),
                descriptor.feature()
            ));
            if descriptor.requires_explicit_base_url() {
                guide.push_str("requires an explicit absolute `http` or `https` URL with a host");
            } else {
                guide.push_str("defaults to its official endpoint");
            }
            let protocols = descriptor.chat_protocols();
            if !protocols.is_empty() {
                guide.push_str("; `chat_protocol` accepts ");
                for (index, protocol) in protocols.iter().enumerate() {
                    if index > 0 {
                        guide.push_str(", ");
                    }
                    guide.push('`');
                    guide.push_str(protocol);
                    guide.push('`');
                }
                if descriptor.supports_chat_protocol_value("generic") {
                    guide.push_str(" (omission means `generic`)");
                }
            }
            if descriptor.supports_thinking_source() {
                guide.push_str("; supports `thinking_source`");
            }
            guide.push_str(")\n");
        }
    }
    if !enabled.is_empty() {
        guide.push_str("\nKind-specific rules:\n");
        if enabled.iter().any(|descriptor| descriptor.supports_chat_protocol()) {
            guide.push_str("- `chat_protocol` is valid only for a kind that lists accepted values above; it selects that kind's wire dialect and is never inferred from a provider ID, model, or URL. Omission selects `generic` where the kind lists it. Chat Completions entries previously written with the Responses kind use the Chat Completions kind with an explicit protocol.\n");
        }
        if enabled.iter().any(|descriptor| descriptor.supports_thinking_source()) {
            guide.push_str("- `thinking_source` is valid only for a kind marked as supporting it above, accepts `live_first` or `prefer_summary`, and defaults to `live_first` when omitted. It affects only displayed reasoning text and is never sent upstream.\n");
        }
        guide.push_str("- Endpoints: kinds with a default use their official endpoint, while a kind marked as requiring an explicit URL accepts an absolute `http` or `https` URL with a host. Any explicitly configured endpoint is treated as a custom route for automatic discovery, even when it spells the official URL.\n");
    }
    guide.push_str(r#"
`auto_discover`: omission permits automatic catalog discovery only for a built-in kind using its unmodified official endpoint; setting `true` opts a discovery-capable provider in, and `false` disables automatic discovery only (explicit refresh still works). Kinds that require an explicit URL do not have a built-in endpoint and do not auto-discover by default. Manual model IDs remain available when discovery is disabled or unsupported.

Credentials resolve with environment precedence: an environment-backed source, whether configured or supplied by the kind's built-in default, is read at request time and always wins; an inline credential is used only when that environment variable is unset or empty. A kind that lists no built-in credential default has no built-in credential fallback. Empty or whitespace-only configured credentials are rejected. Environment-backed values are resolved at request time and never copied into snapshots; inline credentials are redacted from diagnostics, logs, events, and safe presentation.

Prompt caching is opt-in per provider entry through its nested prompt-cache object, never as a section-level alias. When present it requires a nonempty, stable, nonsecret account/route label that must be rotated when that authority changes, rejects unknown nested keys, and defaults explicit cache-write controls to off. Without that object no new cache hints or write controls are sent. Only eligible official endpoints receive provider-specific cache controls; changing the label or write policy changes the cache binding for subsequent requests only.

`default_timeout_ms` is a positive fallback timeout in integer milliseconds or a strict duration string (ASCII digits plus one case-sensitive `ms`, `s`, `m`, `h`, or `d` unit; no whitespace, signs, fractions, or rounding). A request without its own timeout uses this fallback, a request value overrides it, and a request-level explicit zero disables the deadline. `default_max_retries` is a nonnegative retry fallback: a request without a retry budget uses it, a request value overrides it, and a request-level explicit zero disables retries. Omitted defaults mean no deadline or no retries.

`models` is manual public metadata. Each `id` must be nonempty, unique within the provider, and control-free; optional `display_name` is inert text and must also be control-free. `context_window` and `max_output_tokens` take a positive integer or a strict base-1000 count string with unit `k`, `m`, `g`, or `t` (case-insensitive, decimals allowed, exact positive integer conversion). `thinking_levels` is an ordered list of `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`, or nonempty custom tokens without whitespace, controls, colon, or comma (`default` and `auto` are reserved). `vision` and `tool_calling` are booleans. For a matching exact model ID, manual fields override remote values; missing manual fields may be filled from known remote values; manual-only IDs remain listed. Never infer metadata from model names. To inspect currently discovered or listed model IDs and advertised thinking levels, use the shared `/model` catalog (`/model ls`, `/model refresh`); this guide never embeds current provider or model identifiers.

Changes apply on the next use: in-flight requests keep the provider entry captured when they began. A rejected validation or reload keeps the active providers unchanged.
"#);
    if let Some(descriptor) = enabled
        .iter()
        .find(|descriptor| descriptor.supports_thinking_source() && !descriptor.requires_explicit_base_url())
        .or_else(|| enabled.iter().find(|descriptor| !descriptor.requires_explicit_base_url()))
        .or_else(|| enabled.first())
    {
        guide.push_str(&format!(
            "\nSynthetic TOML example (illustrative values, not defaults):\n\n```toml\n[llm_providers.providers.example_provider]\nkind = \"{}\"\n",
            descriptor.kind()
        ));
        if descriptor.requires_explicit_base_url() {
            guide.push_str("# Endpoint and credential settings are illustrative and omitted here.\n");
        }
        if descriptor.supports_thinking_source() {
            guide.push_str("thinking_source = \"prefer_summary\"\n");
        }
        guide.push_str("auto_discover = false\ndefault_timeout_ms = \"30s\"\ndefault_max_retries = 1\n\n[[llm_providers.providers.example_provider.models]]\nid = \"example-model\"\ndisplay_name = \"Example Model\"\ncontext_window = \"128k\"\nmax_output_tokens = 8192\nthinking_levels = [\"low\", \"high\"]\nvision = true\ntool_calling = true\n```\n");
    }
    guide
}
const PROVIDERS_SELECTION: MemberSelection = MemberSelection::Map(&MemberSelection::Fields(&[
    ("kind", MemberSelection::Scalar),
    ("chat_protocol", MemberSelection::Scalar),
    ("thinking_source", MemberSelection::Scalar),
    ("auto_discover", MemberSelection::Scalar),
    ("default_timeout_ms", MemberSelection::Scalar),
    ("default_max_retries", MemberSelection::Scalar),
    (
        "prompt_cache",
        MemberSelection::Fields(&[
            ("scope", MemberSelection::Hidden),
            ("explicit_writes", MemberSelection::Scalar),
        ]),
    ),
    (
        "models",
        MemberSelection::Array(&MemberSelection::Fields(&[
            ("id", MemberSelection::Scalar),
            ("display_name", MemberSelection::Scalar),
            ("context_window", MemberSelection::Scalar),
            ("max_output_tokens", MemberSelection::Scalar),
            (
                "thinking_levels",
                MemberSelection::Array(&MemberSelection::Scalar),
            ),
            ("vision", MemberSelection::Scalar),
            ("tool_calling", MemberSelection::Scalar),
        ])),
    ),
    ("base_url", MemberSelection::Hidden),
    ("api_key", MemberSelection::Hidden),
    ("api_key_env", MemberSelection::Hidden),
    ("native_context_scope", MemberSelection::Hidden),
    ("extra_headers", MemberSelection::Hidden),
]));

// Spec: LLM-API-02, CQC-API-02
const NONNEGATIVE: InputSyntax = InputSyntax::Integer(&IntegerSyntax { min: Some(0), max: None, rule: None });
const POSITIVE: InputSyntax = InputSyntax::Integer(&IntegerSyntax { min: Some(1), max: None, rule: None });
const POSITIVE_COUNT: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &[
        POSITIVE,
        InputSyntax::ConstrainedString("strict base-1000 count string in k, m, g or t (decimals allowed); converted count must be positive"),
    ],
    rule: None,
});
const PROVIDERS_SYNTAX: InputSyntax = InputSyntax::Map(&MapSyntax {
    key: MapKeySyntax { non_empty: true, rule: Some("exact provider registration ID") },
    key_completion: MapKeyCompletion::ConfiguredIds, rule: None,
    value: InputSyntax::Object(&ObjectSyntax {
        unknown_fields: UnknownFields::Ignore,
        rule: Some("chat_protocol applies only to openai_compat; thinking_source applies only to openai; kind-specific defaults, required fields, URLs and credentials remain owner-validated"),
        fields: &[
            ObjectFieldSyntax { name: "kind", required: true, syntax: InputSyntax::Enum(&["openai", "anthropic", "openai_compat", "deepseek_responses"]) },
            ObjectFieldSyntax { name: "chat_protocol", required: false, syntax: InputSyntax::Enum(&["generic", "deepseek", "kimi"]) },
            ObjectFieldSyntax { name: "thinking_source", required: false, syntax: InputSyntax::Enum(&["live_first", "prefer_summary"]) },
            ObjectFieldSyntax { name: "auto_discover", required: false, syntax: InputSyntax::Bool },
            ObjectFieldSyntax { name: "default_timeout_ms", required: false, syntax: InputSyntax::OneOf(&OneOfSyntax {
                alternatives: &[POSITIVE, InputSyntax::ConstrainedString("strict duration in ms, s, m, h or d; converted milliseconds must be positive")], rule: None,
            }) },
            ObjectFieldSyntax { name: "default_max_retries", required: false, syntax: NONNEGATIVE },
            ObjectFieldSyntax { name: "prompt_cache", required: false, syntax: InputSyntax::Object(&ObjectSyntax {
                fields: &[ObjectFieldSyntax { name: "explicit_writes", required: false, syntax: InputSyntax::Bool }],
                unknown_fields: UnknownFields::Reject, rule: Some("a nonempty owner-hidden label is required when present"),
            }) },
            ObjectFieldSyntax { name: "models", required: false, syntax: InputSyntax::Array(&ArraySyntax {
                items: InputSyntax::Object(&ObjectSyntax {
                    fields: &[
                        ObjectFieldSyntax { name: "id", required: true, syntax: InputSyntax::ConstrainedString("nonempty model ID without control characters") },
                        ObjectFieldSyntax { name: "display_name", required: false, syntax: InputSyntax::ConstrainedString("display name without control characters") },
                        ObjectFieldSyntax { name: "context_window", required: false, syntax: POSITIVE_COUNT },
                        ObjectFieldSyntax { name: "max_output_tokens", required: false, syntax: POSITIVE_COUNT },
                        ObjectFieldSyntax { name: "thinking_levels", required: false, syntax: InputSyntax::Array(&ArraySyntax {
                            items: InputSyntax::ConstrainedString("thinking level: none, minimal, low, medium, high, xhigh, max, or a nonempty custom token without whitespace, controls, colon or comma; default and auto are reserved"), min_items: None, max_items: None, unique: false, rule: None,
                        }) },
                        ObjectFieldSyntax { name: "vision", required: false, syntax: InputSyntax::Bool },
                        ObjectFieldSyntax { name: "tool_calling", required: false, syntax: InputSyntax::Bool },
                    ],
                    unknown_fields: UnknownFields::Reject, rule: None,
                }),
                min_items: None, max_items: None, unique: false, rule: Some("manual model IDs must be unique and contain no control characters"),
            }) },
        ],
    }),
});
const USAGE_SYNTAX: InputSyntax = InputSyntax::Integer(&IntegerSyntax {
    min: Some(0), max: None, rule: Some("seconds; zero disables reuse"),
});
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
        vec![
            FieldDeclaration::new(
                SECTION_FIELD,
                SECTION_PATH,
                CONFIG_FACT.id(),
                Some(EMPTY_CONFIG_FACT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                APPLY_TIMING,
                None,
                DisclosurePolicy::Withhold,
                PersistenceSensitivity::Credential,
            ),
            FieldDeclaration::new(
                PROVIDERS_FIELD,
                PROVIDERS_PATH,
                CONFIG_FACT.id(),
                Some(EMPTY_CONFIG_FACT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                APPLY_TIMING,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Credential,
            ),
            FieldDeclaration::new(
                USAGE_FIELD, USAGE_PATH, CONFIG_FACT.id(), Some(EMPTY_CONFIG_FACT.id()),
                FieldAbsent::DefaultFact, FieldNull::Reject, ApplyTiming::Immediate, None,
                DisclosurePolicy::OwnerSafeProjection, PersistenceSensitivity::Ordinary,
            ),
        ],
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
    owner.register_presentation(
        PresentationDeclaration::new(
            USAGE_PRESENTATION, "set quota observation cache duration in seconds", [], [],
        ).with_member_selection(MemberSelection::Scalar).with_syntax(USAGE_SYNTAX),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(PRESENTATION_KEY, PRESENTATION_DESCRIPTION, [], [])
            .with_member_selection(PROVIDERS_SELECTION)
            .with_syntax(PROVIDERS_SYNTAX)
            .with_guide(providers_guide()),
    )?;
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

/// Registers the canonical fail-fast owner projection hook (`CQC-API-02`).
pub(crate) fn register_presentation_hook(
    scope: &Scope,
    owner: OwnerRegistration,
) -> CoreResult<()> {
    scope.hooks().register(
        &CONFIG_CONTRACT_PRESENTATION,
        0,
        move |_scope, batch: &mut PresentationBatch| {
            let owner = owner.clone();
            Box::pin(async move {
                batch.for_owner(&owner, |payload: &mut ConfigPresentationPayload| {
                    project_presentation(payload, &owner)
                })?;
                Ok(HookOutcome::Continue)
            })
        },
    )
}

fn project_presentation(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
) -> CoreResult<()> {
    let key = *payload.request().metadata.key();
    if key == USAGE_PRESENTATION {
        let default = crate::config::default_usage_cache_secs();
        if payload.is_default_only() {
            return payload.push(owner, PresentationRow::default_only(
                key, Some(SafeDisplayValue::integer(default)),
            ));
        }
        let Some(value) = payload.selected_members(owner, &key)? else {
            return Ok(());
        };
        let effective = match value {
            MemberValue::Absent => default,
            MemberValue::Scalar(MemberScalar::Unsigned(value)) => value,
            MemberValue::Scalar(MemberScalar::Integer(value)) if value >= 0 => value as u64,
            _ => return Ok(()),
        };
        let Disclosure::Known(source) = complete_source_flags(payload) else {
            return Ok(());
        };
        return payload.push(owner, PresentationRow::new(
            key, Disclosure::Known(Some(SafeDisplayValue::integer(default))),
            Disclosure::Known(SafeDisplayValue::integer(effective)),
            Disclosure::Known(ApplyTiming::Immediate), Disclosure::Known(source),
        ));
    }
    if key != PRESENTATION_KEY {
        return Ok(());
    }
    if payload.is_default_only() {
        if payload
            .evaluation(owner, &key, &EMPTY_CONFIG_FACT)?
            .is_none()
        {
            return Ok(());
        }
        return payload.push(
            owner,
            PresentationRow::default_only(key, Some(empty_providers())),
        );
    }
    let projected = {
        let Some(members) = payload.selected_members(owner, &key)? else {
            return Ok(());
        };
        match project_providers(members) {
            Some(value) => value,
            None => return Ok(()),
        }
    };
    let Disclosure::Known(source) = complete_source_flags(payload) else {
        return Ok(());
    };
    payload.push(
        owner,
        PresentationRow::new(
            key,
            Disclosure::Known(Some(empty_providers())),
            Disclosure::Known(projected),
            Disclosure::Known(APPLY_TIMING),
            Disclosure::Known(source),
        ),
    )
}

fn complete_source_flags(payload: &ConfigPresentationPayload) -> Disclosure<SourceFlags> {
    let mut combined = SourceFlags::default();
    for field in payload.request().metadata.field_closure() {
        let Disclosure::Known(source) = payload.evidence().source(field) else {
            return Disclosure::Withheld;
        };
        combined.built_in_default |= source.built_in_default;
        combined.preset_default |= source.preset_default;
        combined.file |= source.file;
        combined.preset_override |= source.preset_override;
        combined.environment_override |= source.environment_override;
        combined.extension_override |= source.extension_override;
        combined.temporary_overlay |= source.temporary_overlay;
        combined.session_override |= source.session_override;
        combined.agent_override |= source.agent_override;
    }
    Disclosure::Known(combined)
}

fn empty_providers() -> SafeDisplayValue {
    SafeDisplayValue::inline_table(Vec::new())
}

fn project_providers(value: MemberValue<'_>) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent => Some(empty_providers()),
        MemberValue::Map(mut entries) => {
            entries.sort_by(|left, right| left.0.cmp(right.0));
            let mut projected = Vec::with_capacity(entries.len());
            for (id, entry) in entries {
                if id.trim().is_empty() {
                    return None;
                }
                projected.push((id.to_string(), project_provider(entry)?));
            }
            Some(SafeDisplayValue::inline_table(projected))
        }
        _ => None,
    }
}

fn project_provider(value: MemberValue<'_>) -> Option<SafeDisplayValue> {
    let MemberValue::Fields(fields) = value else {
        return None;
    };
    let kind = match selected_field(&fields, "kind")? {
        MemberValue::Scalar(MemberScalar::String(kind)) => *kind,
        _ => return None,
    };
    let descriptor = crate::provider_kind_descriptor(kind)?;
    if !descriptor.enabled() {
        return None;
    }
    let chat_protocol = project_chat_protocol(
        selected_field(&fields, "chat_protocol")?,
        descriptor,
    )?;
    let thinking_source =
        project_thinking_source(selected_field(&fields, "thinking_source")?, kind)?;
    let auto_discover =
        project_optional_bool(selected_field(&fields, "auto_discover")?)?;
    let default_timeout_ms =
        project_timeout(selected_field(&fields, "default_timeout_ms")?)?;
    let default_max_retries =
        project_max_retries(selected_field(&fields, "default_max_retries")?)?;
    let explicit_writes =
        project_explicit_writes(selected_field(&fields, "prompt_cache")?)?;
    let models = project_models(selected_field(&fields, "models")?)?;
    Some(SafeDisplayValue::inline_table(vec![
        ("kind".to_string(), SafeDisplayValue::string(kind)),
        ("chat_protocol".to_string(), chat_protocol),
        ("thinking_source".to_string(), thinking_source),
        ("auto_discover".to_string(), auto_discover),
        ("default_timeout_ms".to_string(), default_timeout_ms),
        ("default_max_retries".to_string(), default_max_retries),
        (
            "prompt_cache".to_string(),
            SafeDisplayValue::inline_table(vec![(
                "explicit_writes".to_string(),
                explicit_writes,
            )]),
        ),
        ("models".to_string(), models),
    ]))
}

fn selected_field<'s, 'a>(
    fields: &'s [(&'static str, MemberValue<'a>)],
    name: &str,
) -> Option<&'s MemberValue<'a>> {
    fields
        .iter()
        .find(|(field_name, _)| *field_name == name)
        .map(|(_, value)| value)
}

fn project_chat_protocol(
    value: &MemberValue<'_>,
    descriptor: &crate::ProviderKindDescriptor,
) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent | MemberValue::Null => Some(SafeDisplayValue::absent()),
        MemberValue::Scalar(MemberScalar::String(protocol))
            if descriptor.supports_chat_protocol()
                && descriptor.supports_chat_protocol_value(*protocol) =>
        {
            Some(SafeDisplayValue::string(*protocol))
        }
        _ => None,
    }
}

fn project_thinking_source(
    value: &MemberValue<'_>,
    kind: &str,
) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent | MemberValue::Null => Some(SafeDisplayValue::string("live_first")),
        MemberValue::Scalar(MemberScalar::String(source))
            if kind == "openai" && matches!(*source, "live_first" | "prefer_summary") =>
        {
            Some(SafeDisplayValue::string(*source))
        }
        _ => None,
    }
}

fn project_optional_bool(value: &MemberValue<'_>) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent | MemberValue::Null => Some(SafeDisplayValue::absent()),
        MemberValue::Scalar(MemberScalar::Boolean(value)) => {
            Some(SafeDisplayValue::boolean(*value))
        }
        _ => None,
    }
}

fn project_timeout(value: &MemberValue<'_>) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent | MemberValue::Null => Some(SafeDisplayValue::absent()),
        MemberValue::Scalar(MemberScalar::Unsigned(value)) if *value > 0 => {
            Some(SafeDisplayValue::integer(*value))
        }
        MemberValue::Scalar(MemberScalar::Integer(value)) if *value > 0 => {
            Some(SafeDisplayValue::integer(*value as u64))
        }
        MemberValue::Scalar(MemberScalar::String(raw)) => {
            let resolved = DurationResolver::new(DurationUnit::Milliseconds)
                .resolve(&Value::String((*raw).to_string()), DEFAULT_TIMEOUT_FIELD)
                .ok()?;
            if resolved == 0 {
                return None;
            }
            Some(SafeDisplayValue::integer(resolved))
        }
        _ => None,
    }
}

fn project_max_retries(value: &MemberValue<'_>) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent | MemberValue::Null => Some(SafeDisplayValue::absent()),
        MemberValue::Scalar(MemberScalar::Unsigned(value)) if *value <= u64::from(u32::MAX) => {
            Some(SafeDisplayValue::integer(*value))
        }
        MemberValue::Scalar(MemberScalar::Integer(value))
            if *value >= 0 && *value <= i64::from(u32::MAX) =>
        {
            Some(SafeDisplayValue::integer(*value as u64))
        }
        _ => None,
    }
}

fn project_explicit_writes(value: &MemberValue<'_>) -> Option<SafeDisplayValue> {
    let enabled = match value {
        MemberValue::Absent | MemberValue::Null => false,
        MemberValue::Fields(fields) => {
            match selected_field(fields.as_slice(), "explicit_writes")? {
                MemberValue::Absent | MemberValue::Null => false,
                MemberValue::Scalar(MemberScalar::Boolean(value)) => *value,
                _ => return None,
            }
        }
        _ => return None,
    };
    Some(SafeDisplayValue::boolean(enabled))
}

fn project_models(value: &MemberValue<'_>) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent => Some(SafeDisplayValue::array(Vec::new())),
        MemberValue::Array(items) => {
            let mut ids = HashSet::with_capacity(items.len());
            let mut models = Vec::with_capacity(items.len());
            for item in items.iter() {
                let MemberValue::Fields(fields) = item else {
                    return None;
                };
                let fields = fields.as_slice();
                let id = match selected_field(fields, "id")? {
                    MemberValue::Scalar(MemberScalar::String(id)) if valid_model_id(*id) => *id,
                    _ => return None,
                };
                if !ids.insert(id) {
                    return None;
                }
                models.push(project_model(item)?);
            }
            Some(SafeDisplayValue::array(models))
        }
        _ => None,
    }
}

fn valid_model_id(id: &str) -> bool {
    !id.is_empty() && !id.chars().any(char::is_control)
}

fn project_model(value: &MemberValue<'_>) -> Option<SafeDisplayValue> {
    let MemberValue::Fields(fields) = value else {
        return None;
    };
    let fields = fields.as_slice();
    let id = match selected_field(fields, "id")? {
        MemberValue::Scalar(MemberScalar::String(id)) if valid_model_id(*id) => {
            SafeDisplayValue::string(*id)
        }
        _ => return None,
    };
    Some(SafeDisplayValue::inline_table(vec![
        ("id".to_string(), id),
        (
            "display_name".to_string(),
            project_model_display_name(selected_field(fields, "display_name")?)?,
        ),
        (
            "context_window".to_string(),
            project_optional_positive_count(selected_field(fields, "context_window")?, "context_window")?,
        ),
        (
            "max_output_tokens".to_string(),
            project_optional_positive_count(selected_field(fields, "max_output_tokens")?, "max_output_tokens")?,
        ),
        (
            "thinking_levels".to_string(),
            project_thinking_levels(selected_field(fields, "thinking_levels")?)?,
        ),
        (
            "vision".to_string(),
            project_optional_bool(selected_field(fields, "vision")?)?,
        ),
        (
            "tool_calling".to_string(),
            project_optional_bool(selected_field(fields, "tool_calling")?)?,
        ),
    ]))
}

fn project_model_display_name(value: &MemberValue<'_>) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent | MemberValue::Null => Some(SafeDisplayValue::absent()),
        MemberValue::Scalar(MemberScalar::String(name))
            if !name.chars().any(char::is_control) =>
        {
            Some(SafeDisplayValue::string(*name))
        }
        _ => None,
    }
}

fn project_optional_positive_count(value: &MemberValue<'_>, field: &'static str) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent | MemberValue::Null => Some(SafeDisplayValue::absent()),
        MemberValue::Scalar(MemberScalar::Unsigned(value)) if *value > 0 => {
            Some(SafeDisplayValue::integer(*value))
        }
        MemberValue::Scalar(MemberScalar::Integer(value)) if *value > 0 => {
            Some(SafeDisplayValue::integer(*value as u64))
        }
        MemberValue::Scalar(MemberScalar::String(raw)) => {
            let resolved = CountResolver::new()
                .resolve(&Value::String((*raw).to_string()), field)
                .ok()?;
            (resolved > 0).then(|| SafeDisplayValue::integer(resolved))
        }
        _ => None,
    }
}

fn project_thinking_levels(value: &MemberValue<'_>) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent | MemberValue::Null => Some(SafeDisplayValue::absent()),
        MemberValue::Array(levels) => {
            let mut projected = Vec::with_capacity(levels.len());
            for level in levels {
                let MemberValue::Scalar(MemberScalar::String(level)) = level else {
                    return None;
                };
                if rcode_protocol::ThinkingLevel::parse(*level).is_none() {
                    return None;
                }
                projected.push(SafeDisplayValue::string(*level));
            }
            Some(SafeDisplayValue::array(projected))
        }
        _ => None,
    }
}




#[cfg(test)]
mod syntax_tests {
    use super::*;

    // Spec: LLM-API-02, LLM-ACC-04, CQC-API-02
    #[test]
    fn provider_syntax_is_public_and_verified() {
        let scope = Scope::new_root(ConfigDocument::new());
        let (registry, _) = register(&scope).unwrap();
        let graph = registry.verify().unwrap();
        let syntax = graph.presentation_metadata_iter()
            .find(|metadata| *metadata.key() == PRESENTATION_KEY).unwrap().syntax().unwrap();
        let InputSyntax::Map(map) = syntax else { panic!("expected map") };
        assert_eq!(map.key_completion, MapKeyCompletion::ConfiguredIds);
        let InputSyntax::Object(provider) = map.value else { panic!("expected provider object") };
        let names: Vec<_> = provider.fields.iter().map(|field| field.name).collect();
        assert_eq!(names, ["kind", "chat_protocol", "thinking_source", "auto_discover", "default_timeout_ms", "default_max_retries", "prompt_cache", "models"]);
        let InputSyntax::Object(cache) = provider.fields.iter().find(|field| field.name == "prompt_cache").unwrap().syntax else { panic!("expected cache object") };
        assert_eq!(cache.fields.len(), 1);
        assert_eq!(cache.fields[0].name, "explicit_writes");
        let InputSyntax::Array(models) = provider.fields.iter().find(|field| field.name == "models").unwrap().syntax else { panic!("expected models array") };
        let InputSyntax::Object(model) = models.items else { panic!("expected model object") };
        assert!(model.fields.iter().any(|field| field.name == "id" && field.required));
        assert_eq!(model.unknown_fields, UnknownFields::Reject);
        assert_eq!(graph.presentation_metadata_iter().find(|metadata| *metadata.key() == USAGE_PRESENTATION).unwrap().syntax(), Some(USAGE_SYNTAX));

        let metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| *metadata.key() == PRESENTATION_KEY)
            .expect("providers presentation metadata");
        let guide = metadata.guide().expect("providers usage guide");
        assert!(!guide.trim().is_empty());
        assert!(guide.chars().count() <= 8_000);
        assert!(guide.chars().all(|character| !character.is_control() || character == '\n' || character == '\t'));
        for hidden in [
            "base_url",
            "api_key",
            "api_key_env",
            "native_context_scope",
            "extra_headers",
        ] {
            assert!(!guide.contains(hidden), "guide must not expose hidden member {hidden}");
        }
        assert!(metadata.guide_sources().is_empty());
        assert!(guide.contains("/model"));
        assert!(guide.contains("/usage"));
        let enabled: Vec<_> = crate::provider_kind_descriptors()
            .iter()
            .filter(|descriptor| descriptor.enabled())
            .collect();
        if enabled.is_empty() {
            assert!(guide.contains("No adapter kinds are enabled in this build"));
        } else {
            assert!(guide.contains("```toml"));
            let section = guide
                .split_once("Adapter kinds enabled in this build:\n")
                .expect("enabled kind section")
                .1
                .split_once("\n\n")
                .expect("enabled kind section end")
                .0;
            let listed: Vec<&str> = section
                .lines()
                .map(|line| {
                    line.strip_prefix("- `")
                        .expect("kind bullet")
                        .split_once('`')
                        .expect("kind bullet closes")
                        .0
                })
                .collect();
            let expected: Vec<&str> = enabled.iter().map(|descriptor| descriptor.kind()).collect();
            assert_eq!(listed, expected);
            for descriptor in &enabled {
                let line = section
                    .lines()
                    .find(|line| line.starts_with(&format!("- `{}`", descriptor.kind())))
                    .expect("enabled descriptor line");
                assert!(line.contains(&format!("Cargo feature `{}`", descriptor.feature())));
                for protocol in descriptor.chat_protocols() {
                    assert!(line.contains(&format!("`{protocol}`")));
                }
                assert_eq!(
                    line.contains("supports `thinking_source`"),
                    descriptor.supports_thinking_source()
                );
            }
        }
    }
}
