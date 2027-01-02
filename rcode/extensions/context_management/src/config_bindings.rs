//! Owner-local configuration validation and presentation (CTX-API-04, CQC-API-01..02).
use std::sync::{Arc, LazyLock};
use rcode_config_contract::{ApplyTiming, ArraySyntax, BindingRegistry, Candidate, ConfigPresentationPayload, DeclaredInputs, Disclosure, DisclosurePolicy, FactDeclaration, FactId, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, FieldScope, FloatSyntax, InputDeclaration, InputSyntax, IntegerSyntax, OneOfSyntax, OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity, PresentationBatch, PresentationDeclaration, PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent, SectionNull, UnknownFields, ValueCompletion, CONFIG_CONTRACT_PRESENTATION};
use rcode_core::{ConfigDiagnostic, ConfigDocument, ConfigResolutionContext, CoreError, CoreResult, HookOutcome, Scope, HOOK_CONFIG_VALIDATE};
use crate::config::{self, ContextConfig};
use crate::planner;

const ENABLE_HISTORY_FIELD: FieldKey = FieldKey::new("enable_history");
const TRIGGERS_FIELD: FieldKey = FieldKey::new("triggers");
const STRATEGY_ORDER_FIELD: FieldKey = FieldKey::new("strategy_order");
const THRESHOLD_FIELD: FieldKey = FieldKey::new("threshold");
const THRESHOLD_TOKENS_FIELD: FieldKey = FieldKey::new("threshold_tokens");
const OUTPUT_RESERVE_RATIO_FIELD: FieldKey = FieldKey::new("output_reserve_ratio");
const RECOVERY_TARGET_RATIO_FIELD: FieldKey = FieldKey::new("recovery_target_ratio");
const SUMMARY_TARGET_FIELD: FieldKey = FieldKey::new("summary_target");

const ENABLE_HISTORY_PATH: FieldPath = FieldPath::new(&["context_management", "enable_history"]);
const TRIGGERS_PATH: FieldPath = FieldPath::new(&["context_management", "triggers"]);
const STRATEGY_ORDER_PATH: FieldPath = FieldPath::new(&["context_management", "strategy_order"]);
const THRESHOLD_PATH: FieldPath = FieldPath::new(&["context_management", "threshold"]);
const THRESHOLD_TOKENS_PATH: FieldPath = FieldPath::new(&["context_management", "threshold_tokens"]);
const OUTPUT_RESERVE_RATIO_PATH: FieldPath = FieldPath::new(&["context_management", "output_reserve_ratio"]);
const RECOVERY_TARGET_RATIO_PATH: FieldPath = FieldPath::new(&["context_management", "recovery_target_ratio"]);
const SUMMARY_TARGET_PATH: FieldPath = FieldPath::new(&["context_management", "summary_target"]);

const ENABLE_HISTORY_DEFAULT: FactKey<bool> = FactKey::new("context_management.enable_history.default");
const ENABLE_HISTORY: FactKey<bool> = FactKey::new("context_management.enable_history.final");
const TRIGGERS_DEFAULT: FactKey<Vec<String>> = FactKey::new("context_management.triggers.default");
const TRIGGERS: FactKey<Vec<String>> = FactKey::new("context_management.triggers.final");
const STRATEGY_ORDER_DEFAULT: FactKey<Vec<String>> = FactKey::new("context_management.strategy_order.default");
const STRATEGY_ORDER: FactKey<Vec<String>> = FactKey::new("context_management.strategy_order.final");
const THRESHOLD_DEFAULT: FactKey<f64> = FactKey::new("context_management.threshold.default");
const THRESHOLD: FactKey<f64> = FactKey::new("context_management.threshold.final");
const THRESHOLD_TOKENS: FactKey<Option<u64>> = FactKey::new("context_management.threshold_tokens.final");
const OUTPUT_RESERVE_RATIO_DEFAULT: FactKey<f64> = FactKey::new("context_management.output_reserve_ratio.default");
const OUTPUT_RESERVE_RATIO: FactKey<f64> = FactKey::new("context_management.output_reserve_ratio.final");
const RECOVERY_TARGET_RATIO_DEFAULT: FactKey<f64> = FactKey::new("context_management.recovery_target_ratio.default");
const RECOVERY_TARGET_RATIO: FactKey<f64> = FactKey::new("context_management.recovery_target_ratio.final");
const SUMMARY_TARGET: FactKey<Option<String>> = FactKey::new("context_management.summary_target.final");

const ENABLE_HISTORY_PRESENTATION: PresentationKey = PresentationKey::new("context_management.enable_history", ENABLE_HISTORY_PATH);
const TRIGGERS_PRESENTATION: PresentationKey = PresentationKey::new("context_management.triggers", TRIGGERS_PATH);
const STRATEGY_ORDER_PRESENTATION: PresentationKey = PresentationKey::new("context_management.strategy_order", STRATEGY_ORDER_PATH);
const THRESHOLD_PRESENTATION: PresentationKey = PresentationKey::new("context_management.threshold", THRESHOLD_PATH);
const THRESHOLD_TOKENS_PRESENTATION: PresentationKey = PresentationKey::new("context_management.threshold_tokens", THRESHOLD_TOKENS_PATH);
const OUTPUT_RESERVE_RATIO_PRESENTATION: PresentationKey = PresentationKey::new("context_management.output_reserve_ratio", OUTPUT_RESERVE_RATIO_PATH);
const RECOVERY_TARGET_RATIO_PRESENTATION: PresentationKey = PresentationKey::new("context_management.recovery_target_ratio", RECOVERY_TARGET_RATIO_PATH);
const SUMMARY_TARGET_PRESENTATION: PresentationKey = PresentationKey::new("context_management.summary_target", SUMMARY_TARGET_PATH);

const RATIO: InputSyntax = InputSyntax::Float(&FloatSyntax { min: Some("0.0"), max: Some("1.0"), finite: true, rule: Some("strictly between zero and one") });
const TRIGGERS_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::Enum(&["usage_threshold", "context_overflow"]),
    min_items: None,
    max_items: None,
    unique: true,
    rule: Some("an empty list disables all automatic compaction including overflow recovery; manual compaction remains available"),
});
const STRATEGY_ORDER_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::SuggestedString {
        rule: "lowercase strategy name",
        completion: ValueCompletion::CompactionStrategies,
    },
    min_items: Some(1),
    max_items: None,
    unique: false,
    rule: None,
});
const THRESHOLD_TOKENS_SYNTAX: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &[
        InputSyntax::Integer(&IntegerSyntax { min: Some(1), max: None, rule: None }),
        InputSyntax::ConstrainedString("strict base-1000 count string in k, m, g or t (decimals allowed); converted count must be positive"),
    ],
    rule: Some("takes precedence over threshold ratio when set"),
});
const SUMMARY_TARGET_SYNTAX: InputSyntax = InputSyntax::SuggestedString {
    rule: "complete physical model target or @preset",
    completion: ValueCompletion::ModelSpecs,
};

const ENABLE_HISTORY_GUIDE: &str = "Enable scoped context history reads. Disabling history does not change stored history or compaction.";

const TRIGGERS_GUIDE: &str = r#"# Automatic context triggers

`triggers` is a unique subset of `usage_threshold` and `context_overflow`. An empty list disables all automatic compaction, including usage-threshold triggering and overflow recovery; manual `/compact` operations remain available. Omit the key to use both built-in triggers.

- `usage_threshold` compares the latest accepted real root model observation for the current physical target against either `threshold_tokens` (when set and positive) or the ratio calculation using `threshold`, `output_reserve_ratio`, and the current effective window. Input and output counts must both be known; cached input is counted once. Missing usage disables this trigger; an unknown current effective window disables only the ratio form when `threshold_tokens` is absent, never manual operations or `context_overflow`.
- `context_overflow` reacts to any provider-reported context-too-long outcome, including synchronous errors and mid-stream or progress failures, independently of measured usage and window. It runs before ordinary retry or failover and allows at most one compaction and one retry per logical call; later overflow is terminal. Disabled or inapplicable overflow recovery returns `None` without committing and leaves ordinary bounded routing intact (`PROTO-API-05`).

The triggers are independent: keeping only one disables the other. Setting `triggers = []` disables both automatic triggers, including overflow recovery, while manual `/compact` operations remain available regardless.

Source and timing: `NextUse`; the effective list comes from the latest accepted configuration for each policy evaluation. Trigger decisions use only accepted measurements, never local estimates or child or sibling usage.

Illustrative synthetic example (not a default):
```toml
[context_management]
triggers = ["usage_threshold"]
```
"#;

static STRATEGY_ORDER_GUIDE: LazyLock<String> = LazyLock::new(build_strategy_order_guide);

fn build_strategy_order_guide() -> String {
    let declarations = planner::strategy_declarations();
    let registered = declarations
        .iter()
        .map(|declaration| format!("- `{}`: {}", declaration.name, declaration.guide))
        .collect::<Vec<_>>()
        .join("\n");
    let example = declarations
        .iter()
        .rev()
        .map(|declaration| format!("\"{}\"", declaration.name))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        r#"# Compaction strategy order

`strategy_order` is a non-empty ordered list of lowercase strategy names matching `[a-z0-9_]+`. The automatic chain tries strategies in this order. A strategy that is unavailable, inapplicable, or fails records a reason and advances to the next entry without publishing a partial result.

Names are validated syntactically and need not be registered in the current build or route; an unavailable name is skipped during automatic compaction. An explicit `/compact strategy <name>` for an unknown or unavailable strategy fails without mutating context. Strategies registered in the current build:

{registered}

Source and timing: `NextUse`; the effective chain is read for each policy evaluation. Reloads affect later automatic and manual operations, not an already committed projection.

Illustrative synthetic example (not a default):
```toml
[context_management]
strategy_order = [{example}]
```
"#
    )
}

const THRESHOLD_GUIDE: &str = r#"# Context threshold ratio

`threshold` is a finite ratio strictly between `0` and `1`. It applies only to the `usage_threshold` trigger and only when `threshold_tokens` is absent. Observed usage is input plus output tokens from the latest accepted real root model request (cached input counted once, not twice), and must match the current physical target with both counts known.

For the ratio form, only the current effective window is used: the available input budget is that current effective route window multiplied by `1 - output_reserve_ratio` and floored. `usage_threshold` fires when observed usage is at or above that input budget multiplied by `threshold`. If the current effective window is unknown, the ratio form cannot fire; manual operations and `context_overflow` are unaffected.

A set `threshold_tokens` replaces this ratio comparison entirely (not an OR or minimum): it can fire earlier or later than the ratio and works even when the current effective window is unknown, but still requires `usage_threshold` in `triggers` and measured matching usage. `recovery_target_ratio` must always be strictly below `threshold`, including when `threshold_tokens` is set.

Source and timing: `NextUse`. Triggering uses only accepted provider measurements, never local estimates or a projected request size.

Illustrative synthetic example (not a default):
```toml
[context_management]
triggers = ["usage_threshold", "context_overflow"]
threshold = 0.82
output_reserve_ratio = 0.10
recovery_target_ratio = 0.55
```
"#;

const THRESHOLD_TOKENS_GUIDE: &str = r#"# Fixed token threshold

`threshold_tokens` is an optional positive token count. It accepts a positive JSON integer or a strict base-1000 count string: ASCII digits with at most one decimal point followed by a case-insensitive `k`, `m`, `g`, or `t` unit. The resolved value must be an exact positive integer; zero, negatives, bare numeric strings, fractions that do not resolve exactly, overflow, and unknown units are rejected. Omitting the key or setting `null` leaves no fixed threshold and uses `threshold`.

When present, `threshold_tokens` replaces the ratio calculation completely for `usage_threshold`: it triggers when measured input plus output for the current matching physical target is at or above the fixed count. It takes precedence whether it is lower or higher than the ratio result and works even when the current effective route window is unknown. It does not by itself enable the trigger: `usage_threshold` must remain in `triggers`, and measured matching usage is still required. It does not change `/context` or the registered context status key window display.

Source and timing: `NextUse`; the effective threshold is read for each policy evaluation. The absent state is distinct from a configured value and is reported as absent, not as a default number.

Illustrative synthetic example (not a default):
```toml
[context_management]
triggers = ["usage_threshold"]
threshold_tokens = "120k"
```
"#;

const OUTPUT_RESERVE_RATIO_GUIDE: &str = r#"# Output reserve ratio

`output_reserve_ratio` is a finite ratio strictly between `0` and `1`. It reserves a fraction of the current effective total context window for model output when computing the ratio-based usage trigger: the available input budget is the current effective window multiplied by `1 - output_reserve_ratio`, floored.

It is not an output-token cap and does not by itself trigger compaction. It reduces the budget compared by `threshold`; when `threshold_tokens` is set, the fixed count replaces ratio triggering and the reserve does not affect that comparison, but the ratio remains validated. If the current effective window is unknown, ratio triggering cannot fire (manual operations and `context_overflow` still work).

Source and timing: `NextUse`; read from the effective configuration for each policy evaluation.

Illustrative synthetic example (not a default):
```toml
[context_management]
threshold = 0.82
output_reserve_ratio = 0.12
recovery_target_ratio = 0.55
```
"#;

const RECOVERY_TARGET_RATIO_GUIDE: &str = r#"# Recovery target ratio

`recovery_target_ratio` is a finite ratio strictly between `0` and `1` and must be strictly below `threshold`; candidate validation rejects values at or above `threshold` even when `threshold_tokens` is set.

The target governs subsequent observed usage after a compaction or recovery, not an estimate of a projected request's size, and it does not promise that a summary will fit. It is not a trigger by itself; triggering uses `triggers`, `threshold` or `threshold_tokens`, and usage or overflow observations. Its known current input budget uses only the current effective window, never a prior observation's window.

With `usage_threshold` enabled, a successful automatic compaction arms a single evaluation of the next accepted root observation. On the same physical target with a known current input budget, measured usage strictly above the recovery target (that input budget multiplied by `recovery_target_ratio`) and newly eligible confirmed history permit one additional compaction on the next dispatch. Coalesce overlapping triggers; do not rearm from this supplemental action, reuse a consumed measurement, or carry feedback across a target change, invalidated projection or fork. This never extends the logical-call overflow budget.

Source and timing: `NextUse`; the effective target is read for each recovery policy evaluation and applies to later observations.

Illustrative synthetic example (not a default):
```toml
[context_management]
threshold = 0.82
threshold_tokens = "120k"
recovery_target_ratio = 0.55
```
"#;

const SUMMARY_TARGET_GUIDE: &str = r#"# Summary model target

`summary_target` optionally selects the model for incremental-summary side calls. When omitted or `null`, the current physical model target is used.

A configured value is either a complete physical target (`provider/model:level`, with the colon and thinking-level suffix required) or `@preset`. `@preset` resolves through the runtime bridge against the session's captured model presets into a non-empty ordered list of physical candidates; the side call tries those candidates in order. An explicit target that cannot be resolved fails the summary operation and never silently falls back to the current target. Omission or `null` is the only way to select the current target.

Source and timing: `NextUse`; the value is read for each summary operation. Preset definitions come from session-captured configuration, so a later change to global presets does not retarget an existing session's captured aliases. The absent state is distinct from a configured value and is reported as absent, not as a synthetic target.

Authorized discovery: preset aliases and complete physical targets are live or session-captured data and are neither listed here nor validated against the current catalog. Discover preset aliases through the existing authorized configuration inspection surface for the session's captured `agent_runtime.model_presets` (for example `/config show agent_runtime.model_presets` when that command is registered), and discover complete physical targets through the existing authorized model catalog path (for example `/model ls` when available). This guide contains no current role, model, provider, or preset identifiers.

Illustrative synthetic example (not a default):
```toml
[context_management]
summary_target = "@example_summary"
```
Or a physical target: `summary_target = "provider_a/model_a:default"`.
"#;

pub(crate) fn register(scope: &Scope) -> CoreResult<()> {
    let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
    let owner = registry.register_owner(owner_declaration());
    register_facts(&owner)?;
    register_presentations(&owner)?;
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

fn owner_declaration() -> OwnerDeclaration {
    OwnerDeclaration::new(
        "context_management",
        "context_management",
        "context_management.validate",
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Reject,
        vec![
            defaulted_field_declaration(ENABLE_HISTORY_FIELD, ENABLE_HISTORY_PATH, ENABLE_HISTORY.id(), ENABLE_HISTORY_DEFAULT.id()),
            defaulted_field_declaration(TRIGGERS_FIELD, TRIGGERS_PATH, TRIGGERS.id(), TRIGGERS_DEFAULT.id()),
            defaulted_field_declaration(STRATEGY_ORDER_FIELD, STRATEGY_ORDER_PATH, STRATEGY_ORDER.id(), STRATEGY_ORDER_DEFAULT.id()),
            defaulted_field_declaration(THRESHOLD_FIELD, THRESHOLD_PATH, THRESHOLD.id(), THRESHOLD_DEFAULT.id()),
            FieldDeclaration::new(
                THRESHOLD_TOKENS_FIELD,
                THRESHOLD_TOKENS_PATH,
                THRESHOLD_TOKENS.id(),
                None,
                FieldAbsent::Optional,
                FieldNull::ExplicitNone,
                ApplyTiming::NextUse,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )
            .with_scope(FieldScope::Workspace),
            defaulted_field_declaration(OUTPUT_RESERVE_RATIO_FIELD, OUTPUT_RESERVE_RATIO_PATH, OUTPUT_RESERVE_RATIO.id(), OUTPUT_RESERVE_RATIO_DEFAULT.id()),
            defaulted_field_declaration(RECOVERY_TARGET_RATIO_FIELD, RECOVERY_TARGET_RATIO_PATH, RECOVERY_TARGET_RATIO.id(), RECOVERY_TARGET_RATIO_DEFAULT.id()),
            FieldDeclaration::new(
                SUMMARY_TARGET_FIELD,
                SUMMARY_TARGET_PATH,
                SUMMARY_TARGET.id(),
                None,
                FieldAbsent::Optional,
                FieldNull::ExplicitNone,
                ApplyTiming::NextUse,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )
            .with_scope(FieldScope::Workspace),
        ],
    )
}

fn defaulted_field_declaration(key: FieldKey, path: FieldPath, final_value: FactId, default_value: FactId) -> FieldDeclaration {
    FieldDeclaration::new(
        key,
        path,
        final_value,
        Some(default_value),
        FieldAbsent::DefaultFact,
        FieldNull::Reject,
        ApplyTiming::NextUse,
        None,
        DisclosurePolicy::OwnerSafeProjection,
        PersistenceSensitivity::Ordinary,
    )
    .with_scope(FieldScope::Workspace)
}

fn register_facts(owner: &OwnerRegistration) -> CoreResult<()> {
    let context = || ConfigResolutionContext::new(None);
    owner.register_fact(FactDeclaration::new(ENABLE_HISTORY_DEFAULT, context(), [], [], |_, _| Ok(ContextConfig::default().enable_history)))?;
    owner.register_fact(FactDeclaration::new(ENABLE_HISTORY, context(), [ENABLE_HISTORY_FIELD], [InputDeclaration::required(ENABLE_HISTORY_DEFAULT)], |candidate, inputs| {
        defaulted_field(candidate, &ENABLE_HISTORY_FIELD, &ENABLE_HISTORY_DEFAULT, inputs, config::parse_enable_history_field)
    }))?;
    owner.register_fact(FactDeclaration::new(TRIGGERS_DEFAULT, context(), [], [], |_, _| Ok(ContextConfig::default().triggers)))?;
    owner.register_fact(FactDeclaration::new(TRIGGERS, context(), [TRIGGERS_FIELD], [InputDeclaration::required(TRIGGERS_DEFAULT)], |candidate, inputs| {
        defaulted_field(candidate, &TRIGGERS_FIELD, &TRIGGERS_DEFAULT, inputs, config::parse_triggers_field)
    }))?;
    owner.register_fact(FactDeclaration::new(STRATEGY_ORDER_DEFAULT, context(), [], [], |_, _| Ok(ContextConfig::default().strategy_order)))?;
    owner.register_fact(FactDeclaration::new(STRATEGY_ORDER, context(), [STRATEGY_ORDER_FIELD], [InputDeclaration::required(STRATEGY_ORDER_DEFAULT)], |candidate, inputs| {
        defaulted_field(candidate, &STRATEGY_ORDER_FIELD, &STRATEGY_ORDER_DEFAULT, inputs, config::parse_strategy_order_field)
    }))?;
    owner.register_fact(FactDeclaration::new(THRESHOLD_DEFAULT, context(), [], [], |_, _| Ok(ContextConfig::default().threshold)))?;
    owner.register_fact(FactDeclaration::new(THRESHOLD, context(), [THRESHOLD_FIELD], [InputDeclaration::required(THRESHOLD_DEFAULT)], |candidate, inputs| {
        defaulted_field(candidate, &THRESHOLD_FIELD, &THRESHOLD_DEFAULT, inputs, |raw| config::parse_ratio_field("threshold", raw))
    }))?;
    owner.register_fact(FactDeclaration::new(THRESHOLD_TOKENS, context(), [THRESHOLD_TOKENS_FIELD], [], |candidate, _| {
        optional_field(candidate, &THRESHOLD_TOKENS_FIELD, config::parse_threshold_tokens_field)
    }))?;
    owner.register_fact(FactDeclaration::new(OUTPUT_RESERVE_RATIO_DEFAULT, context(), [], [], |_, _| Ok(ContextConfig::default().output_reserve_ratio)))?;
    owner.register_fact(FactDeclaration::new(OUTPUT_RESERVE_RATIO, context(), [OUTPUT_RESERVE_RATIO_FIELD], [InputDeclaration::required(OUTPUT_RESERVE_RATIO_DEFAULT)], |candidate, inputs| {
        defaulted_field(candidate, &OUTPUT_RESERVE_RATIO_FIELD, &OUTPUT_RESERVE_RATIO_DEFAULT, inputs, |raw| config::parse_ratio_field("output_reserve_ratio", raw))
    }))?;
    owner.register_fact(FactDeclaration::new(RECOVERY_TARGET_RATIO_DEFAULT, context(), [], [], |_, _| Ok(ContextConfig::default().recovery_target_ratio)))?;
    owner.register_fact(FactDeclaration::new(RECOVERY_TARGET_RATIO, context(), [RECOVERY_TARGET_RATIO_FIELD], [InputDeclaration::required(RECOVERY_TARGET_RATIO_DEFAULT)], |candidate, inputs| {
        defaulted_field(candidate, &RECOVERY_TARGET_RATIO_FIELD, &RECOVERY_TARGET_RATIO_DEFAULT, inputs, |raw| config::parse_ratio_field("recovery_target_ratio", raw))
    }))?;
    owner.register_fact(FactDeclaration::new(SUMMARY_TARGET, context(), [SUMMARY_TARGET_FIELD], [], |candidate, _| {
        optional_field(candidate, &SUMMARY_TARGET_FIELD, config::parse_summary_target_field)
    }))?;
    Ok(())
}

fn register_presentations(owner: &OwnerRegistration) -> CoreResult<()> {
    owner.register_presentation(PresentationDeclaration::new(
        ENABLE_HISTORY_PRESENTATION,
        "enable scoped context history reads",
        [ENABLE_HISTORY.id(), ENABLE_HISTORY_DEFAULT.id()],
        [ENABLE_HISTORY_FIELD],
    ).with_syntax(InputSyntax::Bool).with_guide(ENABLE_HISTORY_GUIDE))?;
    owner.register_presentation(PresentationDeclaration::new(
        TRIGGERS_PRESENTATION,
        "choose which automatic context management triggers are enabled",
        [TRIGGERS.id(), TRIGGERS_DEFAULT.id()],
        [TRIGGERS_FIELD],
    ).with_syntax(TRIGGERS_SYNTAX).with_guide(TRIGGERS_GUIDE))?;
    owner.register_presentation(PresentationDeclaration::new(
        STRATEGY_ORDER_PRESENTATION,
        "set the ordered context compaction strategy chain",
        [STRATEGY_ORDER.id(), STRATEGY_ORDER_DEFAULT.id()],
        [STRATEGY_ORDER_FIELD],
    ).with_syntax(STRATEGY_ORDER_SYNTAX).with_guide(STRATEGY_ORDER_GUIDE.as_str()))?;
    owner.register_presentation(PresentationDeclaration::new(
        THRESHOLD_PRESENTATION,
        "set the context usage ratio that triggers compaction",
        [THRESHOLD.id(), THRESHOLD_DEFAULT.id()],
        [THRESHOLD_FIELD],
    ).with_syntax(RATIO).with_guide(THRESHOLD_GUIDE))?;
    owner.register_presentation(PresentationDeclaration::new(
        THRESHOLD_TOKENS_PRESENTATION,
        "set a fixed token usage threshold for context compaction",
        [THRESHOLD_TOKENS.id()],
        [THRESHOLD_TOKENS_FIELD],
    ).with_syntax(THRESHOLD_TOKENS_SYNTAX).with_guide(THRESHOLD_TOKENS_GUIDE))?;
    owner.register_presentation(PresentationDeclaration::new(
        OUTPUT_RESERVE_RATIO_PRESENTATION,
        "reserve context window capacity for model output",
        [OUTPUT_RESERVE_RATIO.id(), OUTPUT_RESERVE_RATIO_DEFAULT.id()],
        [OUTPUT_RESERVE_RATIO_FIELD],
    ).with_syntax(RATIO).with_guide(OUTPUT_RESERVE_RATIO_GUIDE))?;
    owner.register_presentation(PresentationDeclaration::new(
        RECOVERY_TARGET_RATIO_PRESENTATION,
        "set the target context usage ratio after recovery",
        [RECOVERY_TARGET_RATIO.id(), RECOVERY_TARGET_RATIO_DEFAULT.id()],
        [RECOVERY_TARGET_RATIO_FIELD],
    ).with_syntax(RATIO).with_guide(RECOVERY_TARGET_RATIO_GUIDE))?;
    owner.register_presentation(PresentationDeclaration::new(
        SUMMARY_TARGET_PRESENTATION,
        "select the model target used for incremental summaries",
        [SUMMARY_TARGET.id()],
        [SUMMARY_TARGET_FIELD],
    ).with_syntax(SUMMARY_TARGET_SYNTAX).with_guide(SUMMARY_TARGET_GUIDE))?;
    Ok(())
}

fn raw_field(document: &ConfigDocument, path: &FieldPath) -> CoreResult<Option<serde_json::Value>> {
    let [namespace, field] = path.segments() else {
        return Err(CoreError::Config("invalid context_management configuration field".to_string()));
    };
    match document.get(*namespace) {
        None => Ok(None),
        Some(serde_json::Value::Object(section)) => Ok(section.get(*field).cloned()),
        Some(_) => Err(CoreError::Config("context_management section must be a table".to_string())),
    }
}

fn defaulted_field<T: Clone + Send + Sync + 'static>(
    candidate: &Candidate<'_>,
    field: &FieldKey,
    default: &FactKey<T>,
    inputs: &DeclaredInputs<'_>,
    parse: impl FnOnce(&serde_json::Value) -> Result<T, ConfigDiagnostic>,
) -> CoreResult<T> {
    candidate.with_raw_field(field, move |document, path| match raw_field(document, path)? {
        Some(value) => parse(&value).map_err(|error| CoreError::Config(error.to_string())),
        None => inputs.get(default).map(|value| value.as_ref().clone()),
    })
}

fn optional_field<T: Clone + Send + Sync + 'static>(
    candidate: &Candidate<'_>,
    field: &FieldKey,
    parse: impl FnOnce(&serde_json::Value) -> Result<T, ConfigDiagnostic>,
) -> CoreResult<Option<T>> {
    candidate.with_raw_field(field, move |document, path| match raw_field(document, path)? {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(value) => parse(&value).map(Some).map_err(|error| CoreError::Config(error.to_string())),
    })
}

fn present(payload: &mut ConfigPresentationPayload, owner: &OwnerRegistration) -> CoreResult<()> {
    let key = *payload.request().metadata.key();
    if key == ENABLE_HISTORY_PRESENTATION {
        project_row(payload, owner, key, &ENABLE_HISTORY_FIELD, Some(&ENABLE_HISTORY_DEFAULT), &ENABLE_HISTORY, |value| SafeDisplayValue::boolean(*value))
    } else if key == TRIGGERS_PRESENTATION {
        project_row(payload, owner, key, &TRIGGERS_FIELD, Some(&TRIGGERS_DEFAULT), &TRIGGERS, project_strings)
    } else if key == STRATEGY_ORDER_PRESENTATION {
        project_row(payload, owner, key, &STRATEGY_ORDER_FIELD, Some(&STRATEGY_ORDER_DEFAULT), &STRATEGY_ORDER, project_strings)
    } else if key == THRESHOLD_PRESENTATION {
        project_row(payload, owner, key, &THRESHOLD_FIELD, Some(&THRESHOLD_DEFAULT), &THRESHOLD, project_ratio)
    } else if key == THRESHOLD_TOKENS_PRESENTATION {
        project_row(payload, owner, key, &THRESHOLD_TOKENS_FIELD, None, &THRESHOLD_TOKENS, project_threshold_tokens)
    } else if key == OUTPUT_RESERVE_RATIO_PRESENTATION {
        project_row(payload, owner, key, &OUTPUT_RESERVE_RATIO_FIELD, Some(&OUTPUT_RESERVE_RATIO_DEFAULT), &OUTPUT_RESERVE_RATIO, project_ratio)
    } else if key == RECOVERY_TARGET_RATIO_PRESENTATION {
        project_row(payload, owner, key, &RECOVERY_TARGET_RATIO_FIELD, Some(&RECOVERY_TARGET_RATIO_DEFAULT), &RECOVERY_TARGET_RATIO, project_ratio)
    } else if key == SUMMARY_TARGET_PRESENTATION {
        project_row(payload, owner, key, &SUMMARY_TARGET_FIELD, None, &SUMMARY_TARGET, project_summary_target)
    } else {
        Ok(())
    }
}

fn project_row<T: Send + Sync + 'static>(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
    field: &FieldKey,
    default_fact: Option<&FactKey<T>>,
    effective_fact: &FactKey<T>,
    project: fn(&T) -> SafeDisplayValue,
) -> CoreResult<()> {
    if payload.is_default_only() {
        let Some(default_fact) = default_fact else { return Ok(()); };
        let Some(default) = payload.evaluation(owner, &key, default_fact)? else { return Ok(()); };
        return payload.push(owner, PresentationRow::default_only(key, Some(project(default.as_ref()))));
    }
    let default = match default_fact {
        Some(default_fact) => {
            let Some(value) = payload.evaluation(owner, &key, default_fact)? else { return Ok(()); };
            Some(project(value.as_ref()))
        }
        None => None,
    };
    let Some(effective) = payload.evaluation(owner, &key, effective_fact)? else { return Ok(()); };
    let Some(declared) = payload.request().metadata.field_closure().iter().find(|declared| declared.key() == field) else { return Ok(()); };
    let Disclosure::Known(source) = payload.evidence().source(declared) else { return Ok(()); };
    let row = PresentationRow::new(
        key,
        Disclosure::Known(default),
        Disclosure::Known(project(effective.as_ref())),
        Disclosure::Known(ApplyTiming::NextUse),
        Disclosure::Known(source),
    );
    payload.push(owner, row)
}

fn project_strings(values: &Vec<String>) -> SafeDisplayValue {
    SafeDisplayValue::array(values.iter().map(|value| SafeDisplayValue::string(value.as_str())).collect())
}

fn project_ratio(value: &f64) -> SafeDisplayValue {
    SafeDisplayValue::float(*value)
}

fn project_threshold_tokens(value: &Option<u64>) -> SafeDisplayValue {
    match value {
        Some(tokens) => SafeDisplayValue::integer(*tokens),
        None => SafeDisplayValue::absent(),
    }
}

fn project_summary_target(value: &Option<String>) -> SafeDisplayValue {
    match value {
        Some(target) => SafeDisplayValue::string(target.as_str()),
        None => SafeDisplayValue::absent(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_config_contract::{BindingGraph, EvidenceSet, FieldSourceEvidence, PresentationEvidence, PresentationInput, PresentationRequest, PresentationView, SourceFlags};
    use rcode_core::ConfigValidationPayload;
    use serde_json::json;
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        let mut future = std::pin::pin!(future);
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(output) => return output,
                Poll::Pending => {}
            }
        }
    }

    fn document(section: serde_json::Value) -> ConfigDocument {
        let mut document = ConfigDocument::new();
        document.insert("context_management".to_string(), section);
        document
    }

    fn setup(section: serde_json::Value) -> (Scope, BindingGraph) {
        let scope = Scope::new_root(document(section));
        register(&scope).expect("register context management config");
        let graph = scope
            .require_service::<BindingRegistry>()
            .expect("binding registry")
            .verify()
            .expect("verified graph");
        (scope, graph)
    }

    fn rows_for(
        scope: &Scope,
        graph: &BindingGraph,
        selections: &[(&str, Option<SourceFlags>)],
    ) -> Vec<PresentationRow> {
        let snapshot = scope.config();
        let entries = selections
            .iter()
            .map(|(name, source)| {
                let metadata = graph
                    .presentation_metadata_iter()
                    .find(|metadata| metadata.key().name() == *name)
                    .expect("presentation metadata")
                    .clone();
                let field_sources: Vec<FieldSourceEvidence> = match source {
                    Some(source) => metadata
                        .field_closure()
                        .iter()
                        .map(|field| FieldSourceEvidence {
                            path: *field.path(),
                            source: *source,
                        })
                        .collect(),
                    None => Vec::new(),
                };
                let evidence = PresentationEvidence::from_exact_view(
                    Arc::clone(&snapshot),
                    EvidenceSet::new(field_sources, None),
                );
                let request = PresentationRequest {
                    view: PresentationView::Effective,
                    metadata,
                };
                let input = PresentationInput::from_selected_view(
                    PresentationView::Effective,
                    Arc::clone(&snapshot),
                    evidence,
                );
                (request, input)
            })
            .collect();
        block_on(
            PresentationBatch::new(entries, graph.clone())
                .expect("presentation batch")
                .dispatch(scope),
        )
        .expect("presentation dispatch")
    }

    fn row<'a>(rows: &'a [PresentationRow], name: &str) -> &'a PresentationRow {
        rows.iter().find(|row| row.key.name() == name).expect("presentation row")
    }

    fn known_str<'a>(value: &'a Disclosure<SafeDisplayValue>, expected: &str) {
        match value {
            Disclosure::Known(actual) => assert_eq!(actual.as_str(), expected),
            Disclosure::Withheld => panic!("expected known value {expected}"),
        }
    }

    #[test]
    fn ctx_acc_07_verified_leaves_opt_into_workspace_scope_only() {
        let (_, graph) = setup(json!({}));
        let names = [
            "enable_history",
            "triggers",
            "strategy_order",
            "threshold",
            "threshold_tokens",
            "output_reserve_ratio",
            "recovery_target_ratio",
            "summary_target",
        ];
        for name in names {
            let path = rcode_core::ConfigPath::new(["context_management", name]).unwrap();
            assert_eq!(graph.field_scope(&path), Some(FieldScope::Workspace), "{name}");
        }
        for segments in [
            &["context_management"][..],
            &["context_management", "unknown"][..],
            &["context_management", "threshold", "child"][..],
        ] {
            let path = rcode_core::ConfigPath::new(segments.iter().copied()).unwrap();
            assert_eq!(graph.field_scope(&path), None, "{segments:?}");
        }
        for field in &owner_declaration().fields {
            assert_eq!(field.apply, ApplyTiming::NextUse);
            assert_eq!(field.scope(), FieldScope::Workspace);
        }
    }

    #[test]
    fn declares_eight_exact_leaf_fields_with_independent_metadata() {
        let declaration = owner_declaration();
        assert_eq!(declaration.fields.len(), 8);
        let fields: Vec<(&str, &FieldPath, bool, FieldAbsent, FieldNull)> = declaration
            .fields
            .iter()
            .map(|field| {
                (
                    field.key.name(),
                    &field.path,
                    field.default_value.is_some(),
                    field.absent,
                    field.null,
                )
            })
            .collect();
        let defaults = [true, true, true, true, false, true, true, false];
        let expected = [
            ("enable_history", FieldPath::new(&["context_management", "enable_history"])),
            ("triggers", FieldPath::new(&["context_management", "triggers"])),
            ("strategy_order", FieldPath::new(&["context_management", "strategy_order"])),
            ("threshold", FieldPath::new(&["context_management", "threshold"])),
            ("threshold_tokens", FieldPath::new(&["context_management", "threshold_tokens"])),
            ("output_reserve_ratio", FieldPath::new(&["context_management", "output_reserve_ratio"])),
            ("recovery_target_ratio", FieldPath::new(&["context_management", "recovery_target_ratio"])),
            ("summary_target", FieldPath::new(&["context_management", "summary_target"])),
        ];
        for (index, (field, (name, path))) in fields.iter().zip(expected).enumerate() {
            assert_eq!(field.0, name);
            assert_eq!(*field.1, path);
            assert_eq!(field.2, defaults[index], "{name} default presence");
            assert_eq!(
                field.3,
                if defaults[index] { FieldAbsent::DefaultFact } else { FieldAbsent::Optional },
                "{name} absence policy"
            );
            assert_eq!(
                field.4,
                if defaults[index] { FieldNull::Reject } else { FieldNull::ExplicitNone },
                "{name} null policy"
            );
            let field = &declaration.fields[index];
            assert_eq!(field.apply, ApplyTiming::NextUse);
            assert!(field.restart.is_none());
            assert_eq!(field.disclosure, DisclosurePolicy::OwnerSafeProjection);
            assert_eq!(field.persistence_sensitivity, PersistenceSensitivity::Ordinary);
        }

        let (_, graph) = setup(json!({}));
        let metadata: Vec<_> = graph.presentation_metadata_iter().cloned().collect();
        assert_eq!(metadata.len(), 8);
        for metadata in &metadata {
            assert!(metadata.key().path().segments().len() == 2);
            assert_eq!(metadata.key().path().segments()[0], "context_management");
            assert_eq!(metadata.field_closure().len(), 1);
            assert_eq!(*metadata.field_closure()[0].path(), metadata.key().path());
            assert!(metadata.restart_paths().is_empty());
            assert!(metadata.member_selection().is_none());
            assert!(metadata.syntax().is_some());
        }
        let history = metadata.iter().find(|metadata| metadata.key().name() == "context_management.enable_history").unwrap();
        assert!(matches!(history.syntax(), Some(InputSyntax::Bool)));
        let threshold_tokens = metadata
            .iter()
            .find(|metadata| metadata.key().name() == "context_management.threshold_tokens")
            .expect("threshold_tokens metadata");
        let InputSyntax::OneOf(one_of) = threshold_tokens.syntax().expect("threshold_tokens syntax") else {
            panic!("expected one_of syntax for threshold_tokens")
        };
        assert_eq!(one_of.alternatives.len(), 2);
        let InputSyntax::Integer(integer) = one_of.alternatives[0] else {
            panic!("expected integer alternative for threshold_tokens")
        };
        assert_eq!(integer.min, Some(1));
        assert!(matches!(one_of.alternatives[1], InputSyntax::ConstrainedString(_)));
        let triggers = metadata
            .iter()
            .find(|metadata| metadata.key().name() == "context_management.triggers")
            .expect("triggers metadata");
        let InputSyntax::Array(triggers) = triggers.syntax().expect("triggers syntax") else {
            panic!("expected array syntax for triggers")
        };
        assert_eq!(triggers.min_items, None);
        assert!(triggers.unique);
    }

    #[test]
    fn history_presentation_reports_default_effective_and_source() {
        let flags = SourceFlags { file: true, ..SourceFlags::default() };
        let (scope, graph) = setup(json!({"enable_history": false}));
        let rows = rows_for(&scope, &graph, &[("context_management.enable_history", Some(flags))]);
        let history = row(&rows, "context_management.enable_history");
        assert_eq!(history.default, Disclosure::Known(Some(SafeDisplayValue::boolean(true))));
        assert_eq!(history.effective, Disclosure::Known(SafeDisplayValue::boolean(false)));
        assert_eq!(history.apply, Disclosure::Known(ApplyTiming::NextUse));
        assert_eq!(history.source, Disclosure::Known(flags));
    }

    #[test]
    fn history_reload_commits_valid_values_and_rejects_invalid_candidate() {
        let (scope, authority) = Scope::new_root_with_config_source(document(json!({})));
        register(&scope).unwrap();
        scope.config_store().freeze_startup().unwrap();
        assert!(config::parse(&scope.config()).unwrap().enable_history);
        block_on(authority.propose_reload(&scope, document(json!({"enable_history": false})))).unwrap();
        assert!(!config::parse(&scope.config()).unwrap().enable_history);
        assert!(block_on(authority.propose_reload(&scope, document(json!({"enable_history": "true"})))).is_err());
        assert!(!config::parse(&scope.config()).unwrap().enable_history);
        block_on(authority.propose_reload(&scope, document(json!({"enable_history": true})))).unwrap();
        assert!(config::parse(&scope.config()).unwrap().enable_history);
    }

    #[test]
    fn presentation_provenance_is_isolated_per_field() {
        let (scope, graph) = setup(json!({
            "threshold": 0.8,
            "threshold_tokens": "120k",
            "summary_target": "@fast",
        }));
        let triggers_flags = SourceFlags { built_in_default: true, ..SourceFlags::default() };
        let threshold_flags = SourceFlags { file: true, ..SourceFlags::default() };
        let tokens_flags = SourceFlags { environment_override: true, ..SourceFlags::default() };
        let summary_flags = SourceFlags { extension_override: true, ..SourceFlags::default() };
        let rows = rows_for(
            &scope,
            &graph,
            &[
                ("context_management.triggers", Some(triggers_flags)),
                ("context_management.threshold", Some(threshold_flags)),
                ("context_management.threshold_tokens", Some(tokens_flags)),
                ("context_management.summary_target", Some(summary_flags)),
            ],
        );
        assert_eq!(rows.len(), 4);

        let triggers = row(&rows, "context_management.triggers");
        assert!(matches!(&triggers.default, Disclosure::Known(Some(value)) if value.as_str() == "[\"usage_threshold\", \"context_overflow\"]"));
        known_str(&triggers.effective, "[\"usage_threshold\", \"context_overflow\"]");
        assert_eq!(triggers.apply, Disclosure::Known(ApplyTiming::NextUse));
        assert_eq!(triggers.source, Disclosure::Known(triggers_flags));

        let threshold = row(&rows, "context_management.threshold");
        assert!(matches!(&threshold.default, Disclosure::Known(Some(value)) if value.as_str() == "0.9"));
        known_str(&threshold.effective, "0.8");
        assert_eq!(threshold.apply, Disclosure::Known(ApplyTiming::NextUse));
        assert_eq!(threshold.source, Disclosure::Known(threshold_flags));
        assert!(!matches!(&threshold.source, Disclosure::Known(flags) if flags.environment_override));

        let tokens = row(&rows, "context_management.threshold_tokens");
        assert_eq!(tokens.default, Disclosure::Known(None));
        known_str(&tokens.effective, "120000");
        assert_eq!(tokens.apply, Disclosure::Known(ApplyTiming::NextUse));
        assert_eq!(tokens.source, Disclosure::Known(tokens_flags));
        assert!(!matches!(&tokens.source, Disclosure::Known(flags) if flags.file));

        let summary = row(&rows, "context_management.summary_target");
        assert_eq!(summary.default, Disclosure::Known(None));
        known_str(&summary.effective, "\"@fast\"");
        assert_eq!(summary.apply, Disclosure::Known(ApplyTiming::NextUse));
        assert_eq!(summary.source, Disclosure::Known(summary_flags));
        assert!(!matches!(&summary.source, Disclosure::Known(flags) if flags.file));
    }

    #[test]
    fn missing_field_evidence_withholds_only_that_field_view() {
        let (scope, graph) = setup(json!({"threshold": 0.8}));
        let threshold_flags = SourceFlags { file: true, ..SourceFlags::default() };
        let rows = rows_for(
            &scope,
            &graph,
            &[
                ("context_management.threshold", Some(threshold_flags)),
                ("context_management.output_reserve_ratio", None),
                ("context_management.threshold_tokens", None),
            ],
        );
        assert_eq!(rows.len(), 2);
        known_str(&row(&rows, "context_management.threshold").effective, "0.8");
        assert_eq!(row(&rows, "context_management.threshold").source, Disclosure::Known(threshold_flags));

        let reserve = row(&rows, "context_management.output_reserve_ratio");
        assert!(matches!(&reserve.default, Disclosure::Known(Some(value)) if value.as_str() == "0.15"));
        assert_eq!(reserve.effective, Disclosure::Withheld);
        assert_eq!(reserve.apply, Disclosure::Withheld);
        assert_eq!(reserve.source, Disclosure::Withheld);
        assert!(
            !rows.iter().any(|row| row.key.name() == "context_management.threshold_tokens"),
            "an optional setting without a default must not invent a default-only row"
        );
    }

    #[test]
    fn threshold_fields_project_defaults_and_resolved_counts() {
        let flags = SourceFlags::default();
        let (scope, graph) = setup(json!({"threshold": 0.75, "threshold_tokens": "1.5M"}));
        let rows = rows_for(
            &scope,
            &graph,
            &[
                ("context_management.threshold", Some(flags)),
                ("context_management.threshold_tokens", Some(flags)),
                ("context_management.output_reserve_ratio", Some(flags)),
                ("context_management.recovery_target_ratio", Some(flags)),
                ("context_management.triggers", Some(flags)),
                ("context_management.strategy_order", Some(flags)),
                ("context_management.summary_target", Some(flags)),
            ],
        );
        assert_eq!(rows.len(), 7);
        let threshold = row(&rows, "context_management.threshold");
        assert!(matches!(&threshold.default, Disclosure::Known(Some(value)) if value.as_str() == "0.9"));
        known_str(&threshold.effective, "0.75");
        let tokens = row(&rows, "context_management.threshold_tokens");
        assert_eq!(tokens.default, Disclosure::Known(None));
        known_str(&tokens.effective, "1500000");
        let reserve = row(&rows, "context_management.output_reserve_ratio");
        assert!(matches!(&reserve.default, Disclosure::Known(Some(value)) if value.as_str() == "0.15"));
        known_str(&reserve.effective, "0.15");
        let recovery = row(&rows, "context_management.recovery_target_ratio");
        assert!(matches!(&recovery.default, Disclosure::Known(Some(value)) if value.as_str() == "0.65"));
        known_str(&recovery.effective, "0.65");
        let strategy = row(&rows, "context_management.strategy_order");
        assert!(matches!(&strategy.default, Disclosure::Known(Some(value)) if value.as_str() == "[\"native\", \"incremental_summary\"]"));
        known_str(&strategy.effective, "[\"native\", \"incremental_summary\"]");
        let summary = row(&rows, "context_management.summary_target");
        assert_eq!(summary.default, Disclosure::Known(None));
        known_str(&summary.effective, "absent");

        let (scope, graph) = setup(json!({}));
        let rows = rows_for(
            &scope,
            &graph,
            &[
                ("context_management.threshold_tokens", Some(flags)),
                ("context_management.summary_target", Some(flags)),
            ],
        );
        let tokens = row(&rows, "context_management.threshold_tokens");
        assert_eq!(tokens.default, Disclosure::Known(None));
        known_str(&tokens.effective, "absent");
        let summary = row(&rows, "context_management.summary_target");
        assert_eq!(summary.default, Disclosure::Known(None));
        known_str(&summary.effective, "absent");
    }

    #[test]
    fn guides_derive_strategy_inventory_and_direct_authorized_discovery() {
        let (_scope, graph) = setup(json!({}));
        let metadata: Vec<_> = graph.presentation_metadata_iter().cloned().collect();
        for entry in &metadata {
            let guide = entry.guide().expect("owner presentation guide");
            assert!(guide.chars().count() <= 8_000, "{}", entry.key().name());
            assert!(!guide.contains("{context}"));
            assert!(!guide.contains("{background_busy}"));
        }

        let strategy = metadata
            .iter()
            .find(|entry| entry.key().name() == "context_management.strategy_order")
            .expect("strategy_order metadata")
            .guide()
            .expect("strategy_order guide");
        for declaration in planner::strategy_declarations() {
            assert!(strategy.contains(&format!("`{}`", declaration.name)), "{}", declaration.name);
            assert!(strategy.contains(declaration.guide), "{}", declaration.name);
        }
        assert!(strategy.contains("need not be registered"));

        let triggers = metadata
            .iter()
            .find(|entry| entry.key().name() == "context_management.triggers")
            .expect("triggers metadata")
            .guide()
            .expect("triggers guide");
        assert!(triggers.contains("An empty list disables all automatic compaction"));
        assert!(triggers.contains("including usage-threshold triggering and overflow recovery"));
        assert!(triggers.contains("manual `/compact` operations remain available"));

        let summary = metadata
            .iter()
            .find(|entry| entry.key().name() == "context_management.summary_target")
            .expect("summary_target metadata")
            .guide()
            .expect("summary_target guide");
        assert!(summary.contains("agent_runtime.model_presets"));
        assert!(summary.contains("/config show agent_runtime.model_presets"));
        assert!(summary.contains("/model ls"));
        assert!(summary.contains("no current role, model, provider, or preset identifiers"));

        let threshold_tokens = metadata
            .iter()
            .find(|entry| entry.key().name() == "context_management.threshold_tokens")
            .expect("threshold_tokens metadata")
            .guide()
            .expect("threshold_tokens guide");
        assert!(threshold_tokens.contains("registered context status key window display"));
    }

    #[test]
    fn validation_preserves_partial_section_and_cross_field_errors() {
        let cases = [
            (json!({"enable_history": false}), true),
            (json!({"enable_history": "false"}), false),
            (json!({"enable_history": null}), false),
            (json!({"triggers": []}), true),
            (json!({"threshold": 0.8}), true),
            (json!({"threshold_tokens": "120k"}), true),
            (json!({"threshold": 0.6, "recovery_target_ratio": 0.5}), true),
            (json!({"threshold": 0.6, "recovery_target_ratio": 0.65}), false),
            (json!({"threshold_tokens": 0}), false),
            (json!({"threshold_tokens": "1.2345k"}), false),
            (json!({"unknown": true}), false),
            (json!(null), false),
        ];
        for (section, expected) in cases {
            let scope = Scope::new_root(document(section.clone()));
            register(&scope).expect("register context management config");
            let current = scope.config();
            let mut payload = ConfigValidationPayload {
                current: Arc::clone(&current),
                candidate: current,
                changed_sections: Vec::new(),
                rejection_reason: None,
            };
            let outcome = block_on(scope.hooks().trigger(&HOOK_CONFIG_VALIDATE, &scope, &mut payload))
                .expect("validation hook");
            if expected {
                assert!(matches!(outcome, HookOutcome::Continue), "{section}");
            } else {
                assert!(matches!(outcome, HookOutcome::ShortCircuit), "{section}");
                let reason = payload.rejection_reason.expect("rejection reason");
                assert_eq!(reason.owner(), "context_management");
            }
        }
    }
}
