//! Context policy configuration (CTX-API-04).
use rcode_core::{ConfigDiagnostic, ConfigSnapshot, ConfigValueErrorKind, CoreError, CoreResult, CountResolver};
use rcode_protocol::ModelSpec;
use serde::{Deserialize, Serialize};

pub(crate) const TRIGGER_USAGE_THRESHOLD: &str = "usage_threshold";
pub(crate) const TRIGGER_CONTEXT_OVERFLOW: &str = "context_overflow";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ContextConfig {
    #[serde(skip_serializing)]
    pub(crate) enable_history: bool,
    pub(crate) triggers: Vec<String>,
    pub(crate) strategy_order: Vec<String>,
    pub(crate) threshold: f64,
    /// Optional fixed token count trigger for `usage_threshold`; takes precedence over `threshold` when set.
    // Spec: CTX-API-04
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) threshold_tokens: Option<u64>,
    pub(crate) output_reserve_ratio: f64,
    pub(crate) recovery_target_ratio: f64,
    pub(crate) summary_target: Option<String>,
}

impl ContextConfig {
    pub(crate) fn trigger_enabled(&self, trigger: &str) -> bool {
        self.triggers.iter().any(|enabled| enabled == trigger)
    }
}

/// Compares projection bindings while ignoring admission and automatic trigger policy.
pub(crate) fn binding_config_matches(
    stored: &serde_json::Value,
    current: &serde_json::Value,
) -> bool {
    let (Some(stored_object), Some(current_object)) = (stored.as_object(), current.as_object())
    else {
        return stored == current;
    };
    let stored_fields = stored_object
        .keys()
        .filter(|key| !matches!(key.as_str(), "triggers" | "enable_history"))
        .count();
    let current_fields = current_object
        .keys()
        .filter(|key| !matches!(key.as_str(), "triggers" | "enable_history"))
        .count();
    stored_fields == current_fields
        && stored_object.iter().all(|(key, value)| {
            matches!(key.as_str(), "triggers" | "enable_history") || current_object.get(key) == Some(value)
        })
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            enable_history: true,
            triggers: vec![TRIGGER_USAGE_THRESHOLD.into(), TRIGGER_CONTEXT_OVERFLOW.into()],
            strategy_order: crate::planner::strategy_names(),
            threshold: 0.90,
            threshold_tokens: None,
            output_reserve_ratio: 0.15,
            recovery_target_ratio: 0.65,
            summary_target: None,
        }
    }
}

fn diagnostic(field: &'static str, constraint: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new("context_management", field, "invalid_value", constraint)
}

fn count_guidance(kind: ConfigValueErrorKind) -> &'static str {
    match kind {
        ConfigValueErrorKind::InvalidType => "use a positive integer or a count string with k, m, g, or t",
        ConfigValueErrorKind::InvalidSyntax => "write counts as digits (optional decimal) followed by k, m, g, or t",
        ConfigValueErrorKind::UnsupportedUnit => "use one of the count units k, m, g, or t",
        ConfigValueErrorKind::InvalidValue => "use a positive integer token count",
        ConfigValueErrorKind::MissingHome => "use a token count without home expansion",
        ConfigValueErrorKind::Overflow => "use a token count that fits in u64",
        ConfigValueErrorKind::InexactConversion => "use a count exactly representable as integer tokens",
    }
}

pub(crate) fn parse(snapshot: &ConfigSnapshot) -> CoreResult<ContextConfig> {
    parse_section(snapshot.raw_section("context_management")).map_err(|error| CoreError::Config(error.to_string()))
}

pub(crate) fn parse_section(section: Option<&serde_json::Value>) -> Result<ContextConfig, ConfigDiagnostic> {
    let config: ContextConfig = match section {
        None => ContextConfig::default(),
        Some(value) => {
            let mut resolved = value.clone();
            if let Some(object) = resolved.as_object_mut() {
                if let Some(raw) = object.get("threshold_tokens").filter(|v| !v.is_null()) {
                    // Spec: CTX-API-04, CTR-API-05
                    let tokens = resolve_threshold_tokens(raw)?;
                    object.insert("threshold_tokens".into(), serde_json::Value::from(tokens));
                }
            }
            serde_json::from_value(resolved).map_err(|_| diagnostic("", "use a context_management table with known fields and valid types"))?
        }
    };
    validate_triggers(&config.triggers)?;
    validate_strategy_order(&config.strategy_order)?;
    validate_ratio("threshold", config.threshold)?;
    validate_ratio("output_reserve_ratio", config.output_reserve_ratio)?;
    validate_ratio("recovery_target_ratio", config.recovery_target_ratio)?;
    // Spec: CTX-API-04
    if config.threshold_tokens == Some(0) {
        return Err(diagnostic("threshold_tokens", "use a positive integer token count"));
    }
    if config.recovery_target_ratio >= config.threshold {
        return Err(diagnostic("recovery_target_ratio", "use a ratio below threshold"));
    }
    if let Some(target) = &config.summary_target {
        if !valid_summary_target(target) {
            return Err(diagnostic("summary_target", "use a complete physical target or @preset"));
        }
    }
    Ok(config)
}

fn resolve_threshold_tokens(raw: &serde_json::Value) -> Result<u64, ConfigDiagnostic> {
    CountResolver::new()
        .resolve(raw, "context_management.threshold_tokens")
        .map_err(|err| ConfigDiagnostic::new("context_management", "threshold_tokens", err.kind().code(), count_guidance(err.kind())))
}

fn validate_triggers(triggers: &[String]) -> Result<(), ConfigDiagnostic> {
    if triggers.iter().enumerate().any(|(index, trigger)| {
        !matches!(trigger.as_str(), TRIGGER_USAGE_THRESHOLD | TRIGGER_CONTEXT_OVERFLOW)
            || triggers[..index].contains(trigger)
    }) {
        return Err(diagnostic(
            "triggers",
            "use a unique list of known trigger names, possibly empty",
        ));
    }
    Ok(())
}

fn validate_strategy_order(order: &[String]) -> Result<(), ConfigDiagnostic> {
    if order.is_empty()
        || order.iter().any(|name| {
            name.is_empty()
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        })
    {
        return Err(diagnostic(
            "strategy_order",
            "use a nonempty list of lowercase strategy names",
        ));
    }
    Ok(())
}

fn validate_ratio(field: &'static str, value: f64) -> Result<(), ConfigDiagnostic> {
    if !value.is_finite() || value <= 0.0 || value >= 1.0 {
        return Err(diagnostic(field, "use a finite ratio strictly between zero and one"));
    }
    Ok(())
}

fn valid_summary_target(target: &str) -> bool {
    if let Some(alias) = target.strip_prefix('@') {
        !alias.is_empty() && !alias.chars().any(|c| c.is_whitespace() || c == '@')
    } else {
        ModelSpec::parse(target).is_ok()
    }
}

pub(crate) fn parse_enable_history_field(raw: &serde_json::Value) -> Result<bool, ConfigDiagnostic> {
    raw.as_bool().ok_or_else(|| diagnostic("enable_history", "use a boolean"))
}

pub(crate) fn parse_triggers_field(raw: &serde_json::Value) -> Result<Vec<String>, ConfigDiagnostic> {
    let triggers: Vec<String> = serde_json::from_value(raw.clone())
        .map_err(|_| diagnostic("triggers", "use a unique list of known trigger names, possibly empty"))?;
    validate_triggers(&triggers)?;
    Ok(triggers)
}

pub(crate) fn parse_strategy_order_field(raw: &serde_json::Value) -> Result<Vec<String>, ConfigDiagnostic> {
    let order: Vec<String> = serde_json::from_value(raw.clone())
        .map_err(|_| diagnostic("strategy_order", "use a nonempty list of lowercase strategy names"))?;
    validate_strategy_order(&order)?;
    Ok(order)
}

pub(crate) fn parse_ratio_field(field: &'static str, raw: &serde_json::Value) -> Result<f64, ConfigDiagnostic> {
    let value: f64 = serde_json::from_value(raw.clone())
        .map_err(|_| diagnostic(field, "use a finite ratio strictly between zero and one"))?;
    validate_ratio(field, value)?;
    Ok(value)
}

pub(crate) fn parse_threshold_tokens_field(raw: &serde_json::Value) -> Result<u64, ConfigDiagnostic> {
    let tokens = resolve_threshold_tokens(raw)?;
    if tokens == 0 {
        return Err(diagnostic("threshold_tokens", "use a positive integer token count"));
    }
    Ok(tokens)
}

pub(crate) fn parse_summary_target_field(raw: &serde_json::Value) -> Result<String, ConfigDiagnostic> {
    let target: String = serde_json::from_value(raw.clone())
        .map_err(|_| diagnostic("summary_target", "use a complete physical target or @preset"))?;
    if !valid_summary_target(&target) {
        return Err(diagnostic("summary_target", "use a complete physical target or @preset"));
    }
    Ok(target)
}

#[cfg(test)]
mod tests {
    use super::{parse_section, TRIGGER_CONTEXT_OVERFLOW, TRIGGER_USAGE_THRESHOLD};
    use serde_json::json;

    #[test]
    fn enable_history_defaults_to_true_and_requires_boolean() {
        assert!(parse_section(None).unwrap().enable_history);
        assert!(parse_section(Some(&json!({}))).unwrap().enable_history);
        assert!(!parse_section(Some(&json!({"enable_history": false}))).unwrap().enable_history);
        assert!(parse_section(Some(&json!({"enable_history": true}))).unwrap().enable_history);
        for value in [json!(null), json!("false"), json!(0)] {
            assert!(parse_section(Some(&json!({"enable_history": value}))).is_err());
        }
    }

    #[test]
    fn defaults_and_partial_fields_are_independent() {
        let config = parse_section(Some(&json!({"threshold": 0.8}))).unwrap();
        assert_eq!(config.threshold, 0.8);
        assert_eq!(config.threshold_tokens, None);
        assert!(serde_json::to_value(&config).unwrap().get("threshold_tokens").is_none());
        assert_eq!(config.output_reserve_ratio, 0.15);
        assert_eq!(config.recovery_target_ratio, 0.65);
        assert_eq!(config.triggers, ["usage_threshold", "context_overflow"]);
        assert_eq!(config.strategy_order, ["native", "incremental_summary"]);
        assert_eq!(config.strategy_order, crate::planner::strategy_names());
        assert!(config.trigger_enabled(TRIGGER_USAGE_THRESHOLD));
        assert!(config.trigger_enabled(TRIGGER_CONTEXT_OVERFLOW));
        let fixed_tokens = parse_section(Some(&json!({"threshold_tokens": 100000}))).unwrap();
        assert_eq!(fixed_tokens.threshold_tokens, Some(100_000));
        assert_eq!(fixed_tokens.threshold, 0.90);
        assert_eq!(fixed_tokens.output_reserve_ratio, 0.15);
        assert_eq!(fixed_tokens.recovery_target_ratio, 0.65);
        assert_eq!(parse_section(Some(&json!({"threshold_tokens": "120k"}))).unwrap().threshold_tokens, Some(120_000));
        assert_eq!(parse_section(Some(&json!({"threshold_tokens": "1.5M"}))).unwrap().threshold_tokens, Some(1_500_000));
        assert_eq!(parse_section(Some(&json!({"threshold_tokens": "0.5k"}))).unwrap().threshold_tokens, Some(500));
        let only_overflow = parse_section(Some(&json!({"triggers": ["context_overflow"]}))).unwrap();
        assert!(!only_overflow.trigger_enabled(TRIGGER_USAGE_THRESHOLD));
        assert!(only_overflow.trigger_enabled(TRIGGER_CONTEXT_OVERFLOW));
        let only_threshold = parse_section(Some(&json!({"triggers": ["usage_threshold"]}))).unwrap();
        assert!(only_threshold.trigger_enabled(TRIGGER_USAGE_THRESHOLD));
        assert!(!only_threshold.trigger_enabled(TRIGGER_CONTEXT_OVERFLOW));
        let none = parse_section(Some(&json!({"triggers": []}))).unwrap();
        assert!(none.triggers.is_empty());
        assert!(!none.trigger_enabled(TRIGGER_USAGE_THRESHOLD));
        assert!(!none.trigger_enabled(TRIGGER_CONTEXT_OVERFLOW));
    }

    #[test]
    fn rejects_invalid_policy_and_targets() {
        for value in [
            json!({"triggers": ["unknown"]}),
            json!({"triggers": ["usage_threshold", "usage_threshold"]}),
            json!({"triggers": ["context_overflow", "bad"]}),
            json!({"strategy_order": []}),
            json!({"strategy_order": ["bad name"]}),
            json!({"threshold": 1.0}),
            json!({"threshold_tokens": 0}),
            json!({"threshold_tokens": -1}),
            json!({"threshold_tokens": 1.5}),
            json!({"threshold_tokens": "1000"}),
            json!({"threshold_tokens": "0k"}),
            json!({"threshold_tokens": "0.0k"}),
            json!({"threshold_tokens": "1.2345k"}),
            json!({"threshold_tokens": "120kb"}),
            json!({"threshold_tokens": ".5k"}),
            json!({"threshold_tokens": "-1k"}),
            json!({"output_reserve_ratio": 0.0}),
            json!({"recovery_target_ratio": 0.95}),
            json!({"summary_target": "provider/model"}),
            json!({"summary_target": "@"}),
            json!({"unknown": true}),
            json!(null),
        ] {
            assert!(parse_section(Some(&value)).is_err(), "{value}");
        }
        assert!(parse_section(Some(&json!({"summary_target": "@fast"}))).is_ok());
        assert!(parse_section(Some(&json!({"summary_target": "provider/model:default"}))).is_ok());
    }

    #[test]
    fn binding_config_matches_ignores_triggers_and_history_admission() {
        let enabled = serde_json::to_value(super::ContextConfig::default()).unwrap();
        let disabled =
            serde_json::to_value(parse_section(Some(&json!({"triggers": []}))).unwrap()).unwrap();
        assert!(super::binding_config_matches(&enabled, &disabled));
        assert!(super::binding_config_matches(&disabled, &enabled));
        let mut history_disabled = serde_json::to_value(parse_section(Some(&json!({"enable_history": false}))).unwrap()).unwrap();
        history_disabled["enable_history"] = json!(false);
        let mut legacy = enabled.clone();
        legacy.as_object_mut().unwrap().remove("enable_history");
        for (stored, current) in [(&legacy, &enabled), (&legacy, &history_disabled), (&enabled, &history_disabled), (&history_disabled, &enabled)] {
            assert!(super::binding_config_matches(stored, current));
        }

        let legacy_without_triggers = json!({"threshold": 0.9});
        let mut current_with_triggers = legacy_without_triggers.clone();
        current_with_triggers["triggers"] = json!([]);
        assert!(super::binding_config_matches(
            &legacy_without_triggers,
            &current_with_triggers
        ));

        for (field, value) in [
            ("strategy_order", json!(["incremental_summary"])),
            ("threshold", json!(0.8)),
            ("threshold_tokens", json!(120_000)),
            ("output_reserve_ratio", json!(0.2)),
            ("recovery_target_ratio", json!(0.5)),
            ("summary_target", json!("@fast")),
        ] {
            let mut changed = disabled.clone();
            changed
                .as_object_mut()
                .unwrap()
                .insert(field.to_string(), value);
            assert!(
                !super::binding_config_matches(&enabled, &changed),
                "{field} must remain binding-invalidating"
            );
        }

        assert!(!super::binding_config_matches(&json!(null), &json!({})));
        assert!(super::binding_config_matches(&json!(null), &json!(null)));
    }
}
