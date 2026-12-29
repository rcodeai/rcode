//! Context policy configuration (CTX-API-04).
use rcode_core::{ConfigDiagnostic, ConfigSnapshot, CoreError, CoreResult};
use rcode_protocol::ModelSpec;
use serde::{Deserialize, Serialize};

pub(crate) const TRIGGER_USAGE_THRESHOLD: &str = "usage_threshold";
pub(crate) const TRIGGER_CONTEXT_OVERFLOW: &str = "context_overflow";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ContextConfig {
    pub(crate) triggers: Vec<String>,
    pub(crate) strategy_order: Vec<String>,
    pub(crate) threshold: f64,
    pub(crate) output_reserve_ratio: f64,
    pub(crate) recovery_target_ratio: f64,
    pub(crate) summary_target: Option<String>,
}

impl ContextConfig {
    pub(crate) fn trigger_enabled(&self, trigger: &str) -> bool {
        self.triggers.iter().any(|enabled| enabled == trigger)
    }
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            triggers: vec![TRIGGER_USAGE_THRESHOLD.into(), TRIGGER_CONTEXT_OVERFLOW.into()],
            strategy_order: vec!["native".into(), "incremental_summary".into()],
            threshold: 0.90,
            output_reserve_ratio: 0.15,
            recovery_target_ratio: 0.65,
            summary_target: None,
        }
    }
}

fn diagnostic(field: &'static str, constraint: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new("context_management", field, "invalid_value", constraint)
}

pub(crate) fn parse(snapshot: &ConfigSnapshot) -> CoreResult<ContextConfig> {
    parse_section(snapshot.raw_section("context_management")).map_err(|error| CoreError::Config(error.to_string()))
}

pub(crate) fn parse_section(section: Option<&serde_json::Value>) -> Result<ContextConfig, ConfigDiagnostic> {
    let config: ContextConfig = match section {
        None => ContextConfig::default(),
        Some(value) => serde_json::from_value(value.clone()).map_err(|_| diagnostic("", "use a context_management table with known fields and valid types"))?,
    };
    if config.triggers.is_empty()
        || config.triggers.iter().enumerate().any(|(index, trigger)| {
            !matches!(trigger.as_str(), TRIGGER_USAGE_THRESHOLD | TRIGGER_CONTEXT_OVERFLOW)
                || config.triggers[..index].contains(trigger)
        })
    {
        return Err(diagnostic(
            "triggers",
            "use a nonempty unique list of known trigger names",
        ));
    }
    if config.strategy_order.is_empty() || config.strategy_order.iter().any(|name| name.is_empty() || !name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')) {
        return Err(diagnostic("strategy_order", "use a nonempty list of lowercase strategy names"));
    }
    for (field, value) in [("threshold", config.threshold), ("output_reserve_ratio", config.output_reserve_ratio), ("recovery_target_ratio", config.recovery_target_ratio)] {
        if !value.is_finite() || value <= 0.0 || value >= 1.0 {
            return Err(diagnostic(field, "use a finite ratio strictly between zero and one"));
        }
    }
    if config.recovery_target_ratio >= config.threshold {
        return Err(diagnostic("recovery_target_ratio", "use a ratio below threshold"));
    }
    if let Some(target) = &config.summary_target {
        let valid = if let Some(alias) = target.strip_prefix('@') {
            !alias.is_empty() && !alias.chars().any(|c| c.is_whitespace() || c == '@')
        } else { ModelSpec::parse(target).is_ok() };
        if !valid { return Err(diagnostic("summary_target", "use a complete physical target or @preset")); }
    }
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::{parse_section, TRIGGER_CONTEXT_OVERFLOW, TRIGGER_USAGE_THRESHOLD};
    use serde_json::json;

    #[test]
    fn defaults_and_partial_fields_are_independent() {
        let config = parse_section(Some(&json!({"threshold": 0.8}))).unwrap();
        assert_eq!(config.threshold, 0.8);
        assert_eq!(config.output_reserve_ratio, 0.15);
        assert_eq!(config.recovery_target_ratio, 0.65);
        assert_eq!(config.triggers, ["usage_threshold", "context_overflow"]);
        assert_eq!(config.strategy_order, ["native", "incremental_summary"]);
        assert!(config.trigger_enabled(TRIGGER_USAGE_THRESHOLD));
        assert!(config.trigger_enabled(TRIGGER_CONTEXT_OVERFLOW));
        let only_overflow = parse_section(Some(&json!({"triggers": ["context_overflow"]}))).unwrap();
        assert!(!only_overflow.trigger_enabled(TRIGGER_USAGE_THRESHOLD));
        assert!(only_overflow.trigger_enabled(TRIGGER_CONTEXT_OVERFLOW));
        let only_threshold = parse_section(Some(&json!({"triggers": ["usage_threshold"]}))).unwrap();
        assert!(only_threshold.trigger_enabled(TRIGGER_USAGE_THRESHOLD));
        assert!(!only_threshold.trigger_enabled(TRIGGER_CONTEXT_OVERFLOW));
    }

    #[test]
    fn rejects_invalid_policy_and_targets() {
        for value in [
            json!({"triggers": []}),
            json!({"triggers": ["unknown"]}),
            json!({"triggers": ["usage_threshold", "usage_threshold"]}),
            json!({"triggers": ["context_overflow", "bad"]}),
            json!({"strategy_order": []}),
            json!({"strategy_order": ["bad name"]}),
            json!({"threshold": 1.0}),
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
}
