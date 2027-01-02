//! Configuration and complete-graph validation for virtual providers (BAL-API-01..02).

use std::collections::BTreeMap;
use rcode_core::{ConfigSnapshot, CoreError, CoreResult, CountResolver};
use rcode_protocol::ProviderDeclarationGraph;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Config {
    /// Virtual provider group definitions keyed by group provider ID.
    pub providers: BTreeMap<String, Group>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Group {
    /// Complete case-sensitive member provider IDs or glob patterns (`*`, `?`).
    pub members: Vec<String>,
    /// Member IDs or glob patterns excluded from the group; exclusions take precedence.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Member selection strategy: `"cache_aware"` (default) or `"least_sessions"`.
    #[serde(default = "strategy")]
    pub strategy: String,
    /// Ordered ranking keys compared on new or reselected bindings before strategy ranking.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preference: Option<Vec<String>>,
    /// Per-alias model mapping rules from member pattern to upstream model ID.
    #[serde(default)]
    pub models: BTreeMap<String, BTreeMap<String, String>>,
    /// Explicit context window in tokens for models exposed by this group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    /// Failover triggers, cooldown duration, and quota-threshold rules.
    #[serde(default)]
    pub failover: Failover,
}
pub(crate) const PREFERENCE_KEYS: &[&str] = &[
    "remaining_ratio_desc", "in_flight_asc", "active_segments_asc", "sessions_asc", "parent_account_last",
];
fn strategy() -> String { "cache_aware".into() }
fn statuses() -> Vec<u16> { vec![429] }
fn cooldown() -> u64 { 60 }
fn yes() -> bool { true }
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Failover {
    /// HTTP 4xx/5xx status codes that trigger failover before visible output.
    pub http_status: Vec<u16>,
    /// Whether transient network errors trigger failover before visible output.
    pub network_error: bool,
    /// Whether request timeouts trigger failover before visible output.
    pub timeout: bool,
    /// Default member cooldown duration in seconds after an eligible failure.
    pub cooldown_secs: u64,
    /// Whether a longer valid `Retry-After` response header extends cooldown.
    pub respect_retry_after: bool,
    /// Quota-based failover thresholds evaluated against reported usage limits.
    pub usage: Vec<UsageRule>,
}
impl Default for Failover {
    fn default() -> Self { Self { http_status: statuses(), network_error: false, timeout: false, cooldown_secs: cooldown(), respect_retry_after: yes(), usage: Vec::new() } }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UsageRule {
    /// Quota limit identifier pattern (`*` and `?` wildcards).
    pub limit: String,
    /// Fail over when remaining ratio falls strictly below this `[0.0, 1.0]` threshold.
    pub remaining_ratio_below: Option<f64>,
    /// Fail over when remaining units fall strictly below this nonnegative threshold.
    pub remaining_below: Option<f64>,
}
fn invalid() -> CoreError { CoreError::Config("llm_balancer: invalid group configuration".into()) }
fn valid(s: &str) -> bool { !s.is_empty() && !s.chars().any(char::is_control) }

pub(crate) fn parse(snapshot: &ConfigSnapshot) -> CoreResult<Config> {
    parse_section(snapshot.raw_section("llm_balancer"))
}
pub(crate) fn parse_section(section: Option<&serde_json::Value>) -> CoreResult<Config> {
    let config: Config = match section {
        Some(value) => {
            let mut resolved = value.clone();
            if let Some(providers) = resolved.get_mut("providers").and_then(serde_json::Value::as_object_mut) {
                let resolver = CountResolver::new();
                for group in providers.values_mut() {
                    let Some(group) = group.as_object_mut() else { continue };
                    let Some(raw) = group.get("context_window").filter(|v| !v.is_null()) else { continue };
                    // Spec: BAL-API-01, CTR-API-05
                    let tokens = resolver.resolve(raw, "llm_balancer.context_window").map_err(|_| invalid())?;
                    group.insert("context_window".into(), serde_json::Value::from(tokens));
                }
            }
            serde_json::from_value(resolved).map_err(|_| invalid())?
        }
        None => Config::default(),
    };
    for (id, group) in &config.providers {
        if !valid(id) || id.chars().any(|c| c == '*' || c == '?') || group.members.is_empty() || !matches!(group.strategy.as_str(), "cache_aware" | "least_sessions") || group.context_window == Some(0) || group.members.iter().chain(&group.exclude).any(|p| !valid(p)) || group.failover.http_status.iter().any(|s| !(400..=599).contains(s)) { return Err(invalid()); }
        if let Some(preference) = &group.preference {
            let unique: std::collections::BTreeSet<&str> = preference.iter().map(String::as_str).collect();
            if preference.is_empty() || preference.len() > PREFERENCE_KEYS.len() || unique.len() != preference.len()
                || preference.iter().any(|k| !PREFERENCE_KEYS.contains(&k.as_str())) { return Err(invalid()); }
        }
        for (alias, mappings) in &group.models {
            if !valid(alias) || mappings.is_empty() || mappings.iter().any(|(p,m)| !valid(p) || !valid(m)) { return Err(invalid()); }
        }
        for rule in &group.failover.usage {
            if !valid(&rule.limit) || match (rule.remaining_ratio_below, rule.remaining_below) {
                (Some(v), None) => !v.is_finite() || !(0.0..=1.0).contains(&v),
                (None, Some(v)) => !v.is_finite() || v < 0.0,
                _ => true,
            } { return Err(invalid()); }
        }
    }
    Ok(config)
}

/// Complete case-sensitive glob; wildcard matching operates on Unicode scalar values.
pub(crate) fn matches(pattern: &str, value: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let v: Vec<char> = value.chars().collect();
    let (mut i, mut j, mut star, mut retry) = (0, 0, None, 0);
    while j < v.len() {
        if i < p.len() && (p[i] == '?' || p[i] == v[j]) { i += 1; j += 1; }
        else if i < p.len() && p[i] == '*' { star = Some(i); i += 1; retry = j; }
        else if let Some(s) = star { retry += 1; j = retry; i = s + 1; }
        else { return false; }
    }
    while i < p.len() && p[i] == '*' { i += 1; }
    i == p.len()
}
fn rank(pattern: &str, member: &str) -> (bool, usize, usize) {
    let wildcards = pattern.chars().filter(|c| *c == '*' || *c == '?').count();
    (wildcards == 0 && pattern == member, pattern.chars().count() - wildcards, usize::MAX - wildcards)
}
pub(crate) fn model<'a>(group: &'a Group, alias: &'a str, member: &str) -> CoreResult<Option<&'a str>> {
    let Some(mappings) = group.models.get(alias) else { return Ok(Some(alias)); };
    let mut best: Option<((bool, usize, usize), &str, bool)> = None;
    for (pattern, target) in mappings {
        if !matches(pattern, member) { continue; }
        let r = rank(pattern, member);
        match best {
            Some((old, value, conflict)) if old == r => best = Some((old, value, conflict || value != target)),
            Some((old, _, _)) if old > r => (),
            _ => best = Some((r, target, false)),
        }
    }
    match best { Some((_, _, true)) => Err(invalid()), Some((_, value, false)) => Ok(Some(value)), None => Ok(None) }
}
pub(crate) fn contains(group: &Group, id: &str) -> bool {
    group.members.iter().any(|p| matches(p, id)) && !group.exclude.iter().any(|p| matches(p, id))
}
pub(crate) fn validate(snapshot: &ConfigSnapshot, graph: &ProviderDeclarationGraph) -> CoreResult<()> {
    let config = parse(snapshot)?;
    for group in config.providers.values() {
        for pattern in &group.members {
            if !pattern.chars().any(|c| c == '*' || c == '?') && graph.get(pattern).is_some_and(|(_, virtual_id)| *virtual_id) { return Err(invalid()); }
        }
        for (member, (_, virtual_id)) in graph {
            if !virtual_id && contains(group, member) {
                for alias in group.models.keys() { model(group, alias, member)?; }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn glob_is_complete_and_unicode_aware() {
        assert!(matches("a*?", "a猫"));
        assert!(matches("a*", "a"));
        assert!(!matches("a?", "a猫x"));
        assert!(!matches("A*", "abc"));
    }
    #[test]
    fn alias_ranking_and_conflict() {
        let mut group = Group { members: vec!["*".into()], exclude: vec![], strategy: strategy(), preference: None, models: BTreeMap::new(), context_window: None, failover: Failover::default() };
        group.models.insert("logical".into(), BTreeMap::from([("a*".into(), "one".into()), ("*a".into(), "two".into())]));
        assert!(model(&group, "logical", "aa").is_err());
        group.models.get_mut("logical").unwrap().insert("aa".into(), "exact".into());
        assert_eq!(model(&group, "logical", "aa").unwrap(), Some("exact"));
        assert_eq!(model(&group, "other", "aa").unwrap(), Some("other"));
        assert_eq!(model(&group, "logical", "zz").unwrap(), None);
    }
    // Spec: BAL-API-01, BAL-ACC-01
    #[test]
    fn strategy_defaults_to_cache_aware_and_accepts_least_sessions() {
        let parsed = parse_section(Some(&serde_json::json!({"providers": {"g": {"members": ["a"]}}}))).unwrap();
        assert_eq!(parsed.providers["g"].strategy, "cache_aware");
        let parsed = parse_section(Some(&serde_json::json!({"providers": {"g": {"members": ["a"], "strategy": "least_sessions"}}}))).unwrap();
        assert_eq!(parsed.providers["g"].strategy, "least_sessions");
        assert!(parse_section(Some(&serde_json::json!({"providers": {"g": {"members": ["a"], "strategy": "sticky"}}}))).is_err());
    }

    // Spec: BAL-API-01, BAL-ACC-06
    #[test]
    fn group_context_window_must_be_positive() {
        for value in [serde_json::json!(0), serde_json::json!(-1), serde_json::json!("100"), serde_json::json!("0k"), serde_json::json!("1.2345k"), serde_json::json!("128kb")] {
            assert!(parse_section(Some(&serde_json::json!({"providers": {"g": {"members": ["a"], "context_window": value}}}))).is_err());
        }
        let parsed = parse_section(Some(&serde_json::json!({"providers": {"g": {"members": ["a"], "context_window": 100}}}))).unwrap();
        assert_eq!(parsed.providers["g"].context_window, Some(100));
        let parsed_k = parse_section(Some(&serde_json::json!({"providers": {"g": {"members": ["a"], "context_window": "128k"}}}))).unwrap();
        assert_eq!(parsed_k.providers["g"].context_window, Some(128_000));
        let parsed_m = parse_section(Some(&serde_json::json!({"providers": {"g": {"members": ["a"], "context_window": "1.5M"}}}))).unwrap();
        assert_eq!(parsed_m.providers["g"].context_window, Some(1_500_000));
    }

    // Spec: BAL-API-01, BAL-ACC-08
    #[test]
    fn bal_pref_defaults_and_valid_keys() {
        let parsed = parse_section(Some(&serde_json::json!({"providers": {"g": {"members": ["a"]}}}))).unwrap();
        assert_eq!(parsed.providers["g"].preference, None);
        for key in PREFERENCE_KEYS {
            let parsed = parse_section(Some(&serde_json::json!({"providers": {"g": {"members": ["a"], "preference": [key]}}}))).unwrap();
            assert_eq!(parsed.providers["g"].preference.as_deref(), Some(&[key.to_string()][..]));
        }
        let all = serde_json::json!(PREFERENCE_KEYS);
        let parsed = parse_section(Some(&serde_json::json!({"providers": {"g": {"members": ["a"], "preference": all}}}))).unwrap();
        assert_eq!(parsed.providers["g"].preference.as_ref().unwrap().len(), 5);
    }

    // Spec: BAL-API-01, BAL-ACC-08
    #[test]
    fn bal_pref_rejects_empty_duplicate_and_unknown_keys() {
        for pref in [serde_json::json!([]), serde_json::json!(["in_flight_asc", "in_flight_asc"]),
            serde_json::json!(["quota_first"]), serde_json::json!([""]),
            serde_json::json!(["remaining_ratio_desc", "in_flight_asc", "active_segments_asc", "sessions_asc", "parent_account_last", "in_flight_asc"])] {
            assert!(parse_section(Some(&serde_json::json!({"providers": {"g": {"members": ["a"], "preference": pref}}}))).is_err());
        }
    }
}
