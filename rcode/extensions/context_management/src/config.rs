//! Context policy configuration (CTX-API-04).
use rcode_config_contract::{ConfigScope, SourcedConfigReader};
use rcode_core::{ConfigDiagnostic, ConfigSnapshot, ConfigValueErrorKind, CoreError, CoreResult, CountResolver};
use rcode_protocol::{keys, ContextExecution, ModelSpec};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Arc;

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

fn effective_snapshot(execution: &dyn ContextExecution) -> CoreResult<Arc<ConfigSnapshot>> {
    let scope = execution.scope();
    let session_id = execution.lease().session_id();
    let directory: Option<PathBuf> = scope
        .get_inherited(&keys::SESSION_META)?
        .filter(|meta| &meta.session_id == session_id)
        .and_then(|meta| meta.directory);
    let reader = scope.service::<dyn SourcedConfigReader>();
    if let (Some(canonical_cwd), Some(reader)) = (directory, reader.as_ref()) {
        if let Some(read) = reader.read(&ConfigScope::Workspace { canonical_cwd }) {
            return Ok(Arc::clone(read.snapshot()));
        }
    }
    if let Some(reader) = reader.as_ref() {
        if let Some(read) = reader.read(&ConfigScope::Global) {
            return Ok(Arc::clone(read.snapshot()));
        }
    }
    Ok(scope.config_store().current())
}

/// Resolves one uncached effective `ContextConfig` from the Session's current workspace view (`CTX-API-04`).
pub(crate) fn resolve_for(execution: &dyn ContextExecution) -> CoreResult<ContextConfig> {
    let snapshot = effective_snapshot(execution)?;
    parse(&snapshot)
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

    mod workspace_resolver {
        use crate::config::{effective_snapshot, resolve_for};
        use rcode_config_contract::{
            ConfigScope, Disclosure, SourcedConfigRead, SourcedConfigReadInput, SourcedConfigReader,
            SourceFlags, WorkspaceLeaseFuture, WorkspaceProjectionSubscription,
        };
        use rcode_core::{ConfigDocument, ConfigSnapshot, CoreError, CoreResult, Scope};
        use rcode_protocol::{
            keys, AgentBlob, AgentId, ContextExecution, DialogMessage, LlmRequest, LlmResponse,
            ModelSpec, NativeCompaction, SessionId, SessionLease, SessionMeta,
        };
        use serde_json::json;
        use std::collections::BTreeMap;
        use std::path::{Path, PathBuf};
        use std::sync::{Arc, Mutex};

        struct StubReader {
            entries: Mutex<Vec<(ConfigScope, Option<Arc<SourcedConfigRead>>)>>,
            calls: Mutex<Vec<ConfigScope>>,
        }

        impl StubReader {
            fn new() -> Self {
                Self { entries: Mutex::new(Vec::new()), calls: Mutex::new(Vec::new()) }
            }

            fn publish(&self, scope: ConfigScope, read: Option<Arc<SourcedConfigRead>>) {
                let mut entries = self.entries.lock().unwrap();
                if let Some(entry) = entries.iter_mut().find(|(existing, _)| existing == &scope) {
                    entry.1 = read;
                } else {
                    entries.push((scope, read));
                }
            }
        }

        impl SourcedConfigReader for StubReader {
            fn read(&self, scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
                self.calls.lock().unwrap().push(scope.clone());
                self.entries
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|(candidate, _)| candidate == scope)
                    .and_then(|(_, read)| read.clone())
            }

            fn acquire_workspace<'a>(&'a self, _: &'a Path) -> WorkspaceLeaseFuture<'a> {
                Box::pin(async { None })
            }

            fn subscribe_workspace(&self, _: &Path) -> Option<WorkspaceProjectionSubscription> {
                None
            }
        }

        struct StubLease {
            session_id: SessionId,
        }

        #[async_trait::async_trait]
        impl SessionLease for StubLease {
            fn session_id(&self) -> &SessionId { &self.session_id }
            async fn load_agent_blob(&self, _: &AgentId, _: &str) -> CoreResult<Option<AgentBlob>> { Ok(None) }
            async fn save_agent_blob(&self, _: &AgentId, _: &str, _: Option<u64>, _: &AgentBlob) -> CoreResult<bool> { Ok(false) }
            async fn append_message(&self, _: &AgentId, _: DialogMessage) -> CoreResult<()> { Ok(()) }
            async fn load_messages(&self, _: &AgentId) -> CoreResult<Vec<DialogMessage>> { Ok(Vec::new()) }
            async fn fork_messages(&self, _: &AgentId, _: &AgentId) -> CoreResult<()> { Ok(()) }
            async fn release(&self) -> CoreResult<()> { Ok(()) }
        }

        struct StubExecution {
            scope: Scope,
            lease: StubLease,
            agent_id: AgentId,
        }

        #[async_trait::async_trait]
        impl ContextExecution for StubExecution {
            fn scope(&self) -> &Scope { &self.scope }
            fn lease(&self) -> &dyn SessionLease { &self.lease }
            fn agent_id(&self) -> &AgentId { &self.agent_id }
            fn resolve_models(&self, _: Option<&str>) -> CoreResult<Vec<ModelSpec>> { Ok(Vec::new()) }
            async fn summarize(&self, _: &ModelSpec, _: &LlmRequest) -> CoreResult<LlmResponse> { Err(CoreError::Config("unused".into())) }
            async fn compact_native(&self, _: &ModelSpec, _: &LlmRequest) -> CoreResult<Option<NativeCompaction>> { Ok(None) }
            async fn close(self: Box<Self>) -> CoreResult<()> { Ok(()) }
        }

        fn document(section: serde_json::Value) -> ConfigDocument {
            let mut document = ConfigDocument::new();
            document.insert("context_management".into(), section);
            document
        }

        fn snapshot(section: serde_json::Value, version: u64) -> Arc<ConfigSnapshot> {
            ConfigSnapshot::detached(document(section), version, 0)
        }

        fn make_read(scope: ConfigScope, snapshot: &Arc<ConfigSnapshot>, fallback: bool) -> Arc<SourcedConfigRead> {
            Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
                scope,
                snapshot: Arc::clone(snapshot),
                global_layer: None,
                project_shared: None,
                project_local: None,
                aggregate_source: Disclosure::Known(SourceFlags::default()),
                field_sources: Vec::new(),
                trust_generation: Some(7),
                global_fallback: fallback,
            }))
        }

        fn meta(session: &str, directory: Option<PathBuf>) -> SessionMeta {
            SessionMeta {
                session_id: SessionId::new(session),
                title: None,
                directory,
                created_at_ms: 0,
                tags: Vec::new(),
                metadata: BTreeMap::new(),
                extra: serde_json::Map::new(),
            }
        }

        fn execution(root: &Scope, session: &str, directory: Option<PathBuf>, pinned: Option<Arc<ConfigSnapshot>>) -> StubExecution {
            let parent = match pinned {
                Some(snapshot) => root.fork_with_pinned_config(snapshot),
                None => root.fork(),
            };
            parent.set_local(&keys::SESSION_META, meta(session, directory));
            StubExecution {
                scope: parent,
                lease: StubLease { session_id: SessionId::new(session) },
                agent_id: AgentId::new(format!("{session}.agent-0")),
            }
        }

        #[test]
        fn ctx_acc_07_resolver_consumes_all_eight_fields_per_cwd_without_caching() {
            let root = Scope::new_root(document(json!({"threshold": 0.91})));
            let reader = Arc::new(StubReader::new());
            root.register_service::<dyn SourcedConfigReader>(reader.clone()).unwrap();
            let cwd_a = PathBuf::from("/tmp/ctx-ws-a");
            let cwd_b = PathBuf::from("/tmp/ctx-ws-b");
            let scope_a = ConfigScope::Workspace { canonical_cwd: cwd_a.clone() };
            let scope_b = ConfigScope::Workspace { canonical_cwd: cwd_b.clone() };
            let snap_a = snapshot(json!({
                "enable_history": false,
                "triggers": ["usage_threshold"],
                "strategy_order": ["incremental_summary"],
                "threshold": 0.77,
                "threshold_tokens": 4321,
                "output_reserve_ratio": 0.22,
                "recovery_target_ratio": 0.33,
                "summary_target": "@preset_a"
            }), 11);
            let snap_b = snapshot(json!({
                "enable_history": true,
                "triggers": ["context_overflow"],
                "strategy_order": ["native"],
                "threshold": 0.66,
                "threshold_tokens": 1234,
                "output_reserve_ratio": 0.44,
                "recovery_target_ratio": 0.25,
                "summary_target": "provider/b:default"
            }), 12);
            reader.publish(scope_a.clone(), Some(make_read(scope_a.clone(), &snap_a, false)));
            reader.publish(scope_b.clone(), Some(make_read(scope_b.clone(), &snap_b, false)));
            let pinned_other = snapshot(json!({"threshold": 0.5, "enable_history": true}), 99);
            let exec_a = execution(&root, "session-a", Some(cwd_a.clone()), Some(pinned_other.clone()));
            let exec_b = execution(&root, "session-b", Some(cwd_b.clone()), Some(pinned_other));

            let a = resolve_for(&exec_a).unwrap();
            assert!(!a.enable_history);
            assert_eq!(a.triggers, ["usage_threshold"]);
            assert_eq!(a.strategy_order, ["incremental_summary"]);
            assert_eq!(a.threshold, 0.77);
            assert_eq!(a.threshold_tokens, Some(4321));
            assert_eq!(a.output_reserve_ratio, 0.22);
            assert_eq!(a.recovery_target_ratio, 0.33);
            assert_eq!(a.summary_target.as_deref(), Some("@preset_a"));

            let b = resolve_for(&exec_b).unwrap();
            assert!(b.enable_history);
            assert_eq!(b.triggers, ["context_overflow"]);
            assert_eq!(b.strategy_order, ["native"]);
            assert_eq!(b.threshold, 0.66);
            assert_eq!(b.threshold_tokens, Some(1234));
            assert_eq!(b.output_reserve_ratio, 0.44);
            assert_eq!(b.recovery_target_ratio, 0.25);
            assert_eq!(b.summary_target.as_deref(), Some("provider/b:default"));
            assert!(Arc::ptr_eq(&effective_snapshot(&exec_a).unwrap(), &snap_a));
            assert!(Arc::ptr_eq(&effective_snapshot(&exec_b).unwrap(), &snap_b));

            let snap_a_next = snapshot(json!({"threshold": 0.58, "recovery_target_ratio": 0.2}), 13);
            reader.publish(scope_a.clone(), Some(make_read(scope_a, &snap_a_next, false)));
            assert_eq!(resolve_for(&exec_a).unwrap().threshold, 0.58);
            assert_eq!(resolve_for(&exec_a).unwrap().threshold, 0.58);
            assert_eq!(reader.calls.lock().unwrap().iter().filter(|call| matches!(call, ConfigScope::Workspace { canonical_cwd } if canonical_cwd == &cwd_a)).count(), 4);
            assert_eq!(resolve_for(&exec_b).unwrap().threshold, 0.66);
            let current_root = root.config_store().current();
            assert_ne!(current_root.version(), 11);
            assert_eq!(current_root.raw_section("context_management"), Some(&json!({"threshold": 0.91})));
        }

        #[test]
        fn ctx_acc_07_resolver_global_fallbacks_and_revocation_reads() {
            let root = Scope::new_root(document(json!({"threshold": 0.91, "enable_history": false})));
            root.config_store().freeze_startup().unwrap();
            let root_version = root.config_store().current().version();
            let reader = Arc::new(StubReader::new());
            let cwd_a = PathBuf::from("/tmp/ctx-fallback-a");
            let cwd_c = PathBuf::from("/tmp/ctx-unpublished-c");
            let global_snap = snapshot(json!({"threshold": 0.7, "enable_history": true}), 21);
            reader.publish(ConfigScope::Global, Some(make_read(ConfigScope::Global, &global_snap, false)));
            root.register_service::<dyn SourcedConfigReader>(reader.clone()).unwrap();

            let none_exec = execution(&root, "session-none", None, None);
            assert_eq!(resolve_for(&none_exec).unwrap().threshold, 0.7);

            let mut mismatched = execution(&root, "session-a", Some(cwd_a.clone()), None);
            mismatched.lease.session_id = SessionId::new("other-session");
            assert_eq!(resolve_for(&mismatched).unwrap().threshold, 0.7);

            let unpublished = execution(&root, "session-c", Some(cwd_c.clone()), None);
            assert_eq!(resolve_for(&unpublished).unwrap().threshold, 0.7);

            let scope_a = ConfigScope::Workspace { canonical_cwd: cwd_a.clone() };
            let fallback_snap = snapshot(json!({"threshold": 0.75, "enable_history": true}), 22);
            let fallback_read = make_read(scope_a.clone(), &fallback_snap, true);
            assert!(fallback_read.is_global_fallback());
            reader.publish(scope_a.clone(), Some(fallback_read));
            let revoked = execution(&root, "session-a", Some(cwd_a.clone()), None);
            reader.calls.lock().unwrap().clear();
            assert_eq!(resolve_for(&revoked).unwrap().threshold, 0.75);
            assert_eq!(reader.calls.lock().unwrap().clone(), vec![scope_a.clone()]);

            reader.publish(ConfigScope::Global, None);
            let pinned_global = snapshot(json!({"threshold": 0.1}), 77);
            let store_fallback = execution(&root, "session-none", None, Some(pinned_global));
            assert_eq!(resolve_for(&store_fallback).unwrap().threshold, 0.91);
            assert_eq!(root.config_store().current().version(), root_version);

            let bare_root = Scope::new_root(document(json!({"threshold": 0.81})));
            let bare = execution(&bare_root, "session-a", Some(cwd_a), None);
            assert_eq!(resolve_for(&bare).unwrap().threshold, 0.81);
        }
    }
}
