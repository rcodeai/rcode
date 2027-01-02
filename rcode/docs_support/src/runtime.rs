//! Isolated ephemeral runtime introspection across official extensions (`DOC-INV-02`).

#![forbid(unsafe_code)]

use crate::model::{CommandDoc, GuideSourceDoc, ProtectedPathDoc, StatusPlaceholderDoc};
use rcode_config_contract::{
    ApplyTiming, BindingRegistry, Disclosure, EvidenceSet, FieldSourceEvidence, GuideSource,
    InputSyntax, MemberSelection, PendingObservation, PresentationBatch, PresentationEvidence,
    MapKeyCompletion, PresentationInput, PresentationMetadata, PresentationRequest, PresentationRow,
    PresentationView, ProtectedPathSegment, SourceFlags, UnknownFields,
};
use rcode_core::{
    ConfigDocument, ConfigPath, CoreResult, EngineBuilder, ExtensionRegistry,
};
use rcode_data_store::DataRoot;
use rcode_protocol::{
    CommandHistory, CommandRegistry, StatusBarRegistry, StatusValueDemand, StatusValueKind,
    StatusVariableDeclaration, ToolRegistry, VirtualFileRegistry,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

/// Raw snapshot of runtime-collected metadata before AST merging.
pub struct RuntimeSnapshot {
    pub presentations: Vec<RuntimePresentation>,
    pub protected_entries: Vec<ProtectedPathDoc>,
    pub commands: Vec<CommandDoc>,
    pub status_placeholders: Vec<StatusPlaceholderDoc>,
    pub guide_sources: Vec<GuideSourceDoc>,
    pub public_tools: Vec<String>,
    pub public_virtual_prefixes: Vec<String>,
    pub temp_home: PathBuf,
    pub temp_root: PathBuf,
}

/// One registered presentation key plus projected defaults/effective/timing metadata.
pub struct RuntimePresentation {
    pub name: String,
    pub path: String,
    pub segments: Vec<String>,
    pub description: String,
    pub syntax: Option<String>,
    pub input_syntax: Option<serde_json::Value>,
    pub enum_values: Vec<String>,
    pub default: Option<String>,
    pub effective: Option<String>,
    pub apply: Option<String>,
    pub restart_comparator: Option<String>,
    pub member_selection: Option<MemberSelection>,
    pub member_schema: Option<MemberSelection>,
}

/// Initializes an ephemeral engine with the official extensions and collects metadata.
pub async fn introspect_runtime() -> CoreResult<RuntimeSnapshot> {
    let temp = TempDir::new()?;
    let temp_root = temp.path().to_path_buf();
    let temp_home = temp_root.join("home");
    let config_dir = temp_home.join(".rcode").join("shared");
    std::fs::create_dir_all(&config_dir)?;
    let empty_toml = config_dir.join("config.toml");
    std::fs::write(&empty_toml, "")?;

    let mut initial = ConfigDocument::new();
    initial.insert(
        "config_loader".to_string(),
        json!({
            "path": empty_toml.to_string_lossy(),
        }),
    );
    initial.insert(
        "session_store".to_string(),
        json!({
            "backend": "memory",
            "fsync_on_append": false,
        }),
    );
    initial.insert(
        "frontend".to_string(),
        json!({
            "daemon": {
                "transport": { "type": "stdio_ndjson" },
                "max_connections": 64,
                "max_frame_bytes": 1048576,
                "max_requests_per_second": 20,
                "max_request_burst": 40
            }
        }),
    );

    let mut registry = ExtensionRegistry::new();
    registry.register(rcode_agent_runtime::create_extension()?)?;
    registry.register(rcode_config_command::create_extension()?)?;
    registry.register(rcode_config_loader::create_extension()?)?;
    registry.register(rcode_context_management::create_extension()?)?;
    registry.register(Arc::new(rcode_data_store::DataStoreExtension::default()))?;
    registry.register(rcode_frontend_cli::create_extension()?)?;
    registry.register(rcode_frontend_daemon::create_extension()?)?;
    registry.register(rcode_llm_balancer::create_extension()?)?;
    registry.register(rcode_llm_providers::create_extension()?)?;
    registry.register(rcode_observability::create_extension()?)?;
    registry.register(rcode_provider_command::create_extension()?)?;
    registry.register(rcode_session_store::create_extension()?)?;
    registry.register(rcode_tool_runtime::create_extension()?)?;
    registry.register(rcode_vault::create_extension()?)?;

    let engine = EngineBuilder::new()
        .with_registry(registry)?
        .replace(rcode_vault::VaultExtension::new(Some(temp_home.clone())))
        .with_config_source_coordinator("config_loader")
        .with_initial_config(initial)
        .build()?;

    let root = engine.root_scope();
    let data_root = DataRoot::resolve(None, None, None, Some(&temp_home))?
        .ok_or_else(|| rcode_core::CoreError::Config("data root is unavailable".to_string()))?;
    root.register_service::<DataRoot>(Arc::new(data_root))?;

    engine.init().await?;

    let result = collect_from_scope(&root, &temp_home, &temp_root).await;
    let shutdown_result = engine.shutdown().await;
    let snapshot = result?;
    shutdown_result?;
    Ok(snapshot)
}

/// Verifies that every complex public setting in this composition carries an owner guide.
///
/// Spec: CQC-API-02, DOC-ACC-01
#[cfg(test)]
fn assert_complex_guide_coverage(graph: &rcode_config_contract::BindingGraph) {
    const COMPLEX_KEYS: &[&str] = &[
        "agent_runtime.auto_create_session",
        "agent_runtime.default_model",
        "agent_runtime.default_provider",
        "agent_runtime.default_thinking_level",
        "agent_runtime.fallback_models",
        "agent_runtime.mailbox_capacity",
        "agent_runtime.max_retries",
        "agent_runtime.max_subagent_depth",
        "agent_runtime.model_presets",
        "agent_runtime.request_timeout_ms",
        "agent_runtime.roles",
        "agent_runtime.streaming_timeout_ms",
        "agent_runtime.system_prompt",
        "agent_runtime.system_prompts",
        "agent_runtime.time_context",
        "agent_runtime.tool_batch_timeout_ms",
        "config_loader.debounce_ms",
        "config_loader.env_prefix",
        "config_loader.path",
        "context_management.output_reserve_ratio",
        "context_management.recovery_target_ratio",
        "context_management.strategy_order",
        "context_management.summary_target",
        "context_management.threshold",
        "context_management.threshold_tokens",
        "context_management.triggers",
        "frontend.status_bar",
        "frontend.top_status_bar",
        "frontend.turn_footer",
        "frontend.cli.divider_color",
        "frontend.cli.hidden_notifications",
        "frontend.cli.history_file",
        "frontend.cli.keybindings.cancel_turn",
        "frontend.cli.keybindings.clear_input",
        "frontend.cli.keybindings.newline",
        "frontend.cli.keybindings.next_session",
        "frontend.cli.keybindings.pop_injection",
        "frontend.cli.keybindings.quit",
        "frontend.cli.keybindings.scroll_down",
        "frontend.cli.keybindings.scroll_up",
        "frontend.cli.keybindings.submit",
        "frontend.cli.local_state_dir",
        "frontend.cli.merge_notifications",
        "frontend.cli.notification_grouping",
        "frontend.cli.prompt",
        "frontend.cli.show_thinking",
        "frontend.cli.show_tool_output",
        "frontend.cli.tool_result_mode",
        "frontend.daemon.max_connections",
        "frontend.daemon.max_frame_bytes",
        "frontend.daemon.max_requests_per_second",
        "frontend.daemon.max_request_burst",
        "frontend.daemon.schedules",
        "frontend.daemon.transport",
        "llm_balancer.providers",
        "llm_providers.providers",
        "observability.format",
        "observability.log_file",
        "observability.log_filter",
        "session_store.backend",
        "session_store.data_dir",
        "session_store.fsync_on_append",
        "shell.backend",
        "shell.default_action",
        "shell.enabled",
        "shell.execute_policy",
        "shell.load_bashrc",
        "shell.load_profile",
        "shell.native_executable",
        "tool_runtime.bgtask_auto_after_ms",
        "tool_runtime.bgtask_wake_delay_ms",
        "tool_runtime.default_read_chars",
        "tool_runtime.default_timeout_ms",
        "tool_runtime.edit_mode",
        "tool_runtime.edit_rules",
        "tool_runtime.enable_builtin_fs",
        "tool_runtime.enable_builtin_subagent_tool",
        "tool_runtime.enable_custom_subagent",
        "tool_runtime.file_policy",
        "tool_runtime.max_output_chars",
        "tool_runtime.virtual_files",
        "tool_runtime.workspace_root",
        "vault.key_path",
        "vault.store_path",
        "vault.system_storage",
    ];

    let metadata: BTreeMap<String, bool> = graph
        .presentation_metadata_iter()
        .map(|metadata| {
            let path = metadata
                .key()
                .path()
                .segments()
                .iter()
                .map(|segment| (*segment).to_string())
                .collect::<Vec<_>>()
                .join(".");
            (path, metadata.guide().is_some())
        })
        .collect();

    let missing_keys: Vec<&str> = COMPLEX_KEYS
        .iter()
        .copied()
        .filter(|key| !metadata.contains_key(*key))
        .collect();
    assert!(
        missing_keys.is_empty(),
        "complex configuration keys are not registered in docs_support composition: {missing_keys:?}"
    );

    let missing_guides: Vec<&str> = COMPLEX_KEYS
        .iter()
        .copied()
        .filter(|key| metadata.get(*key) != Some(&true))
        .collect();
    assert!(
        missing_guides.is_empty(),
        "complex configuration settings missing verified owner guides: {missing_guides:?}"
    );
}

async fn collect_from_scope(
    root: &rcode_core::Scope,
    temp_home: &Path,
    temp_root: &Path,
) -> CoreResult<RuntimeSnapshot> {
    let binding_registry = root.require_service::<BindingRegistry>()?;
    let graph = binding_registry
        .verify()
        .map_err(|err| rcode_core::CoreError::Config(err.to_string()))?;
    #[cfg(test)]
    assert_complex_guide_coverage(&graph);

    let all_metadata: Vec<PresentationMetadata> = graph
        .presentation_metadata_iter()
        .cloned()
        .collect();

    let snapshot = root.config_store().current();
    let default_rows = collect_default_only_rows(root, &graph, &all_metadata, &snapshot).await?;
    let effective_rows = collect_effective_rows(root, &graph, &all_metadata, &snapshot).await;

    let mut presentations = Vec::with_capacity(all_metadata.len());
    for metadata in &all_metadata {
        let key = metadata.key();
        let segments: Vec<String> = key
            .path()
            .segments()
            .iter()
            .map(|segment| (*segment).to_string())
            .collect();
        let path_str = segments.join(".");
        let core_path = ConfigPath::new(segments.iter().map(String::as_str)).ok();
        let restart_comparator = core_path
            .as_ref()
            .and_then(|path| graph.restart_declaration_for_path(path))
            .map(|decl| decl.comparator_id.to_string());

        let (syntax, enum_values) = format_syntax(metadata.syntax());
        let input_syntax = metadata.syntax().map(syntax_json);

        let default_row = default_rows.get(&path_str);
        let effective_row = effective_rows.get(&path_str);

        let default = default_row
            .and_then(extract_default)
            .or_else(|| effective_row.and_then(extract_default));
        let effective = effective_row.and_then(extract_effective);
        let apply = effective_row
            .and_then(extract_apply)
            .or_else(|| default_row.and_then(extract_apply));

        presentations.push(RuntimePresentation {
            name: key.name().to_string(),
            path: path_str,
            segments,
            description: metadata.description().to_string(),
            syntax,
            input_syntax,
            enum_values,
            default,
            effective,
            apply,
            restart_comparator,
            member_selection: metadata.member_selection().copied(),
            member_schema: metadata.member_schema().copied(),
        });
    }

    let protected_entries = graph
        .protected_entries()
        .into_iter()
        .map(|entry| {
            let mut parts = Vec::new();
            for segment in entry.path.segments() {
                match segment {
                    ProtectedPathSegment::Key(key) => parts.push(key.clone()),
                    ProtectedPathSegment::Array => parts.push("[]".to_string()),
                }
            }
            ProtectedPathDoc {
                path: parts.join("."),
                subtree: entry.subtree,
            }
        })
        .collect();

    let commands = root
        .service::<CommandRegistry>()
        .map(|registry| {
            registry
                .specs()
                .into_iter()
                .map(|spec| {
                    let history = match spec.input_policy.history {
                        CommandHistory::None => "none",
                        CommandHistory::Process => "process",
                        CommandHistory::Persistent => "persistent",
                    };
                    CommandDoc {
                        usage: spec.usage(),
                        name: spec.name,
                        aliases: spec.aliases,
                        summary: spec.summary,
                        history: history.to_string(),
                        echo: spec.input_policy.echo,
                    }
                })
                .collect()
        })
        .unwrap_or_default();

    let status_registry = root.require_service::<StatusBarRegistry>()?;
    let status_placeholders = status_registry
        .declarations()
        .into_iter()
        .map(status_declaration_doc)
        .collect();

    let guide_sources = all_metadata
        .iter()
        .filter_map(|metadata| {
            let sources = metadata
                .guide_sources()
                .iter()
                .copied()
                .map(guide_source_label)
                .map(str::to_string)
                .collect::<Vec<_>>();
            if sources.is_empty() {
                return None;
            }
            let path = metadata
                .key()
                .path()
                .segments()
                .iter()
                .map(|segment| (*segment).to_string())
                .collect::<Vec<_>>()
                .join(".");
            Some(GuideSourceDoc { path, sources })
        })
        .collect();

    let public_tools = root
        .service::<ToolRegistry>()
        .map(|registry| registry.public_names())
        .unwrap_or_default();
    let public_virtual_prefixes = root
        .service::<VirtualFileRegistry>()
        .map(|registry| registry.prefixes())
        .unwrap_or_default();

    Ok(RuntimeSnapshot {
        presentations,
        protected_entries,
        commands,
        status_placeholders,
        guide_sources,
        public_tools,
        public_virtual_prefixes,
        temp_home: temp_home.to_path_buf(),
        temp_root: temp_root.to_path_buf(),
    })
}

fn status_declaration_doc(declaration: StatusVariableDeclaration) -> StatusPlaceholderDoc {
    let kind = match declaration.kind {
        StatusValueKind::Count => "count",
        StatusValueKind::Duration => "duration",
        StatusValueKind::Ratio => "ratio",
        StatusValueKind::Timestamp => "timestamp",
        StatusValueKind::Text => "text",
    };
    StatusPlaceholderDoc {
        key: declaration.key.to_string(),
        description: declaration.description.to_string(),
        kind: kind.to_string(),
        demands: status_demand_labels(declaration.demand),
    }
}

fn status_demand_labels(demand: StatusValueDemand) -> Vec<String> {
    let mut labels = Vec::new();
    if demand.session_metadata {
        labels.push("session_metadata".to_string());
    }
    if demand.session_activity {
        labels.push("session_activity".to_string());
    }
    if demand.background_busy_count {
        labels.push("background_busy_count".to_string());
    }
    if demand.primary_model {
        labels.push("primary_model".to_string());
    }
    if demand.config_version {
        labels.push("config_version".to_string());
    }
    if demand.live_session_count {
        labels.push("live_session_count".to_string());
    }
    if demand.turn_metrics_summary {
        labels.push("turn_metrics_summary".to_string());
    }
    if demand.context {
        labels.push("context".to_string());
    }
    if demand.paths {
        labels.push("paths".to_string());
    }
    labels
}

fn guide_source_label(source: GuideSource) -> &'static str {
    match source {
        GuideSource::StatusVariables => "status_variables",
        GuideSource::ToolNames => "tool_names",
        GuideSource::VirtualPrefixes => "virtual_prefixes",
    }
}

async fn collect_default_only_rows(
    root: &rcode_core::Scope,
    graph: &rcode_config_contract::BindingGraph,
    all_metadata: &[PresentationMetadata],
    snapshot: &Arc<rcode_core::ConfigSnapshot>,
) -> CoreResult<BTreeMap<String, PresentationRow>> {
    let entries: Vec<_> = all_metadata
        .iter()
        .map(|metadata| {
            let input = PresentationInput::from_selected_view(
                PresentationView::Effective,
                Arc::clone(snapshot),
                PresentationEvidence::unknown(),
            );
            (
                PresentationRequest {
                    view: PresentationView::Effective,
                    metadata: metadata.clone(),
                },
                input,
            )
        })
        .collect();
    let batch = PresentationBatch::new(entries, graph.clone())?;
    let rows = batch.dispatch(root).await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.key.path().segments().join("."), row))
        .collect())
}

async fn collect_effective_rows(
    root: &rcode_core::Scope,
    graph: &rcode_config_contract::BindingGraph,
    all_metadata: &[PresentationMetadata],
    snapshot: &Arc<rcode_core::ConfigSnapshot>,
) -> BTreeMap<String, PresentationRow> {
    let mut map = BTreeMap::new();
    let default_flags = SourceFlags {
        built_in_default: true,
        ..SourceFlags::default()
    };
    for metadata in all_metadata {
        let field_sources: Vec<FieldSourceEvidence> = metadata
            .field_closure()
            .iter()
            .map(|declared| FieldSourceEvidence {
                path: *declared.path(),
                source: default_flags,
            })
            .collect();
        let pending = PendingObservation::from_core_admission(Arc::clone(snapshot), Vec::new());
        let evidence = if metadata.member_selection().is_some() {
            PresentationEvidence::from_member_selection(
                Arc::clone(snapshot),
                metadata,
                PresentationView::Effective,
                field_sources,
                Some(pending),
            )
        } else {
            PresentationEvidence::from_exact_view(
                Arc::clone(snapshot),
                EvidenceSet::new(field_sources, Some(pending)),
            )
        };
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(snapshot),
            evidence,
        );
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata: metadata.clone(),
        };
        let Ok(batch) = PresentationBatch::new(vec![(request, input)], graph.clone()) else {
            continue;
        };
        if let Ok(rows) = batch.dispatch(root).await {
            for row in rows {
                map.insert(row.key.path().segments().join("."), row);
            }
        }
    }
    map
}

fn extract_default(row: &PresentationRow) -> Option<String> {
    match &row.default {
        Disclosure::Known(Some(value)) => Some(value.as_str().to_string()),
        Disclosure::Known(None) | Disclosure::Withheld => None,
    }
}

fn extract_effective(row: &PresentationRow) -> Option<String> {
    match &row.effective {
        Disclosure::Known(value) => Some(value.as_str().to_string()),
        Disclosure::Withheld => None,
    }
}

fn extract_apply(row: &PresentationRow) -> Option<String> {
    match row.apply {
        Disclosure::Known(timing) => Some(format_apply_timing(timing)),
        Disclosure::Withheld => None,
    }
}

pub fn format_apply_timing(timing: ApplyTiming) -> String {
    match timing {
        ApplyTiming::Immediate => "immediate".to_string(),
        ApplyTiming::NextUse => "next_use".to_string(),
        ApplyTiming::NextTurn => "next_turn".to_string(),
        ApplyTiming::NewSession => "new_session".to_string(),
        ApplyTiming::Restart => "restart".to_string(),
        ApplyTiming::OwnerDefined(label) => label.to_string(),
    }
}

fn format_syntax(syntax: Option<InputSyntax>) -> (Option<String>, Vec<String>) {
    let (label, values) = match syntax {
        None => return (None, Vec::new()),
        Some(InputSyntax::Bool) => ("bool", &[][..]),
        Some(
            InputSyntax::String
            | InputSyntax::ConstrainedString(_)
            | InputSyntax::SuggestedString { .. },
        ) => ("string", &[][..]),
        Some(InputSyntax::Enum(values)) => ("enum", values),
        Some(InputSyntax::BoolArray) => ("bool[]", &[][..]),
        Some(InputSyntax::StringArray) => ("string[]", &[][..]),
        Some(InputSyntax::EnumArray(values)) => ("enum[]", values),
        Some(InputSyntax::Integer(_)) => ("integer", &[][..]),
        Some(InputSyntax::Float(_)) => ("float", &[][..]),
        Some(InputSyntax::Array(_)) => ("array", &[][..]),
        Some(InputSyntax::Map(_)) => ("map", &[][..]),
        Some(InputSyntax::Object(_)) => ("object", &[][..]),
        Some(InputSyntax::OneOf(_)) => ("one_of", &[][..]),
    };
    (Some(label.to_string()), values.iter().map(|value| (*value).to_string()).collect())
}

// Spec: DOC-API-01, CQC-API-02
fn syntax_json(syntax: InputSyntax) -> serde_json::Value {
    match syntax {
        InputSyntax::Bool => json!({"kind": "bool"}),
        InputSyntax::String => json!({"kind": "string"}),
        InputSyntax::Enum(values) => json!({"kind": "enum", "values": values}),
        InputSyntax::BoolArray => json!({"kind": "bool_array"}),
        InputSyntax::StringArray => json!({"kind": "string_array"}),
        InputSyntax::EnumArray(values) => json!({"kind": "enum_array", "values": values}),
        InputSyntax::ConstrainedString(rule) => json!({"kind": "constrained_string", "rule": rule}),
        InputSyntax::SuggestedString { rule, completion } => json!({
            "kind": "suggested_string",
            "rule": rule,
            "completion": completion.as_str(),
        }),
        InputSyntax::Integer(node) => json!({
            "kind": "integer", "min": node.min, "max": node.max, "rule": node.rule
        }),
        InputSyntax::Float(node) => json!({
            "kind": "float",
            "min": node.min.map(|value| value.parse::<f64>().expect("verified float bound")),
            "max": node.max.map(|value| value.parse::<f64>().expect("verified float bound")),
            "finite": node.finite, "rule": node.rule
        }),
        InputSyntax::Array(node) => json!({
            "kind": "array", "items": syntax_json(node.items), "min_items": node.min_items,
            "max_items": node.max_items, "unique": node.unique, "rule": node.rule
        }),
        InputSyntax::Object(node) => {
            let fields: Vec<_> = node.fields.iter().map(|field| json!({
                "name": field.name, "required": field.required, "syntax": syntax_json(field.syntax)
            })).collect();
            let unknown_fields = match node.unknown_fields {
                UnknownFields::Reject => json!("reject"),
                UnknownFields::Ignore => json!("ignore"),
                UnknownFields::OwnerSpecific(rule) => json!({"owner_specific": rule}),
            };
            json!({"kind": "object", "fields": fields, "unknown_fields": unknown_fields, "rule": node.rule})
        }
        InputSyntax::Map(node) => json!({
            "kind": "map", "key": {"non_empty": node.key.non_empty, "rule": node.key.rule},
            "value": syntax_json(node.value),
            "key_completion": match node.key_completion {
                MapKeyCompletion::None => "none",
                MapKeyCompletion::ConfiguredIds => "configured_ids",
            },
            "rule": node.rule
        }),
        InputSyntax::OneOf(node) => json!({
            "kind": "one_of",
            "alternatives": node.alternatives.iter().copied().map(syntax_json).collect::<Vec<_>>(),
            "rule": node.rule
        }),
    }
}

#[cfg(test)]
mod syntax_tests {
    use super::*;
    use rcode_config_contract::{ArraySyntax, FloatSyntax, MapKeySyntax, MapSyntax, ObjectFieldSyntax, ObjectSyntax, OneOfSyntax};

    #[test]
    fn recursive_syntax_preserves_constraints_and_nulls() {
        // Spec: DOC-ACC-01, CQC-API-02
        let syntax = InputSyntax::Map(&MapSyntax {
            key: MapKeySyntax { non_empty: true, rule: Some("identifier") },
            key_completion: MapKeyCompletion::ConfiguredIds,
            value: InputSyntax::Object(&ObjectSyntax {
                fields: &[ObjectFieldSyntax {
                    name: "values", required: true,
                    syntax: InputSyntax::Array(&ArraySyntax {
                        items: InputSyntax::OneOf(&OneOfSyntax {
                            alternatives: &[
                                InputSyntax::ConstrainedString("nonblank"),
                                InputSyntax::Float(&FloatSyntax { min: Some("0.5"), max: None, finite: true, rule: None }),
                            ],
                            rule: None,
                        }),
                        min_items: Some(1), max_items: None, unique: true, rule: Some("distinct"),
                    }),
                }],
                unknown_fields: UnknownFields::OwnerSpecific("owner"), rule: None,
            }),
            rule: None,
        });
        assert_eq!(syntax_json(syntax), json!({
            "kind": "map", "key": {"non_empty": true, "rule": "identifier"},
            "key_completion": "configured_ids", "rule": null,
            "value": {"kind": "object", "unknown_fields": {"owner_specific": "owner"}, "rule": null,
                "fields": [{"name": "values", "required": true, "syntax": {
                    "kind": "array", "min_items": 1, "max_items": null, "unique": true, "rule": "distinct",
                    "items": {"kind": "one_of", "rule": null, "alternatives": [
                        {"kind": "constrained_string", "rule": "nonblank"},
                        {"kind": "float", "min": 0.5, "max": null, "finite": true, "rule": null}
                    ]}
                }}]
            }
        }));
        assert_eq!(format_syntax(None).0, None);
        assert_eq!(format_syntax(Some(InputSyntax::Enum(&["a", "b"]))), (Some("enum".to_string()), vec!["a".to_string(), "b".to_string()]));
        assert_eq!(format_syntax(Some(InputSyntax::StringArray)).0.as_deref(), Some("string[]"));
    }
}
