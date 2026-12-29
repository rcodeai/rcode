//! Isolated ephemeral runtime introspection across official extensions (`DOC-INV-02`).

#![forbid(unsafe_code)]

use crate::model::{CommandDoc, ProtectedPathDoc, StatusPlaceholderDoc};
use rcode_config_contract::{
    ApplyTiming, BindingRegistry, Disclosure, EvidenceSet, FieldSourceEvidence, InputSyntax,
    MemberSelection, PendingObservation, PresentationBatch, PresentationEvidence,
    MapKeyCompletion, PresentationInput, PresentationMetadata, PresentationRequest, PresentationRow,
    PresentationView, ProtectedPathSegment, SourceFlags, UnknownFields,
};
use rcode_core::{
    ConfigDocument, ConfigPath, CoreResult, EngineBuilder, ExtensionRegistry,
};
use rcode_protocol::{status_variable_declarations, CommandHistory, CommandRegistry};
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
    let data_store_shared = temp_home.join(".rcode").join("shared");
    let data_store_local = temp_home.join(".rcode").join("local");
    std::fs::create_dir_all(&data_store_shared)?;
    std::fs::create_dir_all(&data_store_local)?;

    let mut initial = ConfigDocument::new();
    initial.insert(
        "config_loader".to_string(),
        json!({
            "path": empty_toml.to_string_lossy(),
        }),
    );
    initial.insert(
        "data_store".to_string(),
        json!({
            "shared_dir": data_store_shared.to_string_lossy(),
            "local_dir": data_store_local.to_string_lossy(),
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

    engine.init().await?;

    let result = collect_from_scope(&root, &temp_home, &temp_root).await;
    let shutdown_result = engine.shutdown().await;
    let snapshot = result?;
    shutdown_result?;
    Ok(snapshot)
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

    let status_placeholders = status_variable_declarations()
        .iter()
        .map(|decl| {
            let mut demands = Vec::new();
            if decl.demand.session_metadata {
                demands.push("session_metadata".to_string());
            }
            if decl.demand.session_activity {
                demands.push("session_activity".to_string());
            }
            if decl.demand.background_busy_count {
                demands.push("background_busy_count".to_string());
            }
            if decl.demand.primary_model {
                demands.push("primary_model".to_string());
            }
            if decl.demand.config_version {
                demands.push("config_version".to_string());
            }
            if decl.demand.live_session_count {
                demands.push("live_session_count".to_string());
            }
            if decl.demand.turn_metrics_summary {
                demands.push("turn_metrics_summary".to_string());
            }
            StatusPlaceholderDoc {
                key: decl.key.to_string(),
                demands,
            }
        })
        .collect();

    Ok(RuntimeSnapshot {
        presentations,
        protected_entries,
        commands,
        status_placeholders,
        temp_home: temp_home.to_path_buf(),
        temp_root: temp_root.to_path_buf(),
    })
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
        Some(InputSyntax::String | InputSyntax::ConstrainedString(_)) => ("string", &[][..]),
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
