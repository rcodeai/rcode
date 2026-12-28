//! Isolated ephemeral runtime introspection across all 13 official extensions (`DOC-INV-02`).

#![forbid(unsafe_code)]

use crate::model::{CommandDoc, ProtectedPathDoc, StatusPlaceholderDoc};
use rcode_checkpoint_support::CheckpointNamespace;
use rcode_config_contract::{
    ApplyTiming, BindingRegistry, Disclosure, EvidenceSet, FieldSourceEvidence, InputSyntax,
    MemberSelection, PendingObservation, PresentationBatch, PresentationEvidence,
    PresentationInput, PresentationMetadata, PresentationRequest, PresentationRow,
    PresentationView, ProtectedPathSegment, SourceFlags,
};
use rcode_core::{
    CheckpointParticipation, ConfigDocument, ConfigPath, CoreResult, EngineBuilder,
    ExtensionRegistry,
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
    pub enum_values: Vec<String>,
    pub default: Option<String>,
    pub effective: Option<String>,
    pub apply: Option<String>,
    pub restart_comparator: Option<String>,
    pub member_selection: Option<MemberSelection>,
    pub member_schema: Option<MemberSelection>,
}

/// Initializes an ephemeral engine with all 13 official extensions and collects metadata.
pub async fn introspect_runtime() -> CoreResult<RuntimeSnapshot> {
    let temp = TempDir::new()?;
    let temp_root = temp.path().to_path_buf();
    let temp_home = temp_root.join("home");
    let config_dir = temp_home.join(".rcode").join("shared");
    std::fs::create_dir_all(&config_dir)?;
    let empty_toml = config_dir.join("config.toml");
    std::fs::write(&empty_toml, "")?;
    let checkpoint_dir = temp_home.join(".rcode").join("checkpoints");
    std::fs::create_dir_all(&checkpoint_dir)?;

    let mut initial = ConfigDocument::new();
    initial.insert(
        "config_loader".to_string(),
        json!({
            "path": empty_toml.to_string_lossy(),
        }),
    );
    initial.insert(
        "checkpoint".to_string(),
        json!({
            "directory": checkpoint_dir.to_string_lossy(),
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
    registry.register(rcode_checkpoint_support::create_extension()?)?;
    registry.register(rcode_config_command::create_extension()?)?;
    registry.register(rcode_config_loader::create_extension()?)?;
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
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_initial_config(initial)
        .build()?;

    let root = engine.root_scope();
    root.register_service(Arc::new(CheckpointNamespace::new("docs")?))?;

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
    match syntax {
        None => (None, Vec::new()),
        Some(InputSyntax::Bool) => (Some("bool".to_string()), Vec::new()),
        Some(InputSyntax::String) => (Some("string".to_string()), Vec::new()),
        Some(InputSyntax::Enum(values)) => (
            Some("enum".to_string()),
            values.iter().map(|v| (*v).to_string()).collect(),
        ),
        Some(InputSyntax::BoolArray) => (Some("bool[]".to_string()), Vec::new()),
        Some(InputSyntax::StringArray) => (Some("string[]".to_string()), Vec::new()),
        Some(InputSyntax::EnumArray(values)) => (
            Some("enum[]".to_string()),
            values.iter().map(|v| (*v).to_string()).collect(),
        ),
    }
}
