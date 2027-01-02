//! `WTR-ACC-07` settings declaration, presentation, validation, and live root boundary tests.

use super::*;
use crate::test_support::Harness;
use rcode_config_contract::{
    EvidenceSet, FieldSourceEvidence, PresentationEvidence, PresentationInput, PresentationRequest,
    PresentationView, SourceFlags,
};
use rcode_core::{ConfigPath, CoreError};
use serde_json::json;

const LEAF_PATHS: [&[&str]; 6] = [
    &["workspace_trust", "enabled"],
    &["workspace_trust", "instructions", "enabled"],
    &["workspace_trust", "instructions", "filenames"],
    &["workspace_trust", "instructions", "max_depth"],
    &["workspace_trust", "instructions", "max_reference_depth"],
    &["workspace_trust", "instructions", "max_chars"],
];

fn document_with_workspace_trust(section: Value) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(SECTION.to_string(), section);
    document
}

fn custom_section() -> Value {
    json!({
        "enabled": true,
        "instructions": {
            "enabled": false,
            "filenames": ["AGENTS.md", "RULES.md"],
            "max_depth": 3,
            "max_reference_depth": 0,
            "max_chars": 4096
        }
    })
}

fn custom_settings() -> InstructionSettings {
    InstructionSettings {
        enabled: false,
        filenames: vec!["AGENTS.md".to_string(), "RULES.md".to_string()],
        max_depth: 3,
        max_reference_depth: 0,
        max_chars: 4096,
    }
}

#[tokio::test]
async fn w06_six_global_fields_defaults_and_exact_paths() {
    let h = Harness::start(true).await;
    let registry = h.root.require_service::<BindingRegistry>().unwrap();
    let graph = registry.verify().expect("all six workspace_trust CQC declarations verify");

    for segments in LEAF_PATHS {
        let path = ConfigPath::new(segments.iter().copied()).unwrap();
        assert_eq!(graph.field_scope(&path), Some(FieldScope::Global), "global-only leaf {segments:?}");
    }

    let metadata: Vec<_> = graph
        .presentation_metadata_iter()
        .filter(|metadata| metadata.key().name().starts_with("workspace_trust."))
        .collect();
    assert_eq!(metadata.len(), 6, "six safe presentation declarations");
    for entry in &metadata {
        assert!(!entry.description().is_empty());
        assert_eq!(entry.field_closure().len(), 1, "one exact leaf field per presentation row");
    }

    assert!(master_enabled(&h.root));
    assert_eq!(instruction_settings(&h.root), InstructionSettings::default());
    assert_eq!(instruction_settings_from_document(&ConfigDocument::new()), InstructionSettings::default());
}

#[tokio::test]
async fn w06_safe_presentation_projects_defaults_and_live_rows() {
    let h = Harness::start(true).await;
    let registry = h.root.require_service::<BindingRegistry>().unwrap();
    let graph = registry.verify().unwrap();

    let snapshot = h.root.config_store().current();
    let entries = graph
        .presentation_metadata_iter()
        .filter(|metadata| metadata.key().name().starts_with("workspace_trust."))
        .map(|metadata| {
            let source = SourceFlags { file: true, ..SourceFlags::default() };
            let field_sources: Vec<FieldSourceEvidence> = metadata
                .field_closure()
                .iter()
                .map(|field| FieldSourceEvidence { path: *field.path(), source })
                .collect();
            let evidence = PresentationEvidence::from_exact_view(
                snapshot.clone(),
                EvidenceSet::new(field_sources, None),
            );
            let request = PresentationRequest {
                view: PresentationView::Effective,
                metadata: metadata.clone(),
            };
            let input = PresentationInput::from_selected_view(
                PresentationView::Effective,
                snapshot.clone(),
                evidence,
            );
            (request, input)
        })
        .collect();
    let rows = PresentationBatch::new(entries, graph.clone())
        .expect("valid presentation batch")
        .dispatch(&h.root)
        .await
        .expect("presentation dispatch succeeds");
    assert_eq!(rows.len(), 6);

    h.authority
        .propose_reload(&h.root, document_with_workspace_trust(custom_section()))
        .await
        .expect("valid custom settings apply");

    let snapshot = h.root.config_store().current();
    let entries = graph
        .presentation_metadata_iter()
        .filter(|metadata| metadata.key().name().starts_with("workspace_trust."))
        .map(|metadata| {
            let source = SourceFlags { file: true, ..SourceFlags::default() };
            let field_sources: Vec<FieldSourceEvidence> = metadata
                .field_closure()
                .iter()
                .map(|field| FieldSourceEvidence { path: *field.path(), source })
                .collect();
            let evidence = PresentationEvidence::from_exact_view(
                snapshot.clone(),
                EvidenceSet::new(field_sources, None),
            );
            let request = PresentationRequest {
                view: PresentationView::Effective,
                metadata: metadata.clone(),
            };
            let input = PresentationInput::from_selected_view(
                PresentationView::Effective,
                snapshot.clone(),
                evidence,
            );
            (request, input)
        })
        .collect();
    let live_rows = PresentationBatch::new(entries, graph)
        .expect("valid presentation batch")
        .dispatch(&h.root)
        .await
        .expect("presentation dispatch succeeds");
    let row_for = |name: &str| {
        live_rows
            .iter()
            .find(|row| row.key.name() == name)
            .unwrap_or_else(|| panic!("missing row {name}"))
    };
    let effective_text = |name: &str| match &row_for(name).effective {
        Disclosure::Known(value) => value.as_str().to_string(),
        Disclosure::Withheld => panic!("effective row must be disclosed for {name}"),
    };
    assert_eq!(effective_text("workspace_trust.instructions.enabled"), "false");
    assert_eq!(effective_text("workspace_trust.instructions.filenames"), "[\"AGENTS.md\", \"RULES.md\"]");
    assert_eq!(effective_text("workspace_trust.instructions.max_depth"), "3");
    assert_eq!(effective_text("workspace_trust.instructions.max_reference_depth"), "0");
    assert_eq!(effective_text("workspace_trust.instructions.max_chars"), "4096");
    assert!(rows.iter().all(|row| row.effective != Disclosure::Withheld));
}

#[tokio::test]
async fn w06_validation_rejects_bad_leaves_keeps_last_good_without_leaking_values() {
    let h = Harness::start(true).await;
    let good = document_with_workspace_trust(custom_section());
    h.authority.propose_reload(&h.root, good.clone()).await.expect("valid settings accepted");
    assert_eq!(instruction_settings(&h.root), custom_settings());

    let invalid_sections = [
        json!({"instructions": {"enabled": "false"}}),
        json!({"instructions": {"enabled": null}}),
        json!({"instructions": null}),
        json!({"instructions": "not-a-table"}),
        json!({"instructions": {"filenames": "AGENTS.md"}}),
        json!({"instructions": {"filenames": ["SECRET_SENTINEL/sub.md"]}}),
        json!({"instructions": {"filenames": ["sub\\file.md"]}}),
        json!({"instructions": {"filenames": ["."]}}),
        json!({"instructions": {"filenames": [".."]}}),
        json!({"instructions": {"filenames": [""]}}),
        json!({"instructions": {"filenames": [" lead.md"]}}),
        json!({"instructions": {"filenames": ["trail.md "]}}),
        json!({"instructions": {"filenames": ["bad\u{0007}name.md"]}}),
        json!({"instructions": {"filenames": ["DUP.md", "DUP.md"]}}),
        json!({"instructions": {"filenames": [123]}}),
        json!({"instructions": {"max_depth": -1}}),
        json!({"instructions": {"max_depth": 1.5}}),
        json!({"instructions": {"max_depth": "SECRET_SENTINEL_987"}}),
        json!({"instructions": {"max_depth": null}}),
        json!({"instructions": {"max_reference_depth": -2}}),
        json!({"instructions": {"max_reference_depth": false}}),
        json!({"instructions": {"max_chars": 0}}),
        json!({"instructions": {"max_chars": -10}}),
        json!({"instructions": {"max_chars": "SECRET_SENTINEL_4096"}}),
    ];

    for invalid in &invalid_sections {
        let candidate = document_with_workspace_trust(invalid.clone());
        let error = h
            .authority
            .propose_reload(&h.root, candidate)
            .await
            .expect_err("invalid settings must be rejected");
        match &error {
            CoreError::ConfigReloadRejected { reason } => {
                assert_eq!(reason.owner(), "workspace_trust");
                assert!(reason.field().starts_with("workspace_trust."));
                assert!(
                    !reason.to_string().contains("SECRET_SENTINEL"),
                    "diagnostic must be value-free: {reason}"
                );
            }
            other => panic!("expected ConfigReloadRejected, got {other}"),
        }
        assert_eq!(instruction_settings(&h.root), custom_settings(), "last-good settings retained");
        assert_eq!(
            h.root.config_store().current().document(),
            &good,
            "rejected reload leaves active root snapshot untouched"
        );
    }

    // Zero and partial instruction tables with omitted fields use defaults, not last-good overrides.
    h.authority
        .propose_reload(
            &h.root,
            document_with_workspace_trust(json!({"instructions": {"max_depth": 0, "max_reference_depth": 0}})),
        )
        .await
        .expect("zero depths are valid");
    let expected = InstructionSettings { max_depth: 0, max_reference_depth: 0, ..InstructionSettings::default() };
    assert_eq!(instruction_settings(&h.root), expected);
    assert!(master_enabled(&h.root), "omitted master enabled defaults to true");
}

#[tokio::test]
async fn w06_approval_and_session_boundaries_use_global_root_live_settings_only() {
    let h = Harness::start(true).await;
    let registry = h.root.require_service::<BindingRegistry>().unwrap();
    let graph = registry.verify().unwrap();
    for segments in LEAF_PATHS {
        let path = ConfigPath::new(segments.iter().copied()).unwrap();
        assert_eq!(
            graph.field_scope(&path),
            Some(FieldScope::Global),
            "approval boundary: FieldScope::Global never admits project-layer contributions"
        );
    }

    h.authority
        .propose_reload(&h.root, document_with_workspace_trust(custom_section()))
        .await
        .unwrap();
    // A session scope pinning the current snapshot observes pre-reload values only via `scope.config()`.
    let pinned_session = h.root.fork_pinned();
    assert_eq!(enabled_from_document(pinned_session.config().document()), true);
    assert_eq!(
        instruction_settings_from_document(pinned_session.config().document()),
        custom_settings()
    );

    // Master off plus different live instruction settings on the root store.
    h.authority
        .propose_reload(
            &h.root,
            document_with_workspace_trust(json!({
                "enabled": false,
                "instructions": {
                    "enabled": true,
                    "filenames": ["LIVE.md"],
                    "max_depth": 1,
                    "max_reference_depth": 2,
                    "max_chars": 1024
                }
            })),
        )
        .await
        .unwrap();

    let live = InstructionSettings {
        enabled: true,
        filenames: vec!["LIVE.md".to_string()],
        max_depth: 1,
        max_reference_depth: 2,
        max_chars: 1024,
    };
    assert!(!master_enabled(&h.root));
    assert_eq!(instruction_settings(&h.root), live);
    // Reading settings from a session scope still resolves live root ConfigStore::current(),
    // never the session-pinned snapshot.
    assert!(!master_enabled(&pinned_session));
    assert_eq!(instruction_settings(&pinned_session), live);
    assert_eq!(
        instruction_settings_from_document(pinned_session.config().document()),
        custom_settings(),
        "pinned session snapshot itself remains frozen at its captured boundary"
    );
}
