use super::{LoaderCore, Scope};
use rcode_config_contract::{
    BindingRegistry, EditorError, EditorStatus, EvidenceSet, Inspection, InspectionUnavailable,
    OverrideHint, PendingObservation, PresentationBatch, PresentationEvidence, PresentationInput,
    PresentationRequest, PresentationView, SafePathCandidate, SaveStatus,
};
use rcode_core::{ConfigPath, CoreError};
use std::sync::Arc;

/// Parses exactly one TOML dotted-key expression into exact configuration segments.
/// (`CFG-API-09`, `CQC-API-03`)
pub(super) fn parse_editor_path(raw: &str) -> Result<ConfigPath, EditorError> {
    let keys = toml_edit::Key::parse(raw).map_err(|_| EditorError::InvalidPath)?;
    ConfigPath::new(keys.iter().map(|key| key.get())).map_err(|_| EditorError::InvalidPath)
}


impl LoaderCore {
    /// Presents the selected exact safe keys through one canonical batch dispatch.
    /// (`CFG-API-09`, `CQC-API-02`, `CFG-ACC-26`)
    pub(super) async fn inspect_editor(
        &self,
        scope: &Scope,
        path: Option<String>,
    ) -> Result<Inspection, EditorError> {
        let path = path.map(|path| parse_editor_path(&path)).transpose()?;
        let store = scope.config_store();
        if !store.is_startup_frozen() {
            return Err(EditorError::SourceUnavailable);
        }

        let (graph, metadata) = if let Some(registry) = scope.service::<BindingRegistry>() {
            let graph = registry
                .verify()
                .map_err(|_| EditorError::SourceUnavailable)?;
            let metadata = match path.as_ref() {
                Some(path) => registry
                    .presentation_for_path(path)
                    .map_err(|_| EditorError::SourceUnavailable)?
                    .into_iter()
                    .collect(),
                None => registry
                    .presentation_metadata()
                    .map_err(|_| EditorError::SourceUnavailable)?,
            };
            (graph, metadata)
        } else {
            let graph = BindingRegistry::new()
                .verify()
                .map_err(|_| EditorError::SourceUnavailable)?;
            (graph, Vec::new())
        };

        let selected = store.current();
        let (identity_matches, pending_paths) = store
            .admit(|active| {
                (
                    std::ptr::eq(active, selected.as_ref()),
                    store.pending_restart_paths(),
                )
            })
            .map_err(map_read_error)?;

        let selected_count = metadata.len();
        let mut entries = Vec::with_capacity(metadata.len());
        for metadata in metadata {
            let evidence = if identity_matches {
                match self.evidence_for(&selected, &metadata, &pending_paths) {
                    Some(fields) => PresentationEvidence::from_exact_view(
                        Arc::clone(&selected),
                        EvidenceSet::new(
                            fields,
                            Some(PendingObservation::from_core_admission(
                                Arc::clone(&selected),
                                pending_paths.clone(),
                            )),
                        ),
                    ),
                    None => PresentationEvidence::unknown(),
                }
            } else {
                PresentationEvidence::unknown()
            };
            let view = PresentationView::Effective;
            let input = PresentationInput::from_selected_view(
                view,
                Arc::clone(&selected),
                evidence,
            );
            entries.push((PresentationRequest { view, metadata }, input));
        }
        let batch = PresentationBatch::new(entries, graph).map_err(map_read_error)?;
        let rows = batch.dispatch(scope).await.map_err(map_read_error)?;
        let unavailable = match (selected_count, rows.len()) {
            (0, _) => Some(InspectionUnavailable::Unregistered),
            (selected, rendered) if rendered < selected => {
                Some(InspectionUnavailable::Withheld)
            }
            _ => None,
        };
        Ok(Inspection { rows, unavailable })
    }

    pub(super) fn status_editor(&self, scope: &Scope) -> Result<EditorStatus, EditorError> {
        let store = scope.config_store();
        let selected = store.current();
        let (effective_version, pending_paths, identity_matches) = store
            .admit(|active| {
                (
                    active.version,
                    store.pending_restart_paths(),
                    std::ptr::eq(active, selected.as_ref()),
                )
            })
            .map_err(map_read_error)?;

        let override_hint = if identity_matches {
            self.override_hint(&selected)
        } else {
            OverrideHint::Unknown
        };
        let save: SaveStatus = self.save_status();
        Ok(EditorStatus {
            effective_version,
            pending_paths,
            override_hint,
            save,
        })
    }

    pub(super) fn complete_editor_path(
        &self,
        scope: &Scope,
        prefix: &[String],
    ) -> Result<Vec<SafePathCandidate>, EditorError> {
        let Some(registry) = scope.service::<BindingRegistry>() else {
            return Ok(Vec::new());
        };
        let metadata = registry.presentation_metadata().unwrap_or_default();
        let mut candidates = Vec::with_capacity(metadata.len());
        for metadata in metadata {
            let key = *metadata.key();
            let segments = key.path().segments();
            if prefix.len() > segments.len()
                || !segments
                    .iter()
                    .zip(prefix)
                    .all(|(segment, prefix)| *segment == prefix)
            {
                continue;
            }
            let Ok(path) = key.path().to_core_path() else {
                continue;
            };
            candidates.push(SafePathCandidate {
                path,
                key,
                description: metadata.description(),
            });
        }
        Ok(candidates)
    }
}

fn map_read_error(error: CoreError) -> EditorError {
    match error {
        CoreError::ConfigObserverPanicked { observer_id, version } => {
            EditorError::TerminalObserverPanic {
                observer_id,
                effective_version: version,
            }
        }
        CoreError::Cancelled => EditorError::Cancelled,
        CoreError::ConfigReloadRejected { .. } => EditorError::ValidationRejected,
        _ => EditorError::SourceUnavailable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_config_contract::CONFIG_CONTRACT_PRESENTATION;
    use rcode_core::{ConfigDocument, ConfigPath, ConfigResolutionContext, HookOutcome};
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use crate::provenance::{
        CandidateProvenance, SnapshotParticipation, SnapshotProof, SourceLayer,
    };

    #[test]
    fn parses_equivalent_quoted_key_spellings() {
        let escaped = parse_editor_path(r#"providers."a\\b""#).expect("parse escaped key");
        let literal = parse_editor_path(r"providers.'a\b'").expect("parse literal key");
        assert_eq!(escaped, literal);
        assert_eq!(
            escaped.segments(),
            &["providers".to_owned(), "a\\b".to_owned()]
        );
    }

    #[test]
    fn quoted_dots_are_literal_and_unquoted_dots_are_nested() {
        let literal = parse_editor_path(r#"providers."a.b""#).expect("parse literal dot");
        let nested = parse_editor_path("providers.a.b").expect("parse nested path");
        assert_eq!(
            literal.segments(),
            &["providers".to_owned(), "a.b".to_owned()]
        );
        assert_eq!(
            nested.segments(),
            &[
                "providers".to_owned(),
                "a".to_owned(),
                "b".to_owned()
            ]
        );
        assert_ne!(literal, nested);
        assert_eq!(
            parse_editor_path("providers.'with spaces'")
                .expect("parse key with spaces")
                .segments(),
            &["providers".to_owned(), "with spaces".to_owned()]
        );
    }

    #[test]
    fn rejects_empty_invalid_and_trailing_path_content() {
        for raw in [
            "",
            ".",
            ".alpha",
            "alpha.",
            "alpha..beta",
            "alpha = 1",
            "alpha.beta = 1",
            "alpha = 1\nbeta = 2",
            "[alpha]",
        ] {
            assert_eq!(parse_editor_path(raw), Err(EditorError::InvalidPath));
        }
    }

    #[tokio::test]
    async fn read_helpers_fail_closed_without_registered_presentations() {
        let core = LoaderCore::new();
        let scope = Scope::new_root(ConfigDocument::new());
        scope
            .register_service(Arc::new(BindingRegistry::new()))
            .expect("register test binding registry");
        let calls = Arc::new(AtomicUsize::new(0));
        let hook_calls = Arc::clone(&calls);
        scope
            .hooks()
            .register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_scope, _batch| {
                let calls = Arc::clone(&hook_calls);
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(HookOutcome::Continue)
                })
            })
            .expect("register presentation hook");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");

        let inspection = core
            .inspect_editor(&scope, None)
            .await
            .expect("inspect without presentations");
        assert!(inspection.rows.is_empty());
        assert!(matches!(
            inspection.unavailable,
            Some(InspectionUnavailable::Unregistered)
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(core
            .complete_editor_path(&scope, &[])
            .expect("complete without presentations")
            .is_empty());
        let status = core.status_editor(&scope).expect("read empty editor status");
        assert_eq!(status.effective_version, 1);
        assert!(status.pending_paths.is_empty());
        assert_eq!(status.override_hint, OverrideHint::Unknown);
        assert_eq!(status.save.unsaved_entries, 0);
        assert_eq!(status.save.saved_but_masked_entries, 0);
        assert!(status.save.unsaved_paths.is_empty());
        assert!(status.save.saved_but_masked_paths.is_empty());
    }

    #[tokio::test]
    async fn inspect_marks_registered_rows_with_missing_evidence_withheld() {
        let core = LoaderCore::new();
        let scope = Scope::new_root(ConfigDocument::new());
        let registry = Arc::new(BindingRegistry::new());
        super::super::bindings::register(
            &registry,
            &ConfigResolutionContext::new(None),
        )
        .expect("register presentations");
        scope
            .register_service::<BindingRegistry>(registry)
            .expect("register binding registry");
        scope
            .hooks()
            .register(&CONFIG_CONTRACT_PRESENTATION, 0, |_scope, _batch| {
                Box::pin(async { Ok(HookOutcome::Continue) })
            })
            .expect("register presentation hook");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");

        let inspection = core
            .inspect_editor(&scope, None)
            .await
            .expect("inspect registered presentations");
        assert!(inspection.rows.is_empty());
        assert!(matches!(
            inspection.unavailable,
            Some(InspectionUnavailable::Withheld)
        ));
    }
    #[tokio::test]
    async fn admitted_pending_paths_withhold_matching_closure_on_same_snapshot() {
        let core = LoaderCore::new();
        let initial = serde_json::json!({"config_loader": {"path": "active.toml"}})
            .as_object()
            .expect("configuration is an object")
            .clone();
        let scope = Scope::new_root(initial.clone());
        let registry = Arc::new(BindingRegistry::new());
        super::super::bindings::register(
            &registry,
            &ConfigResolutionContext::new(None),
        )
        .expect("register config presentations");
        scope
            .register_service::<BindingRegistry>(Arc::clone(&registry))
            .expect("register binding registry");
        let pending_path =
            ConfigPath::new(vec!["config_loader".to_owned(), "path".to_owned()]).unwrap();
        scope
            .config_store()
            .declare_restart_required(pending_path.clone())
            .expect("declare restart path");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");

        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&initial, SourceLayer::File);
        provenance.matches_document(&initial);
        let selected = scope.config_store().current();
        let participation =
            SnapshotParticipation::from_provenance(Arc::clone(&selected), &provenance);
        {
            let mut state = super::super::lock(&core.state);
            state.scope = Some(scope.clone());
            state.proof = Some(SnapshotProof::new(Arc::clone(&selected), provenance));
            state.participation = Some(participation);
        }

        let desired = serde_json::json!({"config_loader": {"path": "pending.toml"}})
            .as_object()
            .expect("configuration is an object")
            .clone();
        let outcome = scope
            .config_store()
            .propose_reload(&scope, desired)
            .await
            .expect("pending-only Core proposal succeeds");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Partial);
        let selected_after = scope.config_store().current();
        assert!(Arc::ptr_eq(&selected, &selected_after));
        let (identity_matches, admitted_pending) = scope
            .config_store()
            .admit(|active| {
                (
                    std::ptr::eq(active, selected_after.as_ref()),
                    scope.config_store().pending_restart_paths(),
                )
            })
            .expect("admit active snapshot and pending paths");
        assert!(identity_matches);
        assert_eq!(admitted_pending, vec![pending_path.clone()]);

        let metadata = registry
            .presentation_for_path(&pending_path)
            .expect("query exact presentation")
            .into_iter()
            .next()
            .expect("registered path presentation");
        assert!(core
            .evidence_for(&selected_after, &metadata, &admitted_pending)
            .is_none());
    }


    #[test]
    fn status_lists_actual_unsaved_and_saved_but_masked_paths() {
        let core = LoaderCore::new();
        let scope = Scope::new_root(ConfigDocument::new());
        let unsaved = vec!["demo".to_owned(), "draft".to_owned()];
        let masked = vec!["demo".to_owned(), "masked".to_owned()];
        let mut saved_overlay = BTreeMap::new();
        saved_overlay.insert(
            masked.clone(),
            toml::Value::String("saved".to_owned()),
        );
        {
            let mut state = super::super::lock(&core.state);
            state
                .overlay
                .insert(unsaved.clone(), toml::Value::String("draft".to_owned()));
            state
                .overlay
                .insert(masked.clone(), toml::Value::String("saved".to_owned()));
            state.save_receipts.record_publication(
                &saved_overlay,
                &saved_overlay,
                &BTreeSet::from([masked.clone()]),
            );
        }

        let status = core.status_editor(&scope).expect("read overlay status");
        assert_eq!(status.save.unsaved_entries, 1);
        assert_eq!(status.save.saved_but_masked_entries, 1);
        assert_eq!(
            status.save.unsaved_paths,
            vec![ConfigPath::new(unsaved).unwrap()]
        );
        assert_eq!(
            status.save.saved_but_masked_paths,
            vec![ConfigPath::new(masked).unwrap()]
        );
    }
}
