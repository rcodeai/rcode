use super::{LoaderCore, Scope};
use crate::provenance::AcceptedProof;
pub(super) use rcode_config_contract::parse_editor_path;
use rcode_config_contract::{
    parse_editor_show_path, AuxiliaryRole, BindingRegistry, ConfigScope, Disclosure,
    EffectiveOrigin, EditorError, EditorStatus, EvidenceSet, InputSyntax, Inspection,
    InspectionUnavailable, MapKeyCompletion, NestedMemberInspection, OverrideHint,
    PendingObservation, PresentationBatch, PresentationEvidence, PresentationInput,
    PresentationMetadata, PresentationRequest, PresentationRow, PresentationView,
    SafePathCandidate, SaveStatus, SourcedConfigRead,
};
use rcode_core::{ConfigPath, ConfigSnapshot, CoreError};
use std::path::Path;
use std::sync::Arc;

/// Aggregates proven per-row effective origins without inventing provenance (`CQC-API-03`).
pub(super) fn inspection_origin(rows: &[PresentationRow]) -> Disclosure<EffectiveOrigin> {
    let mut origins = rows.iter().filter_map(|row| match row.effective_origin {
        Disclosure::Known(origin) => Some(origin),
        Disclosure::Withheld => None,
    });
    let Some(first) = origins.next() else {
        return Disclosure::Withheld;
    };
    if origins.any(|origin| origin != first) {
        Disclosure::Known(EffectiveOrigin::Mixed)
    } else {
        Disclosure::Known(first)
    }
}

fn unavailable_workspace_inspection(graph: &rcode_config_contract::BindingGraph, selector: &[String]) -> Inspection {
    Inspection {
        rows: Vec::new(),
        protected: graph.select_inventory_filtered(None, selector, |_| true),
        unavailable: Some(InspectionUnavailable::Unregistered),
        nested: None,
        effective_origin: Disclosure::Withheld,
    }
}

async fn canonical_workspace_cwd(raw: &Path) -> Option<std::path::PathBuf> {
    tokio::fs::canonicalize(raw).await.ok()
}

fn workspace_presentation_input(
    read: &SourcedConfigRead,
    metadata: &PresentationMetadata,
) -> PresentationInput {
    PresentationInput::from_selected_view(
        PresentationView::Effective,
        Arc::clone(read.snapshot()),
        read.evidence_for(metadata),
    )
}

/// Verifies the shared binding graph, treating an absent registry as the empty graph.
/// (`CQC-API-02`, `CFG-API-09`)
pub(super) fn verified_graph(
    scope: &Scope,
) -> Result<rcode_config_contract::BindingGraph, EditorError> {
    let graph = match scope.service::<BindingRegistry>() {
        Some(registry) => registry.verify(),
        None => BindingRegistry::new().verify(),
    };
    graph.map_err(|error| EditorError::ValidationRejected(error.diagnostic(super::NAMESPACE)))
}

/// Captures the accepted proof once and requires its pending set to match Core's sampled set.
/// (`CQC-API-02`, `CFG-API-09`)
fn capture_matching_proof(
    core: &LoaderCore,
    selected: &Arc<ConfigSnapshot>,
    pending_paths: &[ConfigPath],
) -> Option<AcceptedProof> {
    core.capture_proof(selected)
        .filter(|proof| proof.pending_matches_sampled(pending_paths))
}

/// Builds the canonical selected-`Effective` input for one exact key (`CQC-API-02`, `CFG-API-11`).
///
/// Shared by editor inspection and the `config://` released projection so both bind one
/// snapshot identity, the complete pending observation, and the same auxiliary evidence.
pub(super) fn presentation_input(
    selected: &Arc<ConfigSnapshot>,
    pending_paths: &[ConfigPath],
    metadata: &PresentationMetadata,
    accepted: Option<&AcceptedProof>,
    include_origin: bool,
) -> PresentationInput {
    let view = PresentationView::Effective;
    let evidence = match accepted.and_then(|proof| {
        proof.evidence_for(selected, metadata, pending_paths)
    }) {
        Some(fields) => {
            let pending = Some(PendingObservation::from_core_admission(
                Arc::clone(selected),
                pending_paths.to_vec(),
            ));
            if metadata.member_selection().is_some() {
                PresentationEvidence::from_member_selection(
                    Arc::clone(selected),
                    metadata,
                    view,
                    fields,
                    pending,
                )
            } else {
                PresentationEvidence::from_exact_view(
                    Arc::clone(selected),
                    EvidenceSet::new(fields, pending),
                )
            }
        }
        None => PresentationEvidence::unknown(),
    };
    let mut input = PresentationInput::from_selected_view(view, Arc::clone(selected), evidence);
    if let Some(proof) = accepted {
        if let Some(auxiliary) = proof.pending_auxiliary(selected, metadata, pending_paths) {
            input = input.with_auxiliary(AuxiliaryRole::Pending, auxiliary);
        }
        if include_origin {
            if let Some(auxiliary) = proof.origin_auxiliary(selected, metadata) {
                input = input.with_auxiliary(AuxiliaryRole::Origin, auxiliary);
            }
        }
    }
    input
}

impl LoaderCore {
    /// Presents the selected exact safe keys through one canonical batch dispatch.
    /// (`CFG-API-09`, `CQC-API-02`, `CFG-ACC-26`)
    pub(super) async fn inspect_editor(
        &self,
        scope: &Scope,
        path: Option<String>,
    ) -> Result<Inspection, EditorError> {
        let selector = path
            .map(|raw| parse_editor_show_path(&raw).map(|path| path.segments().to_vec()))
            .transpose()?
            .unwrap_or_default();
        let graph = verified_graph(scope)?;
        if !selector.is_empty() && graph.select_presentation_metadata(&selector).is_empty() {
            if let Some(ancestor) = nearest_ancestor(&graph, &selector) {
                let key = *ancestor.key();
                let depth = key.path().segments().len();
                let ancestor_path = key.path().segments().iter().map(|segment| (*segment).to_owned()).collect();
                let inspection = self.inspect_editor_selected(scope, ancestor_path, true).await?;
                return Ok(nested_inspection_from_ancestor(&selector, depth, key, inspection));
            }
        }
        self.inspect_editor_selected(scope, selector, false).await
    }

    /// Scoped inspection: `ConfigScope::Global` matches legacy root inspect; Workspace binds
    /// evidence to the published detached `SourcedConfigRead` (`CQC-API-03`, `CFG-API-09`).
    pub(super) async fn inspect_editor_scoped(
        &self,
        scope: &Scope,
        path: Option<String>,
        target_scope: ConfigScope,
    ) -> Result<Inspection, EditorError> {
        if matches!(target_scope, ConfigScope::Global) {
            return self.inspect_editor(scope, path).await;
        }
        let ConfigScope::Workspace { canonical_cwd } = target_scope else {
            return self.inspect_editor(scope, path).await;
        };
        let selector = path
            .map(|raw| parse_editor_show_path(&raw).map(|path| path.segments().to_vec()))
            .transpose()?
            .unwrap_or_default();
        let graph = verified_graph(scope)?;
        let Some(canonical) = canonical_workspace_cwd(&canonical_cwd).await else {
            return Ok(unavailable_workspace_inspection(&graph, &selector));
        };
        let Some(read) = crate::workspace::editor::active_workspace_read(self, &canonical) else {
            return Ok(unavailable_workspace_inspection(&graph, &selector));
        };
        if !selector.is_empty() && graph.select_presentation_metadata(&selector).is_empty() {
            if let Some(ancestor) = nearest_ancestor(&graph, &selector) {
                let key = *ancestor.key();
                let depth = key.path().segments().len();
                let ancestor_path = key.path().segments().iter().map(|segment| (*segment).to_owned()).collect();
                let inspection = self.inspect_workspace_read_selected(scope, &read, ancestor_path, true).await?;
                return Ok(nested_inspection_from_ancestor(&selector, depth, key, inspection));
            }
        }
        self.inspect_workspace_read_selected(scope, &read, selector, false).await
    }

    async fn inspect_workspace_read_selected(
        &self,
        scope: &Scope,
        read: &SourcedConfigRead,
        selector: Vec<String>,
        exact: bool,
    ) -> Result<Inspection, EditorError> {
        let graph = verified_graph(scope)?;
        let mut metadata = graph.select_presentation_metadata(&selector);
        if exact {
            metadata.retain(|entry| entry.key().path().segments() == selector.as_slice());
        }
        let protected = if exact {
            Vec::new()
        } else {
            graph.select_inventory_filtered(Some(read.snapshot().document()), &selector, |_| true)
        };
        let selected_count = metadata.len();
        let view = PresentationView::Effective;
        let entries = metadata
            .iter()
            .map(|metadata| {
                (
                    PresentationRequest { view, metadata: metadata.clone() },
                    workspace_presentation_input(read, metadata),
                )
            })
            .collect();
        let batch = PresentationBatch::new(entries, graph).map_err(map_read_error)?;
        let rows = batch.dispatch(scope).await.map_err(map_read_error)?;
        let effective_origin = inspection_origin(&rows);
        let unavailable = match (selected_count, rows.len()) {
            (0, _) => Some(InspectionUnavailable::Unregistered),
            (selected, rendered) if rendered < selected => {
                Some(InspectionUnavailable::Withheld)
            }
            _ => None,
        };
        Ok(Inspection {
            rows,
            protected,
            nested: None,
            unavailable,
            effective_origin,
        })
    }

    async fn inspect_editor_selected(
        &self,
        scope: &Scope,
        selector: Vec<String>,
        exact: bool,
    ) -> Result<Inspection, EditorError> {
        let store = scope.config_store();
        if !store.is_startup_frozen() {
            return Err(EditorError::SourceUnavailable);
        }

        let graph = verified_graph(scope)?;
        let mut metadata = graph.select_presentation_metadata(&selector);
        if exact {
            metadata.retain(|entry| entry.key().path().segments() == selector.as_slice());
        }

        let selected = store.current();
        let (identity_matches, pending_paths) = store
            .admit(|active| {
                (
                    std::ptr::eq(active, selected.as_ref()),
                    store.pending_restart_paths(),
                )
            })
            .map_err(map_read_error)?;
        let accepted = if identity_matches {
            capture_matching_proof(self, &selected, &pending_paths)
        } else {
            None
        };
        let protected = if exact {
            Vec::new()
        } else {
            graph.select_inventory_filtered(
                accepted.as_ref().map(|_| selected.document()),
                &selector,
                |path| {
                    accepted
                        .as_ref()
                        .is_some_and(|proof| proof.inventory_path_allowed(path))
                },
            )
        };

        let selected_count = metadata.len();
        let view = PresentationView::Effective;
        let mut entries = Vec::with_capacity(metadata.len());
        for metadata in metadata {
            let input = presentation_input(
                &selected,
                &pending_paths,
                &metadata,
                accepted.as_ref(),
                !exact,
            );
            entries.push((PresentationRequest { view, metadata }, input));
        }
        let batch = PresentationBatch::new(entries, graph).map_err(map_read_error)?;
        let rows = batch.dispatch(scope).await.map_err(map_read_error)?;
        let effective_origin = inspection_origin(&rows);
        let unavailable = match (selected_count, rows.len()) {
            (0, _) => Some(InspectionUnavailable::Unregistered),
            (selected, rendered) if rendered < selected => {
                Some(InspectionUnavailable::Withheld)
            }
            _ => None,
        };
        Ok(Inspection {
            rows,
            protected,
            nested: None,
            unavailable,
            effective_origin,
        })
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
        let graph = verified_graph(scope)?;

        let override_hint = if identity_matches {
            self.override_hint(&selected)
        } else {
            OverrideHint::Unknown
        };
        let pending_paths = pending_paths
            .into_iter()
            .filter(|path| graph.is_authorized_public_path(path))
            .collect();
        let mut save: SaveStatus = self.save_status();
        filter_save_status(&mut save, &graph);
        Ok(EditorStatus {
            effective_version,
            pending_paths,
            override_hint,
            save,
        })
    }

    pub(super) async fn status_editor_scoped(
        &self,
        scope: &Scope,
        target_scope: ConfigScope,
    ) -> Result<EditorStatus, EditorError> {
        if matches!(target_scope, ConfigScope::Global) {
            return self.status_editor(scope);
        }
        let ConfigScope::Workspace { canonical_cwd } = target_scope else {
            return self.status_editor(scope);
        };
        let canonical = canonical_workspace_cwd(&canonical_cwd)
            .await
            .ok_or(EditorError::SourceUnavailable)?;
        let read = crate::workspace::editor::active_workspace_read(self, &canonical)
            .ok_or(EditorError::SourceUnavailable)?;
        let mut save = crate::workspace::editor::project_status_save(self, &canonical)
            .ok_or(EditorError::SourceUnavailable)?;
        let graph = verified_graph(scope)?;
        filter_save_status(&mut save, &graph);
        Ok(EditorStatus {
            effective_version: read.snapshot().version(),
            pending_paths: Vec::new(),
            override_hint: OverrideHint::Unknown,
            save,
        })
    }

    pub(super) async fn complete_editor_path(
        &self,
        scope: &Scope,
        prefix: &[String],
    ) -> Result<Vec<SafePathCandidate>, EditorError> {
        let graph = verified_graph(scope)?;
        let mut candidates = static_path_candidates(&graph, prefix);
        for candidate in &mut candidates {
            if candidate.path.segments() != prefix
                || !matches!(candidate.syntax, Some(InputSyntax::Map(map))
                    if map.key_completion == MapKeyCompletion::ConfiguredIds)
            {
                continue;
            }
            if let Ok(inspection) = self.inspect_editor_selected(scope, prefix.to_vec(), true).await {
                enrich_configured_keys(candidate, inspection);
            }
        }
        Ok(candidates)
    }

    pub(super) async fn complete_editor_path_scoped(
        &self,
        scope: &Scope,
        prefix: &[String],
        target_scope: ConfigScope,
    ) -> Result<Vec<SafePathCandidate>, EditorError> {
        if matches!(target_scope, ConfigScope::Global) {
            return self.complete_editor_path(scope, prefix).await;
        }
        let ConfigScope::Workspace { canonical_cwd } = target_scope else {
            return self.complete_editor_path(scope, prefix).await;
        };
        let graph = verified_graph(scope)?;
        let mut candidates = static_path_candidates(&graph, prefix);
        let read = match canonical_workspace_cwd(&canonical_cwd).await {
            Some(canonical) => crate::workspace::editor::active_workspace_read(self, &canonical),
            None => None,
        };
        if let Some(read) = read {
            for candidate in &mut candidates {
                if candidate.path.segments() != prefix
                    || !matches!(candidate.syntax, Some(InputSyntax::Map(map))
                        if map.key_completion == MapKeyCompletion::ConfiguredIds)
                {
                    continue;
                }
                if let Ok(inspection) = self.inspect_workspace_read_selected(scope, &read, prefix.to_vec(), true).await {
                    enrich_configured_keys(candidate, inspection);
                }
            }
        }
        Ok(candidates)
    }
}

fn filter_save_status(save: &mut SaveStatus, graph: &rcode_config_contract::BindingGraph) {
    save.unsaved_paths
        .retain(|path| graph.is_authorized_public_path(path));
    save.saved_but_masked_paths
        .retain(|path| graph.is_authorized_public_path(path));
    save.unsaved_entries = save.unsaved_paths.len();
    save.saved_but_masked_entries = save.saved_but_masked_paths.len();
}

fn static_path_candidates(
    graph: &rcode_config_contract::BindingGraph,
    prefix: &[String],
) -> Vec<SafePathCandidate> {
    let mut candidates = Vec::new();
    for metadata in graph.select_presentation_metadata(prefix) {
        let key = *metadata.key();
        let Ok(path) = key.path().to_core_path() else {
            continue;
        };
        candidates.push(SafePathCandidate {
            path,
            key,
            syntax: metadata.syntax(),
            description: metadata.description(),
            configured_keys: Vec::new(),
        });
    }
    candidates
}

fn enrich_configured_keys(candidate: &mut SafePathCandidate, inspection: Inspection) {
    if let Some(Disclosure::Known(value)) = inspection.rows.into_iter()
        .find(|row| row.key == candidate.key)
        .map(|row| row.effective)
    {
        if let Some(entries) = value.table_entries() {
            candidate.configured_keys = entries.iter()
                .map(|(key, _)| key.to_string())
                .collect();
            candidate.configured_keys.sort_unstable();
            candidate.configured_keys.dedup();
        }
    }
}

fn nearest_ancestor(
    graph: &rcode_config_contract::BindingGraph,
    selector: &[String],
) -> Option<PresentationMetadata> {
    graph.select_presentation_metadata(&[])
        .into_iter()
        .filter(|metadata| {
            let path = metadata.key().path().segments();
            path.len() < selector.len()
                && path.iter().zip(selector).all(|(left, right)| *left == right.as_str())
        })
        .max_by_key(|metadata| metadata.key().path().segments().len())
}

fn nested_inspection_from_ancestor(
    selector: &[String],
    depth: usize,
    key: rcode_config_contract::PresentationKey,
    inspection: Inspection,
) -> Inspection {
    let withheld = |unavailable| Inspection {
        rows: Vec::new(),
        protected: Vec::new(),
        unavailable: Some(unavailable),
        nested: None,
        effective_origin: Disclosure::Withheld,
    };
    let Some(row) = inspection.rows.into_iter().find(|row| row.key == key) else {
        return withheld(InspectionUnavailable::Withheld);
    };
    let Disclosure::Known(value) = row.effective else {
        return withheld(InspectionUnavailable::Withheld);
    };
    let mut member = Some(&value);
    for segment in &selector[depth..] {
        member = member.and_then(|value| value.table_entries())
            .and_then(|entries| entries.iter().find(|(name, _)| name == segment))
            .map(|(_, value)| value);
    }
    let nested = member.map(|value| NestedMemberInspection {
        path: ConfigPath::new(selector.to_vec()).expect("parsed show path"),
        ancestor: key,
        value: value.clone(),
    });
    Inspection {
        rows: Vec::new(),
        protected: Vec::new(),
        unavailable: if nested.is_some() { None } else { Some(InspectionUnavailable::Unregistered) },
        nested,
        effective_origin: Disclosure::Withheld,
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
        CoreError::ConfigReloadRejected { reason } => {
            EditorError::ValidationRejected(reason)
        }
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
    fn workspace_inspection_origin_aggregates_only_proven_rows() {
        let mut workspace_flags = rcode_config_contract::SourceFlags::default();
        workspace_flags.project_local_temporary_overlay = true;
        let mut global_flags = rcode_config_contract::SourceFlags::default();
        global_flags.temporary_overlay = true;
        let key = PresentationRow::new(
            rcode_config_contract::PresentationKey::new(
                "demo.key",
                rcode_config_contract::FieldPath::new(&["demo"]),
            ),
            Disclosure::Withheld,
            Disclosure::Withheld,
            Disclosure::Withheld,
            Disclosure::Known(workspace_flags),
        );
        let row = |flags: rcode_config_contract::SourceFlags| {
            PresentationRow::new(
                key.key,
                Disclosure::Withheld,
                Disclosure::Withheld,
                Disclosure::Withheld,
                Disclosure::Known(flags),
            )
        };
        let global_row = row(global_flags);
        assert_eq!(
            super::inspection_origin(std::slice::from_ref(&key)),
            Disclosure::Known(EffectiveOrigin::Workspace)
        );
        assert_eq!(
            super::inspection_origin(&[key.clone(), global_row.clone()]),
            Disclosure::Known(EffectiveOrigin::Mixed)
        );
        assert_eq!(
            super::inspection_origin(&[global_row]),
            Disclosure::Known(EffectiveOrigin::Global)
        );
        assert_eq!(
            super::inspection_origin(&[]),
            Disclosure::Withheld
        );
    }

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
            .await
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

    // CFG-API-09: configured keys come only from the exact released Effective row.
    #[tokio::test]
    async fn completion_enriches_only_exact_released_opted_in_map() {
        use rcode_config_contract::{
            ApplyTiming, DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent,
            FieldDeclaration, FieldKey, FieldNull, FieldPath, MapKeySyntax, MapSyntax,
            OwnerDeclaration, PartialSection, PersistenceSensitivity, PresentationDeclaration,
            PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent, SectionNull,
            UnknownFields,
        };
        use std::sync::atomic::AtomicBool;

        const FIELD: FieldKey = FieldKey::new("providers");
        const FACT: FactKey<u32> = FactKey::new("demo.providers.fact");
        const KEY: PresentationKey = PresentationKey::new(
            "demo.providers", FieldPath::new(&["demo", "providers"]),
        );
        fn fact(
            _: &rcode_config_contract::Candidate<'_>,
            _: &rcode_config_contract::DeclaredInputs<'_>,
        ) -> rcode_core::CoreResult<u32> {
            Ok(1)
        }
        let core = LoaderCore::new();
        let initial = serde_json::json!({"demo": {"providers": {"raw-only": {}}}})
            .as_object().unwrap().clone();
        let scope = Scope::new_root(initial.clone());
        let registry = Arc::new(BindingRegistry::new());
        let owner = registry.register_owner(OwnerDeclaration::new(
            "demo", "demo", "demo.validate", SectionAbsent::Reject, SectionNull::Reject,
            PartialSection::RequireComplete, UnknownFields::Reject,
            vec![FieldDeclaration::new(
                FIELD, FieldPath::new(&["demo", "providers"]), FACT.id(), None,
                FieldAbsent::Required, FieldNull::Reject, ApplyTiming::Immediate, None,
                DisclosurePolicy::OwnerSafeProjection, PersistenceSensitivity::Ordinary,
            )],
        ));
        owner.register_fact(FactDeclaration::new(
            FACT, ConfigResolutionContext::new(None), [FIELD], [], fact,
        )).unwrap();
        owner.register_presentation(PresentationDeclaration::new(
            KEY, "configured providers", [FACT.id()], [FIELD],
        ).with_syntax(InputSyntax::Map(&MapSyntax {
            key: MapKeySyntax { non_empty: true, rule: None },
            value: InputSyntax::String,
            key_completion: MapKeyCompletion::ConfiguredIds,
            rule: None,
        }))).unwrap();
        scope.register_service::<BindingRegistry>(registry).unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(AtomicBool::new(true));
        let owner = Arc::new(owner);
        let hook_calls = Arc::clone(&calls);
        let hook_release = Arc::clone(&release);
        scope.hooks().register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_scope, batch| {
            let owner = Arc::clone(&owner);
            let calls = Arc::clone(&hook_calls);
            let release = Arc::clone(&hook_release);
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                if release.load(Ordering::SeqCst) {
                    batch.for_owner(&owner, |payload| {
                        let Some(_) = payload.evaluation(&owner, &KEY, &FACT)? else {
                            return Ok(());
                        };
                        let field = payload.request().metadata.field_closure().iter()
                            .find(|field| *field.key() == FIELD).unwrap();
                        let Disclosure::Known(source) = payload.evidence().source(field) else {
                            return Ok(());
                        };
                        payload.push(&owner, PresentationRow::new(
                            KEY, Disclosure::Known(None),
                            Disclosure::Known(SafeDisplayValue::inline_table(vec![
                                ("z".into(), SafeDisplayValue::string("one")),
                                ("a.b".into(), SafeDisplayValue::string("two")),
                            ])),
                            Disclosure::Known(ApplyTiming::Immediate), Disclosure::Known(source),
                        ))
                    })?;
                }
                Ok(HookOutcome::Continue)
            })
        }).unwrap();
        scope.config_store().freeze_startup().unwrap();
        let prefix = vec!["demo".to_owned(), "providers".to_owned()];

        let no_proof = core.complete_editor_path(&scope, &prefix).await.unwrap();
        assert!(no_proof[0].configured_keys.is_empty());
        let unavailable = core.inspect_editor(&scope, Some(r#"demo.providers."a.b""#.into())).await.unwrap();
        assert!(unavailable.nested.is_none());
        assert!(matches!(unavailable.unavailable, Some(InspectionUnavailable::Withheld)));

        let selected = scope.config_store().current();
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&initial, SourceLayer::File);
        provenance.matches_document(&initial);
        let participation =
            SnapshotParticipation::from_provenance(Arc::clone(&selected), &provenance);
        {
            let mut state = super::super::lock(&core.state);
            state.scope = Some(scope.clone());
            state.proof = Some(SnapshotProof::new(Arc::clone(&selected), provenance));
            state.participation = Some(participation);
        }
        let before = calls.load(Ordering::SeqCst);
        let above = core.complete_editor_path(&scope, &["demo".into()]).await.unwrap();
        assert!(above[0].configured_keys.is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), before);
        let below = core.complete_editor_path(&scope, &["demo".into(), "providers".into(), "a".into()]).await.unwrap();
        assert!(below.is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), before);
        let exact = core.complete_editor_path(&scope, &prefix).await.unwrap();
        assert_eq!(exact[0].configured_keys, vec!["a.b", "z"]);
        // CFG-ACC-40: literal dotted keys traverse only the released effective projection.
        let nested = core.inspect_editor(&scope, Some(r#"demo.providers."a.b"."#.into())).await.unwrap();
        assert!(nested.rows.is_empty() && nested.protected.is_empty());
        assert!(nested.unavailable.is_none());
        let member = nested.nested.unwrap();
        assert_eq!(member.path.segments(), &["demo", "providers", "a.b"]);
        assert_eq!(member.ancestor, KEY);
        assert_eq!(member.value.as_str(), r#""two""#);
        for path in ["demo.providers.raw-only", r#"demo.providers."a.b".child"#] {
            let missing = core.inspect_editor(&scope, Some(path.into())).await.unwrap();
            assert!(missing.nested.is_none());
            assert!(matches!(missing.unavailable, Some(InspectionUnavailable::Unregistered)));
        }
        let registered = core.inspect_editor(&scope, Some("demo.providers".into())).await.unwrap();
        assert!(registered.nested.is_none());
        assert_eq!(registered.rows.len(), 1);
        release.store(false, Ordering::SeqCst);
        let withheld = core.complete_editor_path(&scope, &prefix).await.unwrap();
        assert!(withheld[0].configured_keys.is_empty());
        assert_eq!(withheld[0].syntax, exact[0].syntax);
        let unavailable = core.inspect_editor(&scope, Some(r#"demo.providers."a.b""#.into())).await.unwrap();
        assert!(unavailable.nested.is_none());
        assert!(matches!(unavailable.unavailable, Some(InspectionUnavailable::Withheld)));
    }
    #[tokio::test]
    async fn inspect_inventory_uses_admitted_snapshot_names_and_selector() {
        use rcode_config_contract::ProtectedPathSegment::Key;

        let core = LoaderCore::new();
        let initial = serde_json::json!({
            "config_loader": {
                "path": "active.toml",
                "mystery": "SECRET-VALUE"
            },
            "unknown_root": {
                "secret": "SECRET-CHILD",
                "nested": {
                    "deeper": "SECRET-DEEPER"
                },
                "items": [
                    {"array_secret": "SECRET-ITEM"}
                ]
            }
        })
        .as_object()
        .expect("configuration is an object")
        .clone();
        let scope = Scope::new_root(initial.clone());
        let registry = Arc::new(BindingRegistry::new());
        super::super::bindings::register(&registry, &ConfigResolutionContext::new(None))
            .expect("register config presentations");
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
        let selected = scope.config_store().current();
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&initial, SourceLayer::File);
        provenance.matches_document(&initial);
        let participation =
            SnapshotParticipation::from_provenance(Arc::clone(&selected), &provenance);
        {
            let mut state = super::super::lock(&core.state);
            state.scope = Some(scope.clone());
            state.proof = Some(SnapshotProof::new(Arc::clone(&selected), provenance));
            state.participation = Some(participation);
        }

        let inspection = core
            .inspect_editor(&scope, None)
            .await
            .expect("inspect admitted inventory");
        let segments = |entry: &rcode_config_contract::ProtectedEntry| {
            entry.path.segments().to_vec()
        };
        assert!(inspection.protected.iter().any(|entry| {
            segments(entry)
                == vec![
                    Key("config_loader".to_string()),
                    Key("mystery".to_string()),
                ]
        }));
        assert!(inspection.protected.iter().any(|entry| {
            segments(entry) == vec![Key("unknown_root".to_string())]
        }));
        for expected in [
            vec![Key("unknown_root".to_string()), Key("secret".to_string())],
            vec![Key("unknown_root".to_string()), Key("nested".to_string())],
            vec![
                Key("unknown_root".to_string()),
                Key("nested".to_string()),
                Key("deeper".to_string()),
            ],
            vec![Key("unknown_root".to_string()), Key("items".to_string())],
            vec![
                Key("unknown_root".to_string()),
                Key("items".to_string()),
                rcode_config_contract::ProtectedPathSegment::Array,
                Key("array_secret".to_string()),
            ],
        ] {
            assert!(inspection.protected.iter().any(|entry| {
                segments(entry) == expected
            }));
        }
        let debug = format!("{:?}", inspection.protected);
        assert!(!debug.contains("SECRET-VALUE"));
        assert!(!debug.contains("SECRET-CHILD"));
        assert!(!debug.contains("SECRET-DEEPER"));
        assert!(!debug.contains("SECRET-ITEM"));

        let filtered = core
            .inspect_editor(&scope, Some("config_loader.path".to_string()))
            .await
            .expect("inspect filtered inventory");
        assert!(filtered.protected.iter().all(|entry| {
            entry
                .path
                .keys()
                .collect::<Vec<_>>()
                .starts_with(&["config_loader", "path"])
        }));
        assert!(!filtered.protected.iter().any(|entry| {
            segments(entry)
                == vec![
                    Key("config_loader".to_string()),
                    Key("mystery".to_string()),
                ]
                || segments(entry).first() == Some(&Key("unknown_root".to_string()))
        }));
    }

    #[tokio::test]
    async fn inspect_inventory_requires_accepted_proof_for_snapshot_names() {
        use rcode_config_contract::{
            ApplyTiming, DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent,
            FieldDeclaration, FieldKey, FieldNull, FieldPath, OwnerDeclaration, PartialSection,
            PersistenceSensitivity, ProtectedPathSegment::Key, SectionAbsent, SectionNull,
            UnknownFields,
        };
        fn constant_fact(
            _: &rcode_config_contract::Candidate<'_>,
            _: &rcode_config_contract::DeclaredInputs<'_>,
        ) -> rcode_core::CoreResult<u32> {
            Ok(7)
        }

        let core = LoaderCore::new();
        let initial = serde_json::json!({
            "demo": {"secret": "STATIC-SECRET", "public": "visible"},
            "unknown_root": {"snapshot_secret": "DYNAMIC-SECRET"}
        })
        .as_object()
        .expect("configuration is an object")
        .clone();
        let scope = Scope::new_root(initial);
        let registry = Arc::new(BindingRegistry::new());
        let field_key = FieldKey::new("secret");
        let fact_key = FactKey::<u32>::new("demo.secret.fact");
        let owner = registry.register_owner(OwnerDeclaration::new(
            "demo",
            "demo",
            "demo.validate",
            SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            vec![FieldDeclaration::new(
                field_key,
                FieldPath::new(&["demo", "secret"]),
                fact_key.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )
            .with_protected_name()],
        ));
        owner
            .register_fact(FactDeclaration::new(
                fact_key,
                ConfigResolutionContext::new(None),
                [field_key],
                [],
                constant_fact,
            ))
            .expect("register static protected fact");
        scope
            .register_service::<BindingRegistry>(registry)
            .expect("register test binding registry");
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
            .expect("inspect inventory without accepted proof");
        let segments = |entry: &rcode_config_contract::ProtectedEntry| {
            entry.path.segments().to_vec()
        };
        assert!(
            inspection.protected.iter().any(|entry| {
                segments(entry)
                    == vec![Key("demo".to_string()), Key("secret".to_string())]
            }),
            "static protected labels remain visible"
        );
        assert!(
            inspection
                .protected
                .iter()
                .all(|entry| entry.path.keys().next() != Some("unknown_root")),
            "snapshot-derived names are withheld without an exact accepted proof"
        );
    }

    #[tokio::test]
    async fn admitted_pending_paths_keep_effective_evidence_on_same_snapshot() {
        let core = LoaderCore::new();
        let initial = serde_json::json!({"config_loader": {"path": "active.toml"}})
            .as_object()
            .expect("configuration is an object")
            .clone();
        let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
        core.bind_source_authority(authority)
            .expect("bind test source authority");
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
        assert!(
            capture_matching_proof(&core, &selected, &[]).is_some(),
            "matching empty pending sets are accepted"
        );
        assert!(
            capture_matching_proof(&core, &selected, &[pending_path.clone()]).is_none(),
            "an empty accepted pending set must not pair with a non-empty sampled set"
        );

        let desired = serde_json::json!({"config_loader": {"path": "pending.toml"}})
            .as_object()
            .expect("configuration is an object")
            .clone();
        let mut desired_provenance = CandidateProvenance::default();
        desired_provenance.merge_layer(&desired, SourceLayer::File);
        desired_provenance.matches_document(&desired);
        let outcome = core
            .propose_attested(&scope, desired, desired_provenance)
            .await
            .expect("pending-only attested proposal succeeds");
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
        assert!(
            capture_matching_proof(&core, &selected_after, &admitted_pending).is_some(),
            "matching admitted pending sets pair the accepted proof"
        );
        assert!(
            capture_matching_proof(&core, &selected_after, &[]).is_none(),
            "a non-empty accepted pending set must not pair with an empty sampled set"
        );
        let captured = capture_matching_proof(&core, &selected_after, &admitted_pending)
            .expect("capture accepted proof once for inspection");
        assert!(
            captured
                .evidence_for(&selected_after, &metadata, &admitted_pending)
                .is_some(),
            "pending restart differences are auxiliary and do not withhold proven effective evidence"
        );
        let pending = captured
            .pending_auxiliary(&selected_after, &metadata, &admitted_pending)
            .expect("attested accepted desired view is available");
        match pending {
            rcode_config_contract::AuxiliaryInput::Proven { snapshot, .. } => {
                assert_eq!(snapshot.document()["config_loader"]["path"], "pending.toml");
            }
            rcode_config_contract::AuxiliaryInput::Absent => {
                panic!("admitted pending difference must have a proven desired view")
            }
        }
    }


    #[test]
    fn status_lists_only_authorized_public_paths_and_counts_visible_entries() {
        let core = LoaderCore::new();
        let scope = Scope::new_root(ConfigDocument::new());
        let registry = Arc::new(BindingRegistry::new());
        super::super::bindings::register(&registry, &ConfigResolutionContext::new(None))
            .expect("register test presentations");
        scope
            .register_service::<BindingRegistry>(registry)
            .expect("register binding registry");

        let unsaved_visible = vec!["config_loader".to_owned(), "watch_enabled".to_owned()];
        let unsaved_hidden = vec!["demo".to_owned(), "draft".to_owned()];
        let masked_visible = vec!["config_loader".to_owned(), "debounce_ms".to_owned()];
        let masked_hidden = vec!["demo".to_owned(), "masked".to_owned()];
        let mut saved_overlay = BTreeMap::new();
        saved_overlay.insert(masked_visible.clone(), toml::Value::Integer(347));
        saved_overlay.insert(
            masked_hidden.clone(),
            toml::Value::String("saved".to_owned()),
        );
        {
            let mut state = super::super::lock(&core.state);
            state
                .overlay
                .insert(unsaved_visible.clone(), toml::Value::Boolean(false));
            state
                .overlay
                .insert(unsaved_hidden, toml::Value::String("draft".to_owned()));
            state
                .overlay
                .insert(masked_visible.clone(), toml::Value::Integer(347));
            state
                .overlay
                .insert(masked_hidden.clone(), toml::Value::String("saved".to_owned()));
            state.save_receipts.record_publication(
                &saved_overlay,
                &saved_overlay,
                &BTreeSet::from([masked_visible.clone(), masked_hidden]),
            );
        }

        let status = core.status_editor(&scope).expect("read overlay status");
        assert_eq!(status.save.unsaved_entries, 1);
        assert_eq!(status.save.saved_but_masked_entries, 1);
        assert_eq!(
            status.save.unsaved_paths,
            vec![ConfigPath::new(unsaved_visible).unwrap()]
        );
        assert_eq!(
            status.save.saved_but_masked_paths,
            vec![ConfigPath::new(masked_visible).unwrap()]
        );
    }
}
