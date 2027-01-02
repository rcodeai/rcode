//! Private `config://` transaction CAS, token/epoch capture, and locked editor reuse
//! (`CFG-API-11`, `CFG-ACC-35..37`).
//!
//! The provider holds the shared loader transaction mutex for the whole commit settlement and
//! calls these helpers directly; they never acquire that mutex a second time and never emit an
//! operation identity, message, or activity completion.

use super::{VirtualFileRouteKind, VirtualFileTargetKey, VirtualFileTokenKind};
use crate::provenance::AcceptedProof;
use crate::transaction::OverlayEdit;
use crate::{lock, LoaderCore, Scope};
use rcode_config_contract::{EditOutcome, EditorError};
use rcode_core::{ConfigPath, ConfigSnapshot, CoreError};
use rcode_protocol::{FileOperation, VirtualFileExpected, VirtualFileVersion};
use std::sync::{Arc, Mutex};

/// Snapshot/proof/pending identity captured under the loader lock for one virtual read or commit
/// acceptance. `accepted` is `None` when no matching complete proof is available for the selected
/// snapshot; value-bearing callers must fail closed or withhold. The stable token is issued by
/// the provider through `virtual_file_token` under the same held guard.
pub(super) struct VirtualReadCapture {
    pub(super) selected: Arc<ConfigSnapshot>,
    pub(super) pending_paths: Vec<ConfigPath>,
    pub(super) accepted: Option<AcceptedProof>,
}

/// Accepted virtual-file put: the locked editor mutation outcome plus the stable readable token
/// for the target key at the post-acceptance epoch.
pub(super) struct VirtualCommitAcceptance {
    pub(super) outcome: EditOutcome,
    pub(super) version: VirtualFileVersion,
}

impl LoaderCore {
    /// Issues or reuses the one stable opaque token for `(current epoch, route, canonical key,
    /// kind)` (`CFG-API-11`). Never derived from configuration values or secret material.
    pub(crate) fn virtual_file_token(
        &self,
        route: VirtualFileRouteKind,
        canonical: &str,
        kind: VirtualFileTokenKind,
    ) -> VirtualFileVersion {
        self.virtual_file_token_for(&VirtualFileTargetKey::Global, route, canonical, kind)
    }

    /// Target-bound token issuance distinguishing Global from exact `(canonical_cwd, ProjectFile)`
    /// so project tokens can never replay across workspaces or project targets (`CFG-API-11`).
    pub(crate) fn virtual_file_token_for(
        &self,
        target: &VirtualFileTargetKey,
        route: VirtualFileRouteKind,
        canonical: &str,
        kind: VirtualFileTokenKind,
    ) -> VirtualFileVersion {
        self.virtual_file_token_with_binding(target, route, canonical, kind, None)
    }

    /// Issues a token additionally bound to one accepted project publication binding.
    pub(crate) fn virtual_file_token_with_binding(
        &self,
        target: &VirtualFileTargetKey,
        route: VirtualFileRouteKind,
        canonical: &str,
        kind: VirtualFileTokenKind,
        binding: Option<crate::workspace::editor::ProjectVfsBinding>,
    ) -> VirtualFileVersion {
        let mut state = lock(&self.state);
        state
            .virtual_files
            .issue_with_binding(target, route, canonical, kind, binding)
    }

    /// Issues or reuses the stable opaque `guides` read token bound to the exact composed public
    /// guide body, independent of unrelated configuration epoch advances (`CFG-API-11`).
    pub(crate) fn virtual_file_guide_token(&self, canonical: &str, body: &str) -> VirtualFileVersion {
        let mut state = lock(&self.state);
        state.virtual_files.issue_guide(canonical, body)
    }

    /// Prunes cached guide tokens to current verified public guide metadata keys (`CFG-API-11`).
    pub(crate) fn prune_guide_tokens(&self, active: &[String]) {
        let mut state = lock(&self.state);
        state.virtual_files.prune_guides(active);
    }

    /// Captures the selected accepted snapshot, Core-admitted pending set, and matching proof
    /// when available under the loader lock (`CFG-API-11`).
    pub(super) fn capture_virtual_read(
        &self,
        scope: &Scope,
        _route: VirtualFileRouteKind,
        _canonical: &str,
        _kind: VirtualFileTokenKind,
    ) -> Result<VirtualReadCapture, EditorError> {
        let store = scope.config_store();
        if !store.is_startup_frozen() {
            return Err(EditorError::SourceUnavailable);
        }
        let selected = store.current();
        let (identity_matches, pending_paths) = store
            .admit(|active| {
                (
                    std::ptr::eq(active, selected.as_ref()),
                    store.pending_restart_paths(),
                )
            })
            .map_err(map_capture_error)?;
        let pending_paths = if identity_matches {
            pending_paths
        } else {
            Vec::new()
        };
        let accepted = if identity_matches {
            self.capture_proof(&selected)
                .filter(|proof| proof.pending_matches_sampled(&pending_paths))
        } else {
            None
        };
        Ok(VirtualReadCapture {
            selected,
            pending_paths,
            accepted,
        })
    }

    /// Runs one conditional `values` `Put` under the caller's already-held transaction guard.
    ///
    /// The CAS check (expected token exists for this epoch, route/canonical key and intent kind
    /// match, and Edit tokens carry a current epoch safe readable projection proof; `Missing`
    /// rejected) completes before path admission, candidate validation, or publication. On
    /// acceptance the overlay replacement reuses the locked editor mutation path (which advances
    /// the accepted epoch and installs the accepted proof) and the stable readable
    /// post-acceptance token is issued for the canonical key; that token remains unauthorized
    /// for Edit CAS until a visible post-acceptance or later readable projection succeeds. Any
    /// rejection, conflict, cancellation, or terminal observer panic leaves the accepted epoch
    /// and prior tokens unchanged.
    pub(super) async fn commit_virtual_file_put(
        &self,
        scope: &Scope,
        route: VirtualFileRouteKind,
        canonical: &str,
        path: ConfigPath,
        intent: FileOperation,
        expected: VirtualFileExpected,
        value: toml::Value,
        conflicts: Arc<Mutex<Vec<String>>>,
    ) -> Result<VirtualCommitAcceptance, EditorError> {
        if route != VirtualFileRouteKind::Values {
            return Err(EditorError::InvalidPath);
        }
        let expected_kind = match intent {
            FileOperation::Write => VirtualFileTokenKind::BlindWrite,
            FileOperation::Edit => VirtualFileTokenKind::Readable,
            FileOperation::Read => return Err(EditorError::InvalidPath),
        };
        let VirtualFileExpected::Version(expected_version) = expected else {
            return Err(EditorError::Conflict);
        };
        {
            let state = lock(&self.state);
            if !state
                .virtual_files
                .verify_commit(
                    &VirtualFileTargetKey::Global,
                    &expected_version,
                    route,
                    canonical,
                    expected_kind,
                )
            {
                return Err(EditorError::Conflict);
            }
        }
        let outcome = self
            .update_editor(scope, path, Some(value), conflicts)
            .await?;
        let version = self.virtual_file_token(
            VirtualFileRouteKind::Values,
            canonical,
            VirtualFileTokenKind::Readable,
        );
        Ok(VirtualCommitAcceptance { outcome, version })
    }

    /// Runs one conditional `batch` blind `Put` under the caller's already-held transaction
    /// guard. All decoded entries stage on one overlay copy and produce one proposal; the
    /// post-acceptance blind batch token is issued at the new accepted epoch.
    pub(super) async fn commit_virtual_file_batch(
        &self,
        scope: &Scope,
        canonical: &str,
        intent: FileOperation,
        expected: VirtualFileExpected,
        entries: Vec<(ConfigPath, toml::Value)>,
        conflicts: Arc<Mutex<Vec<String>>>,
    ) -> Result<VirtualFileVersion, EditorError> {
        if intent != FileOperation::Write {
            return Err(EditorError::InvalidPath);
        }
        let VirtualFileExpected::Version(expected_version) = expected else {
            return Err(EditorError::Conflict);
        };
        {
            let state = lock(&self.state);
            if !state.virtual_files.verify_commit(
                &VirtualFileTargetKey::Global,
                &expected_version,
                VirtualFileRouteKind::Batch,
                canonical,
                VirtualFileTokenKind::BlindBatch,
            ) {
                return Err(EditorError::Conflict);
            }
        }
        let edits = entries
            .into_iter()
            .map(|(path, value)| OverlayEdit::set(path, value))
            .collect();
        self.apply_overlay_edits(scope, edits, conflicts).await?;
        Ok(self.virtual_file_token(
            VirtualFileRouteKind::Batch,
            canonical,
            VirtualFileTokenKind::BlindBatch,
        ))
    }
}

fn map_capture_error(error: CoreError) -> EditorError {
    match error {
        CoreError::ConfigObserverPanicked {
            observer_id,
            version,
        } => EditorError::TerminalObserverPanic {
            observer_id,
            effective_version: version,
        },
        CoreError::Cancelled => EditorError::Cancelled,
        CoreError::ConfigReloadRejected { reason } => EditorError::ValidationRejected(reason),
        _ => EditorError::SourceUnavailable,
    }
}

#[cfg(test)]
mod tests {
    use super::{VirtualFileRouteKind, VirtualFileTargetKey, VirtualFileTokenKind};
    use crate::{lock, LoaderCore};
    use rcode_config_contract::EditorError;
    use rcode_core::{ConfigDocument, ConfigPath, Scope};
    use rcode_protocol::{FileOperation, VirtualFileExpected};
    use std::sync::{Arc, Mutex};

    #[test]
    fn virtual_files_tokens_reuse_within_epoch_and_prune_on_acceptance() {
        let core = LoaderCore::new();
        let readable = core.virtual_file_token(
            VirtualFileRouteKind::Values,
            "demo.value",
            VirtualFileTokenKind::Readable,
        );
        let repeated = core.virtual_file_token(
            VirtualFileRouteKind::Values,
            "demo.value",
            VirtualFileTokenKind::Readable,
        );
        let blind = core.virtual_file_token(
            VirtualFileRouteKind::Values,
            "demo.value",
            VirtualFileTokenKind::BlindWrite,
        );
        let other_route = core.virtual_file_token(
            VirtualFileRouteKind::Definitions,
            "demo.value",
            VirtualFileTokenKind::Readable,
        );
        assert_eq!(readable, repeated);
        assert_ne!(readable, blind);
        assert_ne!(readable, other_route);

        lock(&core.state).virtual_files.advance_epoch();
        let next = core.virtual_file_token(
            VirtualFileRouteKind::Values,
            "demo.value",
            VirtualFileTokenKind::Readable,
        );
        assert_ne!(readable, next);
        assert_ne!(blind, next);
    }

    #[test]
    fn virtual_files_guide_tokens_follow_body_and_stay_bounded() {
        let core = LoaderCore::new();
        let first = core.virtual_file_guide_token("demo.guide", "composed body one");
        let repeated = core.virtual_file_guide_token("demo.guide", "composed body one");
        assert_eq!(first, repeated, "identical body reuses the guide token");
        let changed = core.virtual_file_guide_token("demo.guide", "composed body two");
        assert_ne!(first, changed, "changed public body invalidates the guide token");
        for index in 0..8 {
            let _ = core.virtual_file_guide_token("demo.guide", &format!("composed body {index}"));
        }
        let last = core.virtual_file_guide_token("demo.guide", "composed body 7");
        let repeated_last = core.virtual_file_guide_token("demo.guide", "composed body 7");
        assert_eq!(last, repeated_last);
        let entries = lock(&core.state).virtual_files.guide_entry_count();
        assert_eq!(entries, 1, "one bounded guide cache entry per canonical key");
        let other = core.virtual_file_guide_token("demo.other", "composed body 7");
        assert_ne!(last, other);
        let entries = lock(&core.state).virtual_files.guide_entry_count();
        assert_eq!(entries, 2);
        core.prune_guide_tokens(&["demo.guide".to_string()]);
        let entries = lock(&core.state).virtual_files.guide_entry_count();
        assert_eq!(entries, 1, "metadata pruning removes absent public guide keys");
    }

    #[test]
    fn virtual_files_guide_tokens_survive_epoch_advance_until_body_changes() {
        let core = LoaderCore::new();
        let token = core.virtual_file_guide_token("demo.guide", "composed public body");
        lock(&core.state).virtual_files.advance_epoch();
        let after_epoch = core.virtual_file_guide_token("demo.guide", "composed public body");
        assert_eq!(
            token, after_epoch,
            "unrelated configuration epoch advance keeps an unchanged guide body token"
        );
        let changed = core.virtual_file_guide_token("demo.guide", "composed public body v2");
        assert_ne!(
            after_epoch, changed,
            "changed public guide body still invalidates its token across epochs"
        );
        let entries = lock(&core.state).virtual_files.guide_entry_count();
        assert_eq!(entries, 1, "guide cache remains one bounded entry per public key");
    }

    #[tokio::test]
    async fn virtual_files_commit_rejects_missing_and_cross_intent_tokens_without_mutation() {
        let core = LoaderCore::new();
        let scope = Scope::new_root(ConfigDocument::new());
        let readable = core.virtual_file_token(
            VirtualFileRouteKind::Values,
            "demo.value",
            VirtualFileTokenKind::Readable,
        );
        let blind = core.virtual_file_token(
            VirtualFileRouteKind::Values,
            "demo.value",
            VirtualFileTokenKind::BlindWrite,
        );
        let path: ConfigPath = ConfigPath::new(["demo", "value"]).expect("valid path");
        let value = toml::Value::Boolean(true);

        let missing = core
            .commit_virtual_file_put(
                &scope,
                VirtualFileRouteKind::Values,
                "demo.value",
                path.clone(),
                FileOperation::Write,
                VirtualFileExpected::Missing,
                value.clone(),
                Arc::new(Mutex::new(Vec::new())),
            )
            .await;
        assert!(matches!(missing, Err(EditorError::Conflict)));

        let cross_intent = core
            .commit_virtual_file_put(
                &scope,
                VirtualFileRouteKind::Values,
                "demo.value",
                path.clone(),
                FileOperation::Edit,
                VirtualFileExpected::Version(blind.clone()),
                value.clone(),
                Arc::new(Mutex::new(Vec::new())),
            )
            .await;
        assert!(matches!(cross_intent, Err(EditorError::Conflict)));

        let wrong_kind = core
            .commit_virtual_file_put(
                &scope,
                VirtualFileRouteKind::Values,
                "demo.value",
                path,
                FileOperation::Write,
                VirtualFileExpected::Version(readable),
                value,
                Arc::new(Mutex::new(Vec::new())),
            )
            .await;
        assert!(matches!(wrong_kind, Err(EditorError::Conflict)));

        let state = lock(&core.state);
        assert!(state.virtual_files.verify(
            &VirtualFileTargetKey::Global,
            &blind,
            VirtualFileRouteKind::Values,
            "demo.value",
            VirtualFileTokenKind::BlindWrite
        ));
    }
}
