use super::{
    lock, merge, override_warning, ConfigReloadOutcome, CoreError, CoreResult, LoaderCore, Scope,
};
use rcode_config_contract::{ConfigOverrideSink, LowerConfig, OverrideOp, OverrideTarget};
use rcode_core::BoxFuture;
use std::sync::Arc;

impl ConfigOverrideSink for LoaderCore {
    fn apply(
        &self,
        owner: &str,
        ops: Vec<OverrideOp>,
    ) -> BoxFuture<'_, CoreResult<ConfigReloadOutcome>> {
        let owner = owner.to_owned();
        Box::pin(async move { self.apply_override_batch(&owner, ops).await })
    }
    fn apply_target(
        &self,
        owner: &str,
        target: OverrideTarget,
        ops: Vec<OverrideOp>,
    ) -> BoxFuture<'_, CoreResult<ConfigReloadOutcome>> {
        let owner = owner.to_owned();
        Box::pin(async move {
            match target {
                OverrideTarget::Global => self.apply_override_batch(&owner, ops).await,
                OverrideTarget::Workspace { canonical_cwd, layer } => {
                    super::workspace::overlay::apply_workspace_target(
                        self,
                        canonical_cwd,
                        layer,
                        &owner,
                        ops,
                    )
                    .await
                }
            }
        })
    }
    fn current_lower_config(&self) -> Option<Arc<LowerConfig>> {
        self.accepted_lower_sources()
            .map(|sources| Arc::clone(&sources.lower_config))
    }
}

impl LoaderCore {
    async fn apply_override_batch(
        &self,
        owner: &str,
        ops: Vec<OverrideOp>,
    ) -> CoreResult<ConfigReloadOutcome> {
        let permit = self
            .admit_programmatic_reload()
            .ok_or(CoreError::Cancelled)?;
        let scope = lock(&self.state)
            .scope
            .clone()
            .ok_or_else(|| {
                CoreError::Config(
                    "'config_loader' has not been initialized; initialize rcode before applying extension overrides"
                        .into(),
                )
            })?;
        preflight(&scope)?;

        let transaction = Arc::clone(&self.transaction).lock_owned().await;
        preflight(&scope)?;
        if ops.is_empty() {
            return Err(CoreError::Config(
                "extension override batch must not be empty; include at least one set or remove operation"
                    .to_string(),
            ));
        }
        let context = self.resolution_context()?;

        let lower_sources = self
            .accepted_lower_sources()
            .ok_or_else(|| {
                CoreError::Config(
                    "accepted configuration source is unavailable; reload the configuration before applying extension overrides"
                        .to_string(),
                )
            })?;
        let (
            active_path,
            source_available,
            desired_path,
            path_source,
            overlay,
            mut extension_overrides,
            command_cache,
        ) = {
            let state = lock(&self.state);
            (
                state.path.clone(),
                state
                    .accepted_source_observation
                    .as_ref()
                    .and_then(super::persistence::FileObservation::contents)
                    .is_some(),
                state.accepted_desired_path.clone(),
                state.accepted_path_source,
                state.overlay.clone(),
                state.extension_overrides.clone(),
                Arc::clone(&state.command_resolution_cache),
            )
        };
        if active_path.is_some() && !source_available {
            return Err(CoreError::Config(
                "accepted configuration source is unavailable; reload the configuration before applying extension overrides"
                    .to_string(),
            ));
        }

        let restart_paths = scope.config_store().restart_required_paths();
        extension_overrides
            .apply_runtime(owner, ops, &restart_paths)
            .map_err(|error| {
                CoreError::Config(super::extension_override_failure("runtime", owner, &error))
            })?;
        let sources = self
            .build_candidate_from_lower_sources(
                &lower_sources,
                desired_path.as_ref(),
                path_source,
                &overlay,
                &extension_overrides,
            )
            .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))?;
        let conflicts = sources.extension_conflicts;
        let proposal = self
            .propose_candidate(
                &scope,
                sources.document,
                sources.provenance,
                Some(&command_cache),
            )
            .await;
        let (outcome, reverted_paths, candidate_cache) = match proposal {
            Ok(proposal) => proposal,
            Err(error) => {
                drop(transaction);
                if !conflicts.is_empty() {
                    override_warning::publish(&scope, conflicts).await;
                }
                return Err(match error {
                    super::CandidateProposalError::CommandResolution(failure) => {
                        failure.into_core_error()
                    }
                    super::CandidateProposalError::Proposal(error) => error,
                });
            }
        };

        let candidate_cache =
            super::command_cache::CommandResolutionCache::preserve_reverted(
                command_cache.as_ref(),
                candidate_cache,
                &reverted_paths,
            );
        let settings = merge::loader_config_from(scope.config().document(), &context).ok();
        {
            let mut state = lock(&self.state);
            let owner_changed = state.extension_overrides != extension_overrides;
            state.extension_overrides = extension_overrides;
            if owner_changed {
                state.accepted_extension_generation =
                    state.accepted_extension_generation.wrapping_add(1);
                state.pending_save = None;
            }
            state.command_resolution_cache = Arc::new(candidate_cache);
            if let Some(settings) = settings {
                state.settings = settings;
            }
        }
        drop(transaction);
        if !conflicts.is_empty() {
            override_warning::publish(&scope, conflicts).await;
        }
        drop(permit);
        Ok(outcome)
    }
}

pub(super) fn preflight(scope: &Scope) -> CoreResult<()> {
    if let Some(error) = scope.config_store().terminal_error() {
        return Err(error);
    }
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if !scope.config_store().is_startup_frozen() {
        return Err(CoreError::ConfigStoreNotReady);
    }
    Ok(())
}
