//! Prompt composition runtime data, cache epochs, trusted volatile tail projection, and
//! mid-epoch dynamic tool notices.
//!
//! Spec: AGT-API-11, SPM-API-03, PROTO-API-01, PROTO-API-04, PROTO-API-05

use crate::config::AgentRuntimeConfig;
use crate::prompt::{
    self, PromptInputs,
};
use rcode_core::{ConfigSnapshot, CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, project_tool_schema, tool_json_schema, AgentContextState, ContextProjection,
    DeferredToolMode, DeferredToolPresentationPolicy, DeferredToolSnapshot, DialogMessage,
    LlmProvider, LlmRequest, ModelSpec, NativeCompaction, NativeContinuationCapability,
    NativeContinuationDialect, NativeToolAppend, NativeToolSelection, ProjectedNativeToolSet,
    Role, SessionId, SessionMeta, ToolCacheEpoch, ToolDefinition, ToolOverlay, ToolRegistry,
    TurnState, WorkspacePolicy, DYNAMIC_TOOL_BRIDGE_NAME, VOLATILE_TAIL_KEY,
};
use rcode_system_prompt_contract::PromptSection;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

/// Per-iteration schema card cap for dynamic overlay additions.
pub(crate) const MAX_DYNAMIC_TOOL_SCHEMA_CARD_CHARS: usize = 16 * 1024;

/// Provider-facing label for projected volatile system notices.
pub(crate) const VOLATILE_NOTICE_LABEL: &str = "[Volatile runtime notice]";

/// Execution-relevant target identity for static-prefix and tool-epoch binding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedTarget {
    pub(crate) spec: ModelSpec,
    pub(crate) dialect: Option<NativeContinuationDialect>,
}

impl ResolvedTarget {
    pub(crate) fn physical(
        spec: ModelSpec,
        capability: Option<&NativeContinuationCapability>,
    ) -> Self {
        Self {
            spec,
            dialect: capability.map(|capability| capability.dialect),
        }
    }
}

/// Immutable pre-hook baseline fields for one fallback candidate.
pub(crate) struct PromptBaseline {
    pub(crate) pre_hook_static: Option<String>,
    pub(crate) pre_hook_target: ModelSpec,
    pub(crate) pre_hook_epoch: ToolCacheEpoch,
    pub(crate) system_prompt_edited: bool,
    pub(crate) tools_edited: bool,
}

/// Execution-bound prompt target retained only after successful candidate acceptance.
#[derive(Clone, Debug)]
pub(crate) struct BoundPromptTarget {
    pub(crate) target: ResolvedTarget,
    pub(crate) static_prefix: Option<String>,
    pub(crate) epoch: ToolCacheEpoch,
    pub(crate) turn_id: rcode_protocol::TurnId,
    pub(crate) projected_native: ProjectedNativeToolSet,
    /// Exact `(name, version, definition)` triples placed into `projected_native` on this target.
    pub(crate) projected_native_provenance: Vec<(String, u64, ToolDefinition)>,
    /// Exact `(name, version, definition)` triples accepted into the bound base epoch; retained
    /// independently of live `P` until the epoch changes so mode changes can recover placement.
    pub(crate) epoch_placement_provenance: Vec<(String, u64, ToolDefinition)>,
    pub(crate) native_tool_appends: Vec<NativeToolAppend>,
    /// Per retained ledger entry `(name, version)` provenance aligned with `native_tool_appends`.
    pub(crate) native_ledger_provenance: Vec<Vec<(String, u64)>>,
}

/// Successful real candidate acceptance payload.
#[derive(Clone, Debug)]
pub(crate) struct AcceptedPromptBinding {
    pub(crate) target: ResolvedTarget,
    pub(crate) static_prefix: Option<String>,
    pub(crate) epoch: ToolCacheEpoch,
    pub(crate) projected_native: ProjectedNativeToolSet,
    pub(crate) projected_native_provenance: Vec<(String, u64, ToolDefinition)>,
    pub(crate) epoch_placement_provenance: Vec<(String, u64, ToolDefinition)>,
    pub(crate) native_tool_appends: Vec<NativeToolAppend>,
    pub(crate) native_ledger_provenance: Vec<Vec<(String, u64)>>,
}

#[derive(Clone, Copy)]
struct ProjectionWitness {
    len: usize,
    digest: [u8; 32],
}

/// Per agent execution binding state (never shared between agents or targets).
pub(crate) struct PromptBindingState {
    next_epoch_id: u64,
    pub(crate) bound: Option<BoundPromptTarget>,
    seen_projection: Option<ProjectionWitness>,
    seen_native_digest: Option<[u8; 32]>,
}

/// Per-agent durable execution binding state retained across turns until a cold boundary.
pub(crate) struct AgentPromptBindings {
    pub(crate) inner: tokio::sync::Mutex<PromptBindingState>,
}

impl AgentPromptBindings {
    pub(crate) fn new() -> Self {
        Self {
            inner: tokio::sync::Mutex::new(PromptBindingState::new()),
        }
    }
}

impl PromptBindingState {
    pub(crate) fn new() -> Self {
        Self {
            next_epoch_id: 1,
            bound: None,
            seen_projection: None,
            seen_native_digest: None,
        }
    }

    /// Whether this binding reuses the agent's current accepted epoch rather than capturing a
    /// fresh boundary epoch for the candidate.
    pub(crate) fn is_reused_bound_epoch(&self, binding: &AcceptedPromptBinding) -> bool {
        self.bound.as_ref().is_some_and(|bound| {
            bound.target == binding.target
                && bound.epoch.epoch_id() == binding.epoch.epoch_id()
                && bound.epoch.registry_generation() == binding.epoch.registry_generation()
        })
    }

    pub(crate) fn has_seen_native(&self) -> bool {
        self.seen_native_digest.is_some()
    }

    /// Reports whether a context projection represents a compaction or rollover transition
    /// without advancing the stored witness.
    pub(crate) fn projection_transition(&self, projection: &ContextProjection) -> CoreResult<bool> {
        let native_digest = projection
            .native
            .as_ref()
            .map(native_projection_digest)
            .transpose()?;
        let native_transition = native_digest != self.seen_native_digest;
        let prefix_transition = match self.seen_projection {
            Some(witness) => {
                projection.messages.len() < witness.len
                    || projection_prefix_digest(&projection.messages[..witness.len])?
                        != witness.digest
            }
            None => false,
        };
        Ok(native_transition || prefix_transition)
    }

    /// Records the latest context projection and reports whether it represents an actual
    /// compaction or rollover transition rather than an already-stored layer or ordinary history
    /// growth.
    pub(crate) fn observe_projection(&mut self, projection: &ContextProjection) -> CoreResult<bool> {
        let native_digest = projection
            .native
            .as_ref()
            .map(native_projection_digest)
            .transpose()?;
        let native_transition = native_digest != self.seen_native_digest;
        let prefix_transition = match self.seen_projection {
            Some(witness) => {
                projection.messages.len() < witness.len
                    || projection_prefix_digest(&projection.messages[..witness.len])?
                        != witness.digest
            }
            None => false,
        };
        let current_digest = match self.seen_projection {
            Some(witness)
                if !prefix_transition && witness.len == projection.messages.len() =>
            {
                witness.digest
            }
            _ => projection_prefix_digest(&projection.messages)?,
        };
        self.seen_projection = Some(ProjectionWitness {
            len: projection.messages.len(),
            digest: current_digest,
        });
        self.seen_native_digest = native_digest;
        Ok(native_transition || prefix_transition)
    }

    pub(crate) fn allocate_epoch(
        &mut self,
        registry_generation: u64,
        definitions: &[ToolDefinition],
    ) -> CoreResult<ToolCacheEpoch> {
        let epoch_id = self.next_epoch_id;
        self.next_epoch_id = self.next_epoch_id.saturating_add(1);
        ToolCacheEpoch::new(epoch_id, registry_generation, definitions.to_vec())
    }

    /// Installs the accepted candidate's exact epoch and `P` together and retains its bound
    /// target and cumulative native append ledger (`AGT-API-11`, `PROTO-API-04/05`).
    pub(crate) fn bind(
        &mut self,
        turn_scope: &Scope,
        binding: AcceptedPromptBinding,
        turn_id: &rcode_protocol::TurnId,
    ) {
        let AcceptedPromptBinding {
            target,
            static_prefix,
            epoch,
            projected_native,
            projected_native_provenance,
            epoch_placement_provenance,
            native_tool_appends,
            native_ledger_provenance,
        } = binding;
        turn_scope.set_local(&keys::TOOL_CACHE_EPOCH, epoch.clone());
        turn_scope.set_local(&keys::TOOL_PROJECTED_NATIVE, projected_native.clone());
        self.bound = Some(BoundPromptTarget {
            target,
            static_prefix,
            epoch,
            turn_id: turn_id.clone(),
            projected_native,
            projected_native_provenance,
            epoch_placement_provenance,
            native_tool_appends,
            native_ledger_provenance,
        });
    }

    /// Returns previously accepted exact native-projected triples for this target lineage.
    pub(crate) fn prior_projected_native(
        &self,
        target: &ResolvedTarget,
    ) -> Vec<(String, u64, ToolDefinition)> {
        self.bound
            .as_ref()
            .filter(|bound| bound.target == *target)
            .map(|bound| bound.projected_native_provenance.clone())
            .unwrap_or_default()
    }

    /// Returns previous accepted base-epoch placement triples for this target lineage.
    pub(crate) fn prior_epoch_placement_provenance(
        &self,
        target: &ResolvedTarget,
    ) -> Vec<(String, u64, ToolDefinition)> {
        self.bound
            .as_ref()
            .filter(|bound| bound.target == *target)
            .map(|bound| bound.epoch_placement_provenance.clone())
            .unwrap_or_default()
    }

    /// Returns the previously bound epoch identity for this target lineage, if any.
    pub(crate) fn prior_bound_epoch_id(&self, target: &ResolvedTarget) -> Option<u64> {
        self.bound
            .as_ref()
            .filter(|bound| bound.target == *target)
            .map(|bound| bound.epoch.epoch_id())
    }

    /// Returns the trusted retained cumulative ledger (and provenance) for this exact bound
    /// target lineage; a different target lineage never inherits another target's ledger.
    pub(crate) fn prior_native_ledger(
        &self,
        target: &ResolvedTarget,
    ) -> (Vec<NativeToolAppend>, Vec<Vec<(String, u64)>>) {
        self.bound
            .as_ref()
            .filter(|bound| bound.target == *target)
            .map(|bound| {
                (
                    bound.native_tool_appends.clone(),
                    bound.native_ledger_provenance.clone(),
                )
            })
            .unwrap_or_default()
    }
}

/// Candidate-independent prompt/tool facts frozen at iteration start.
#[derive(Clone)]
pub(crate) struct PromptTurnData {
    pub(crate) session_id: SessionId,
    pub(crate) turn_id: rcode_protocol::TurnId,
    pub(crate) session_meta: Option<SessionMeta>,
    pub(crate) primary_model: ModelSpec,
    pub(crate) workspace_policy: Option<WorkspacePolicy>,
    pub(crate) pinned_config: Arc<ConfigSnapshot>,
    pub(crate) iteration: u32,
}

impl PromptTurnData {
    pub(crate) fn inputs<'a>(
        &'a self,
        scope: &'a Scope,
        agent: &'a AgentContextState,
        turn: &'a TurnState,
        active_model: Option<&'a ModelSpec>,
    ) -> PromptInputs<'a> {
        PromptInputs {
            scope,
            session_id: &self.session_id,
            session_meta: self.session_meta.as_ref(),
            agent,
            turn,
            primary_model: &self.primary_model,
            active_model,
            workspace_policy: self.workspace_policy.as_ref(),
            pinned_config: self.pinned_config.as_ref(),
            iteration: self.iteration,
        }
    }

    pub(crate) fn compose_static(
        &self,
        scope: &Scope,
        agent: &AgentContextState,
        turn: &TurnState,
        active_model: &ModelSpec,
        config: &AgentRuntimeConfig,
        effective_tools: &[ToolDefinition],
        legacy_prompt: Option<&str>,
    ) -> CoreResult<Option<String>> {
        let inputs = self.inputs(scope, agent, turn, Some(active_model));
        prompt::compose_static_prefix_with_tools(
            &inputs,
            config,
            legacy_prompt,
            effective_tools,
        )
    }

    pub(crate) fn compose_turn_volatile(
        &self,
        scope: &Scope,
        agent: &AgentContextState,
        turn: &TurnState,
        active_model: &ModelSpec,
        config: &AgentRuntimeConfig,
        effective_tools: &[ToolDefinition],
    ) -> CoreResult<Vec<PromptSection>> {
        let inputs = self.inputs(scope, agent, turn, Some(active_model));
        prompt::compose_turn_volatile(&inputs, config, effective_tools)
    }

    pub(crate) fn finalize_turn_volatile(
        &self,
        scope: &Scope,
        agent: &AgentContextState,
        turn: &TurnState,
        active_model: &ModelSpec,
        config: &AgentRuntimeConfig,
        initial_ids: &HashSet<String>,
        sections: Vec<PromptSection>,
    ) -> CoreResult<Vec<PromptSection>> {
        let inputs = self.inputs(scope, agent, turn, Some(active_model));
        prompt::finalize_turn_volatile(&inputs, config, initial_ids, sections)
    }
}

/// Frozen once-per-iteration prompt/tool input set shared by all fallback candidates.
pub(crate) struct IterationPromptState {
    pub(crate) turn: PromptTurnData,
    pub(crate) volatile_sections: Vec<PromptSection>,
    pub(crate) effective_tools: Vec<ToolDefinition>,
    pub(crate) registry_generation: u64,
    pub(crate) legacy_prompt: Option<String>,
}

fn projection_prefix_digest(messages: &[DialogMessage]) -> CoreResult<[u8; 32]> {
    let mut hasher = Sha256::new();
    for message in messages {
        let encoded = serde_json::to_vec(&(
            &message.id,
            &message.role,
            &message.content,
            &message.tool_calls,
            &message.tool_call_id,
        ))
        .map_err(|error| {
            CoreError::Config(format!(
                "cannot fingerprint context projection message: {error}"
            ))
        })?;
        hasher.update((encoded.len() as u64).to_be_bytes());
        hasher.update(&encoded);
    }
    Ok(hasher.finalize().into())
}

fn native_projection_digest(native: &NativeCompaction) -> CoreResult<[u8; 32]> {
    let encoded = serde_json::to_vec(native).map_err(|error| {
        CoreError::Config(format!(
            "cannot fingerprint native context compaction: {error}"
        ))
    })?;
    Ok(Sha256::digest(&encoded).into())
}

fn target_spec_key(spec: &ModelSpec) -> String {
    format!(
        "{}|{}|{}",
        spec.provider,
        spec.model,
        spec.thinking_level
            .as_ref()
            .map(|level| level.as_str())
            .unwrap_or("default")
    )
}

fn target_dialect_key(target: &ResolvedTarget) -> String {
    format!(
        "{}|{:?}",
        target_spec_key(&target.spec),
        target.dialect
    )
}

/// Resolves the final physical target's static prefix and exact tool epoch, reusing bound and
/// pre-hook baselines unless a cold-cache boundary requires a fresh epoch.
#[allow(clippy::too_many_arguments)]
pub(crate) fn resolve_final_prompt_binding(
    iteration: &IterationPromptState,
    config: &AgentRuntimeConfig,
    turn_scope: &Scope,
    agent: &AgentContextState,
    turn: &TurnState,
    baseline: &PromptBaseline,
    state: &mut PromptBindingState,
    final_target: &ResolvedTarget,
    cold_boundary: bool,
    epoch_tools: &[ToolDefinition],
    static_cache: &mut BTreeMap<String, Option<String>>,
    epoch_cache: &mut BTreeMap<String, ToolCacheEpoch>,
) -> CoreResult<AcceptedPromptBinding> {
    let bound_snapshot = state.bound.clone();
    let bound_target_matches = bound_snapshot
        .as_ref()
        .filter(|bound| bound.target == *final_target);
    let bound_static_matches = bound_target_matches
        .filter(|bound| bound.turn_id == iteration.turn.turn_id);
    let static_prefix = if let Some(bound) = bound_static_matches {
        bound.static_prefix.clone()
    } else if final_target.spec == baseline.pre_hook_target {
        baseline.pre_hook_static.clone()
    } else {
        let key = target_spec_key(&final_target.spec);
        if let Some(cached) = static_cache.get(&key) {
            cached.clone()
        } else {
            let live_agent = turn_scope
                .get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT)?
                .unwrap_or_else(|| agent.clone());
            let composed = iteration.turn.compose_static(
                turn_scope,
                &live_agent,
                turn,
                &final_target.spec,
                config,
                &iteration.effective_tools,
                iteration.legacy_prompt.as_deref(),
            )?;
            static_cache.insert(key, composed.clone());
            composed
        }
    };

    let epoch = if !cold_boundary {
        if let Some(bound) = bound_target_matches {
            bound.epoch.clone()
        } else if bound_snapshot.is_none() && final_target.spec == baseline.pre_hook_target {
            baseline.pre_hook_epoch.clone()
        } else {
            let key = target_dialect_key(final_target);
            if let Some(cached) = epoch_cache.get(&key) {
                cached.clone()
            } else {
                let epoch = state.allocate_epoch(iteration.registry_generation, epoch_tools)?;
                epoch_cache.insert(key, epoch.clone());
                epoch
            }
        }
    } else {
        let key = target_dialect_key(final_target);
        if let Some(cached) = epoch_cache.get(&key) {
            cached.clone()
        } else {
            let epoch = state.allocate_epoch(iteration.registry_generation, epoch_tools)?;
            epoch_cache.insert(key, epoch.clone());
            epoch
        }
    };

    let (native_tool_appends, native_ledger_provenance) =
        state.prior_native_ledger(final_target);
    Ok(AcceptedPromptBinding {
        target: final_target.clone(),
        static_prefix,
        epoch,
        projected_native: ProjectedNativeToolSet::new(Vec::new())?,
        projected_native_provenance: Vec::new(),
        epoch_placement_provenance: state.prior_epoch_placement_provenance(final_target),
        native_tool_appends,
        native_ledger_provenance,
    })
}

/// Reads `E_live` under this agent's own allowlist and merged `ToolOverlay` from one selection
/// and deferred snapshot, never widening child ceilings or mutating selections (`AGT-API-11`).
/// Returns the eligible selections and the pinned deferred snapshot used to sample them.
pub(crate) fn live_eligible_selections(
    scope: &Scope,
    session_id: &SessionId,
    agent: &AgentContextState,
    overlay: &ToolOverlay,
) -> CoreResult<(Vec<NativeToolSelection>, Option<DeferredToolSnapshot>)> {
    let (Some(deferred), Some(selections)) = (
        scope.get_inherited(&keys::TOOL_DEFERRED)?,
        scope.get_inherited(&keys::NATIVE_TOOL_SELECTIONS)?,
    ) else {
        return Ok((Vec::new(), None));
    };
    if selections.session_id() != session_id {
        return Ok((Vec::new(), None));
    }
    let Some(registry) = scope.service::<ToolRegistry>() else {
        return Ok((Vec::new(), None));
    };
    let live_agent = scope
        .get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT)?
        .unwrap_or_else(|| agent.clone());
    let def_snap = deferred.snapshot_for_scope(scope);
    let sel_snap = selections.snapshot();
    let eligible = sel_snap
        .resolve_eligible(
            &registry,
            &def_snap,
            overlay,
            live_agent.allowed_tools.as_deref(),
        )
        .into_iter()
        .filter(|selection| selection.name() != DYNAMIC_TOOL_BRIDGE_NAME)
        .collect();
    Ok((eligible, Some(def_snap)))
}

/// Per-candidate inputs for deferred-selection volatile cards (`AGT-API-11`).
pub(crate) struct DeferredTailInput<'a> {
    pub(crate) eligible: &'a [NativeToolSelection],
    pub(crate) projected_native: &'a ProjectedNativeToolSet,
    /// Active prior-ledger names; ineligible ones get one factual non-availability notice.
    pub(crate) previously_projected: &'a [String],
    /// When the candidate proposes a NEW tail-boundary append block, omit direct-native hint
    /// cards so an otherwise-empty volatile tail remains placeable after the protected block.
    pub(crate) suppress_native_hints: bool,
}

fn volatile_message(content: String, timestamp_ms: u64) -> DialogMessage {
    let mut message = DialogMessage::system(content, timestamp_ms);
    message.extra.insert(VOLATILE_TAIL_KEY.to_string(), Value::Bool(true));
    message
}

fn allowlist_permits(allowlist: Option<&[String]>, name: &str) -> bool {
    match allowlist {
        None => true,
        Some(allowed) => allowed.iter().any(|entry| entry == name),
    }
}

/// Builds the trusted non-canonical volatile tail for one provider dispatch.
///
/// Prompt sections come only from the runtime-owned iteration snapshot. Mid-epoch tool removal
/// and dynamic-overlay addition notices are re-evaluated from live scope state on every call.
pub(crate) fn build_tail_messages(
    iteration: &IterationPromptState,
    scope: &Scope,
    agent: &AgentContextState,
    selected_epoch: &ToolCacheEpoch,
    turn_started_ms: u64,
    deferred: Option<&DeferredTailInput<'_>>,
) -> CoreResult<Vec<DialogMessage>> {
    let mut tail = Vec::new();
    for section in &iteration.volatile_sections {
        tail.push(volatile_message(
            section.content.clone(),
            turn_started_ms,
        ));
    }
    let Some(registry) = scope.service::<ToolRegistry>() else {
        return Ok(tail);
    };
    let overlay = ToolOverlay::merge_inherited(scope)?;
    let live_agent = scope
        .get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT)?
        .unwrap_or_else(|| agent.clone());
    let allowlist = live_agent.allowed_tools.as_deref();

    append_unavailable_notices(
        &mut tail,
        &registry,
        scope,
        allowlist,
        &overlay,
        selected_epoch,
        turn_started_ms,
        deferred,
    );

    let mut card_chars = 0_usize;
    let overlay_bridge_available = selected_epoch.contains_name(DYNAMIC_TOOL_BRIDGE_NAME)
        && registry
            .resolve_effective_tool(
                scope,
                allowlist,
                &overlay,
                DYNAMIC_TOOL_BRIDGE_NAME,
            )
            .is_some();
    if overlay_bridge_available {
        for (name, entry) in overlay.added() {
            if selected_epoch.contains_name(name)
                || registry.is_reserved(name)
                || !allowlist_permits(allowlist, name)
            {
                continue;
            }
            let _ = entry;
            let Some((_tool, definition)) =
                registry.resolve_effective_tool(scope, allowlist, &overlay, name)
            else {
                continue;
            };
            let mut schema = tool_json_schema(&definition);
            if _tool.requires_description() {
                schema = project_tool_schema(&schema, true);
            }
            let schema_json = serde_json::to_string(&schema).map_err(|error| {
                CoreError::Config(format!("cannot serialize dynamic tool schema: {error}"))
            })?;
            let content = format!(
                "Tool '{name}' is available through dynamic_tool with schema:\n{schema_json}"
            );
            let chars = content.chars().count();
            if chars > MAX_DYNAMIC_TOOL_SCHEMA_CARD_CHARS
                || card_chars.saturating_add(chars) > MAX_DYNAMIC_TOOL_SCHEMA_CARD_CHARS
            {
                continue;
            }
            card_chars += chars;
            tail.push(volatile_message(content, turn_started_ms));
        }
    }

    if let Some(input) = deferred {
        append_deferred_cards(
            &mut tail,
            scope,
            agent,
            selected_epoch,
            turn_started_ms,
            input,
            card_chars,
        )?;
    }
    Ok(tail)
}

/// Emits existing concise factual non-availability notices for epoch tools unavailable in the
/// effective tool set and ineligible previously projected deferred selections (`AGT-API-11`).
fn append_unavailable_notices(
    tail: &mut Vec<DialogMessage>,
    registry: &ToolRegistry,
    scope: &Scope,
    allowlist: Option<&[String]>,
    overlay: &ToolOverlay,
    selected_epoch: &ToolCacheEpoch,
    turn_started_ms: u64,
    deferred: Option<&DeferredTailInput<'_>>,
) {
    let mut unavailable: std::collections::HashSet<String> = std::collections::HashSet::new();
    for definition in selected_epoch.definitions() {
        // Eligible selected deferred tools are projected via P/ledger/bridge, never direct
        // registry resolution; their route-specific cards own availability notice.
        if deferred.is_some_and(|input| {
            input
                .eligible
                .iter()
                .any(|selection| selection.name() == definition.name)
        }) {
            continue;
        }
        if registry
            .resolve_effective_tool(scope, allowlist, overlay, &definition.name)
            .is_none()
        {
            unavailable.insert(definition.name.clone());
            tail.push(volatile_message(
                format!(
                    "Tool '{}' is no longer available for execution.",
                    definition.name
                ),
                turn_started_ms,
            ));
        }
    }
    if let Some(input) = deferred {
        let mut stale: Vec<String> = input
            .previously_projected
            .iter()
            .filter(|name| {
                !input
                    .eligible
                    .iter()
                    .any(|selection| selection.name() == name.as_str())
                    && !unavailable.contains(name.as_str())
            })
            .cloned()
            .collect();
        stale.sort();
        stale.dedup();
        for name in stale {
            unavailable.insert(name.clone());
            tail.push(volatile_message(
                format!("Tool '{name}' is no longer available for execution."),
                turn_started_ms,
            ));
        }
    }
}

/// Renders route-specific deferred cards after hooks on noncanonical volatile tail messages
/// (`AGT-API-11`, `MCP-API-04` cross-owner presentation rules).
fn append_deferred_cards(
    tail: &mut Vec<DialogMessage>,
    scope: &Scope,
    agent: &AgentContextState,
    selected_epoch: &ToolCacheEpoch,
    turn_started_ms: u64,
    input: &DeferredTailInput<'_>,
    mut card_chars: usize,
) -> CoreResult<()> {
    let Some(registry) = scope.service::<ToolRegistry>() else {
        return Ok(());
    };
    let overlay = ToolOverlay::merge_inherited(scope)?;
    let live_agent = scope
        .get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT)?
        .unwrap_or_else(|| agent.clone());
    let allowlist = live_agent.allowed_tools.as_deref();
    let policy: Option<Arc<dyn DeferredToolPresentationPolicy>> =
        scope.service::<dyn DeferredToolPresentationPolicy>();
    let def_snap = scope
        .get_inherited(&keys::TOOL_DEFERRED)?
        .map(|set| set.snapshot_for_scope(scope));
    for selection in input.eligible {
        let name = selection.name();
        let mode = policy
            .as_deref()
            .map_or(DeferredToolMode::Auto, |policy| {
                policy.tool_mode_for_scope(scope, name)
            })
            .effective(input.projected_native.native_append_supported());
        let in_candidate_native = mode != DeferredToolMode::Dynamic
            && input
                .projected_native
                .get(name)
                .is_some_and(|projected| {
                    projected.version() == selection.version()
                        && projected.definition() == selection.definition()
                });

        let mut bridge_tool = None;
        if mode != DeferredToolMode::Native
            && selected_epoch.contains_name(DYNAMIC_TOOL_BRIDGE_NAME)
            && registry.is_reserved(DYNAMIC_TOOL_BRIDGE_NAME)
            && !overlay.is_hidden(DYNAMIC_TOOL_BRIDGE_NAME)
            && allowlist_permits(allowlist, DYNAMIC_TOOL_BRIDGE_NAME)
        {
            if let Some((resolved_bridge, _)) = registry.resolve_effective_tool(
                scope,
                allowlist,
                &overlay,
                DYNAMIC_TOOL_BRIDGE_NAME,
            ) {
                if registry
                    .get(DYNAMIC_TOOL_BRIDGE_NAME)
                    .is_some_and(|registered| Arc::ptr_eq(&registered, &resolved_bridge))
                {
                    bridge_tool = Some(resolved_bridge);
                }
            }
        }
        let bridge_available = bridge_tool.is_some()
            && !overlay.is_hidden(name)
            && allowlist_permits(allowlist, name)
            && !selected_epoch.contains_name(name)
            && input.projected_native.get(name).is_none();

        let content = if in_candidate_native {
            if input.suppress_native_hints {
                continue;
            }
            // Branch (1): native on this candidate — no inline schema or bridge instructions.
            Some(format!(
                "Selected tool '{name}' is available natively on this dispatch: invoke '{name}' directly with arguments matching its definition."
            ))
        } else if matches!(mode, DeferredToolMode::Dynamic | DeferredToolMode::Auto)
            && bridge_available
        {
            // Branch (2): bridge-eligible — full pinned schema plus dynamic_tool usage, or a
            // whole-schema omission budget fallback citing the typed `schema_ref()` verbatim.
            let requires_description = def_snap
                .as_ref()
                .and_then(|snapshot| snapshot.get(name))
                .map(|declaration| declaration.tool().requires_description())
                .unwrap_or(false);
            let mut schema = tool_json_schema(selection.definition());
            if requires_description {
                schema = project_tool_schema(&schema, true);
            }
            let schema_json = serde_json::to_string(&schema).map_err(|error| {
                CoreError::Config(format!("cannot serialize deferred tool schema: {error}"))
            })?;
            let usage = format!("{{\"name\":\"{name}\",\"arguments\":{{}}}}");
            let full = format!(
                "Selected tool '{name}' is available through dynamic_tool. Call dynamic_tool with {usage} (matching this schema):\n{schema_json}"
            );
            if fits_whole_card(&full, card_chars) {
                card_chars += full.chars().count();
                tail.push(volatile_message(full, turn_started_ms));
                continue;
            }
            match selection.schema_ref() {
                Some(uri) => Some(format!(
                    "Selected tool '{name}' is available through dynamic_tool with {usage}. Inline definition omitted for budget; inspect it with nonselecting paged reads of '{uri}' before calling."
                )),
                None => Some(format!(
                    "Selected tool '{name}' is available through dynamic_tool with {usage}. Inline definition omitted for budget; inspect it with nonselecting paged reads before calling."
                )),
            }
        } else {
            // Branch (3): native pending or bridge unavailable — waiting-only, no schema or bridge template.
            let reason = if mode == DeferredToolMode::Native {
                "pending safe native placement"
            } else {
                "its eligible invocation route is currently unavailable"
            };
            let base = format!(
                "Selected tool '{name}' is selected but NOT callable yet on this dispatch ({reason}). Do not invoke it by name or through another route yet."
            );
            match selection.schema_ref() {
                Some(uri) => Some(format!(
                    "{base} For nonselecting inspection, read '{uri}' with paged selectors."
                )),
                None => Some(base),
            }
        };
        let Some(content) = content else { continue };
        if fits_whole_card(&content, card_chars) {
            card_chars += content.chars().count();
            tail.push(volatile_message(content, turn_started_ms));
        }
    }
    Ok(())
}

fn fits_whole_card(content: &str, accumulated_chars: usize) -> bool {
    let chars = content.chars().count();
    chars <= MAX_DYNAMIC_TOOL_SCHEMA_CARD_CHARS
        && accumulated_chars.saturating_add(chars) <= MAX_DYNAMIC_TOOL_SCHEMA_CARD_CHARS
}

/// Builds the provider-facing request copy with canonical projection and the trusted tail.
///
/// The canonical request remains untouched. Non-positional providers project lingering volatile
/// `Role::System` notices into labelled tail user notices without hoisting them into
/// `system_prompt`.
pub(crate) fn projected_provider_request(
    provider: &dyn LlmProvider,
    canonical: &LlmRequest,
    tail: &[DialogMessage],
) -> Option<LlmRequest> {
    let canonical_needs_projection = !provider.positional_system_injection()
        && canonical.messages.iter().any(|message| {
            crate::injection_projection::canonical_system_injection(message).is_some()
        });
    if !canonical_needs_projection && tail.is_empty() {
        return None;
    }
    let mut projected = canonical.clone();
    if canonical_needs_projection {
        crate::injection_projection::project(provider, &mut projected);
    }
    if !provider.positional_system_injection() {
        for message in tail {
            let mut message = message.clone();
            if message.role == Role::System {
                message.role = Role::User;
                message.content = format!("{VOLATILE_NOTICE_LABEL}\n{}", message.content);
            }
            projected.messages.push(message);
        }
    } else {
        projected.messages.extend_from_slice(tail);
    }
    Some(projected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{
        ContextMode, DeferredToolDeclaration, DeferredToolSet, NativeToolSelections, ParamType,
        ParameterSpec, Tool, ToolVisibility,
    };
    use std::collections::BTreeMap;

    struct StubTool {
        definition: ToolDefinition,
    }

    #[async_trait::async_trait]
    impl Tool for StubTool {
        fn definition(&self) -> ToolDefinition {
            self.definition.clone()
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _workspace_policy: &WorkspacePolicy,
            _args: serde_json::Map<String, Value>,
        ) -> CoreResult<String> {
            Ok("ok".to_string())
        }
    }

    fn stub_tool(name: &str) -> Arc<dyn Tool> {
        Arc::new(StubTool {
            definition: ToolDefinition {
                name: name.to_string(),
                description: format!("Description of {name}"),
                parameters: Vec::new(),
                raw_json_schema: None,
            },
        })
    }

    fn agent_state(session_id: &SessionId, allowlist: Option<Vec<String>>) -> AgentContextState {
        AgentContextState {
            session_id: session_id.clone(),
            agent_id: rcode_protocol::AgentId("agent-1".to_string()),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            role: None,
            allowed_tools: allowlist,
        }
    }

    struct MapPolicy {
        modes: BTreeMap<String, DeferredToolMode>,
    }

    impl DeferredToolPresentationPolicy for MapPolicy {
        fn tool_mode(&self, deferred_name: &str) -> DeferredToolMode {
            self.modes
                .get(deferred_name)
                .copied()
                .unwrap_or(DeferredToolMode::Auto)
        }

        fn always_show_schema(&self) -> bool {
            true
        }
    }

    #[test]
    fn agt_acc_43_selection_session_scope_inheritance_and_child_filters() {
        let root = Scope::new_root(Default::default());
        let session_id = SessionId::new("session-selection");
        let deferred = DeferredToolSet::new();
        root.set_local(&keys::TOOL_DEFERRED, deferred.clone());
        let registry = Arc::new(ToolRegistry::new());
        root.register_service::<ToolRegistry>(registry.clone())
            .unwrap();

        let session_scope = root.fork();
        session_scope.set_local(
            &keys::NATIVE_TOOL_SELECTIONS,
            NativeToolSelections::new(session_id.clone()),
        );
        let handle: NativeToolSelections = session_scope
            .get_local(&keys::NATIVE_TOOL_SELECTIONS)
            .unwrap()
            .unwrap();
        assert!(handle.session_id() == &session_id);

        let search_tool = stub_tool("mcp_search");
        let declaration =
            DeferredToolDeclaration::new(search_tool.clone(), search_tool.definition())
                .unwrap();
        let owner = deferred.create_owner();
        deferred
            .replace_owner(&registry, &owner, vec![declaration.clone()])
            .unwrap();
        handle
            .select(&declaration, Some("mcp://schemas/ref-1".to_string()))
            .unwrap();
        // Missing-only install preserves the same live Session Scope handle.
        if session_scope
            .get_local::<NativeToolSelections>(&keys::NATIVE_TOOL_SELECTIONS)
            .unwrap()
            .is_none()
        {
            panic!("live session scope lost its selection handle");
        }

        let child_scope = session_scope.fork();
        let child_agent = agent_state(&session_id, Some(vec!["other".to_string()]));
        child_scope.set_local(&keys::AGENT_CONTEXT, child_agent.clone());
        // Handle is inherited from Session Scope and never installed on child scopes.
        assert!(child_scope
            .get_local::<NativeToolSelections>(&keys::NATIVE_TOOL_SELECTIONS)
            .unwrap()
            .is_none());
        assert!(child_scope
            .get_inherited::<NativeToolSelections>(&keys::NATIVE_TOOL_SELECTIONS)
            .unwrap()
            .is_some());

        let overlay = ToolOverlay::new();
        assert!(live_eligible_selections(
            &child_scope,
            &session_id,
            &child_agent,
            &overlay,
        )
        .unwrap()
        .0
        .is_empty());

        // Widening child allowlist or hiding via overlay never mutates selections; E_live
        // follows the child's own allowlist and overlay.
        let child_allowed = agent_state(&session_id, Some(vec!["mcp_search".to_string()]));
        child_scope.set_local(&keys::AGENT_CONTEXT, child_allowed.clone());
        let (eligible, _) = live_eligible_selections(
            &child_scope,
            &session_id,
            &child_allowed,
            &overlay,
        )
        .unwrap();
        assert_eq!(eligible.len(), 1);
        assert_eq!(eligible[0].version(), declaration.version());

        let mut hidden_overlay = ToolOverlay::new();
        hidden_overlay.hide("mcp_search");
        assert!(live_eligible_selections(
            &child_scope,
            &session_id,
            &child_allowed,
            &hidden_overlay,
        )
        .unwrap()
        .0
        .is_empty());

        // A foreign session id or missing handle produces empty E_live without side effects.
        assert!(live_eligible_selections(
            &child_scope,
            &SessionId::new("other-session"),
            &child_allowed,
            &overlay,
        )
        .unwrap()
        .0
        .is_empty());
        assert_eq!(handle.snapshot().revision(), 1);
    }

    #[test]
    fn agt_acc_43_candidate_dispatch_card_matrix_uses_policy_and_schema_ref() {
        let root = Scope::new_root(Default::default());
        let registry = Arc::new(ToolRegistry::new());
        root.register_service::<ToolRegistry>(registry.clone())
            .unwrap();
        let bridge_reservation = registry.reserve(DYNAMIC_TOOL_BRIDGE_NAME).unwrap();
        registry
            .register_reserved(
                &bridge_reservation,
                stub_tool(DYNAMIC_TOOL_BRIDGE_NAME),
                ToolVisibility::Visible,
            )
            .unwrap();
        let epoch = ToolCacheEpoch::new(
            1,
            registry.generation(),
            vec![stub_tool(DYNAMIC_TOOL_BRIDGE_NAME).definition()],
        )
        .unwrap();

        let deferred = DeferredToolSet::new();
        root.set_local(&keys::TOOL_DEFERRED, deferred.clone());
        let session_id = SessionId::new("session-cards");
        let selections = NativeToolSelections::new(session_id.clone());
        let scope = root.fork();
        scope.set_local(&keys::NATIVE_TOOL_SELECTIONS, selections.clone());

        let mut modes = BTreeMap::new();
        modes.insert("alpha".to_string(), DeferredToolMode::Auto);
        modes.insert("beta".to_string(), DeferredToolMode::Dynamic);
        modes.insert("gamma".to_string(), DeferredToolMode::Native);
        modes.insert("delta".to_string(), DeferredToolMode::Native);
        scope.register_service::<dyn DeferredToolPresentationPolicy>(Arc::new(MapPolicy {
            modes,
        }))
        .unwrap();

        let make_decl = |name: &str| {
            let tool = stub_tool(name);
            DeferredToolDeclaration::new(tool.clone(), tool.definition()).unwrap()
        };
        let alpha_decl = make_decl("alpha");
        let beta_definition = ToolDefinition {
            name: "beta".to_string(),
            description: "Description of beta".to_string(),
            parameters: vec![ParameterSpec {
                name: "query".to_string(),
                description: "beta query description".to_string(),
                param_type: ParamType::String,
                required: true,
                default: None,
            }],
            raw_json_schema: None,
        };
        let beta_tool: Arc<dyn Tool> = Arc::new(StubTool {
            definition: beta_definition.clone(),
        });
        let beta_decl = DeferredToolDeclaration::new(beta_tool, beta_definition).unwrap();
        let gamma_decl = make_decl("gamma");
        let delta_decl = make_decl("delta");
        selections.select(&alpha_decl, Some("mcp://schemas/alpha-ref".into())).unwrap();
        selections.select(&beta_decl, Some("mcp://schemas/beta-ref".into())).unwrap();
        selections.select(&gamma_decl, Some("mcp://schemas/gamma-ref".into())).unwrap();
        selections.select(&delta_decl, None).unwrap();
        let snap = selections.snapshot();
        let eligible = vec![
            snap.get("alpha").unwrap().clone(),
            snap.get("beta").unwrap().clone(),
            snap.get("delta").unwrap().clone(),
            snap.get("gamma").unwrap().clone(),
        ];
        // Only alpha is natively projected (P) on this candidate; beta bridges, gamma and
        // delta are Native-pending without placement.
        let projected_native = ProjectedNativeToolSet::new(vec![eligible[0].clone()]).unwrap();
        let agent = agent_state(&session_id, None);
        scope.set_local(&keys::AGENT_CONTEXT, agent.clone());

        let mut tail = Vec::new();
        append_deferred_cards(
            &mut tail,
            &scope,
            &agent,
            &epoch,
            10,
            &DeferredTailInput {
                eligible: &eligible,
                projected_native: &projected_native,
                previously_projected: &[],
                suppress_native_hints: false,
            },
            0,
        )
        .unwrap();
        assert_eq!(tail.len(), 4);
        assert!(tail.iter().all(|message| {
            message.extra.get(VOLATILE_TAIL_KEY).and_then(Value::as_bool) == Some(true)
        }));
        let mut suppressed_tail = Vec::new();
        append_deferred_cards(
            &mut suppressed_tail,
            &scope,
            &agent,
            &epoch,
            10,
            &DeferredTailInput {
                eligible: &eligible,
                projected_native: &projected_native,
                previously_projected: &[],
                suppress_native_hints: true,
            },
            0,
        )
        .unwrap();
        assert_eq!(suppressed_tail.len(), 3);
        assert!(suppressed_tail
            .iter()
            .all(|message| !message.content.contains("available natively")));
        assert!(suppressed_tail
            .iter()
            .any(|message| message.content.contains("through dynamic_tool")));
        let find_card = |name: &str| {
            tail.iter()
                .map(|message| message.content.as_str())
                .find(|content| content.contains(&format!("'{name}'")))
                .unwrap()
        };
        let alpha_card = find_card("alpha");
        assert!(alpha_card.contains("available natively"));
        assert!(!alpha_card.contains("dynamic_tool"));
        assert!(!alpha_card.contains("Description of alpha"));
        assert!(!alpha_card.contains("\"description\""));

        let beta_card = find_card("beta");
        assert!(beta_card.contains("dynamic_tool"));
        assert!(beta_card.contains("\"arguments\""));
        assert!(beta_card.contains("\"query\""));
        assert!(beta_card.contains("beta query description"));
        assert!(beta_card.contains("\"required\":[\"query\"]"));

        let gamma_card = find_card("gamma");
        assert!(gamma_card.contains("NOT callable yet"));
        assert!(gamma_card.contains("mcp://schemas/gamma-ref"));
        assert!(!gamma_card.contains("dynamic_tool"));
        assert!(!gamma_card.contains("Description of gamma"));

        let delta_card = find_card("delta");
        assert!(delta_card.contains("NOT callable yet"));
        assert!(!delta_card.contains("mcp://schemas/"));
    }

    #[test]
    fn agt_api_11_stale_projected_notice_skips_eligible_cold_placement() {
        let root = Scope::new_root(Default::default());
        let registry = Arc::new(ToolRegistry::new());
        root.register_service::<ToolRegistry>(registry.clone())
            .unwrap();
        let deferred = DeferredToolSet::new();
        root.set_local(&keys::TOOL_DEFERRED, deferred);
        let session_id = SessionId::new("session-stale");
        let selections = NativeToolSelections::new(session_id.clone());
        let scope = root.fork();
        scope.set_local(&keys::NATIVE_TOOL_SELECTIONS, selections.clone());
        let cold_tool = stub_tool("cold");
        let declaration = DeferredToolDeclaration::new(cold_tool.clone(), cold_tool.definition()).unwrap();
        selections.select(&declaration, None).unwrap();
        let snapshot = selections.snapshot();
        let eligible = vec![snapshot.get("cold").unwrap().clone()];
        let projected = ProjectedNativeToolSet::new(eligible.clone()).unwrap();
        let epoch = ToolCacheEpoch::new(
            1,
            registry.generation(),
            vec![cold_tool.definition()],
        )
        .unwrap();
        let stale_names = vec!["cold".to_string(), "ghost".to_string()];
        let mut tail = Vec::new();
        append_unavailable_notices(
            &mut tail,
            &registry,
            &scope,
            None,
            &ToolOverlay::new(),
            &epoch,
            1,
            Some(&DeferredTailInput {
                eligible: &eligible,
                projected_native: &projected,
                previously_projected: &stale_names,
                suppress_native_hints: false,
            }),
        );
        assert_eq!(tail.len(), 1);
        assert_eq!(
            tail[0].content,
            "Tool 'ghost' is no longer available for execution."
        );
    }

    #[test]
    fn agt_api_11_suppressed_native_hint_empties_native_only_tail_but_keeps_bridge_and_notices() {
        let root = Scope::new_root(Default::default());
        let registry = Arc::new(ToolRegistry::new());
        root.register_service::<ToolRegistry>(registry.clone())
            .unwrap();
        let bridge_tool = stub_tool(DYNAMIC_TOOL_BRIDGE_NAME);
        let bridge_reservation = registry.reserve(DYNAMIC_TOOL_BRIDGE_NAME).unwrap();
        registry
            .register_reserved(
                &bridge_reservation,
                bridge_tool.clone(),
                ToolVisibility::Visible,
            )
            .unwrap();
        let epoch = ToolCacheEpoch::new(
            1,
            registry.generation(),
            vec![bridge_tool.definition()],
        )
        .unwrap();
        let session_id = SessionId::new("session-gate");
        let make_selection = |name: &str| {
            let tool = stub_tool(name);
            let declaration =
                DeferredToolDeclaration::new(tool.clone(), tool.definition()).unwrap();
            let selections = NativeToolSelections::new(session_id.clone());
            selections.select(&declaration, None).unwrap();
            selections.snapshot().get(name).unwrap().clone()
        };
        let alpha = make_selection("alpha");
        let beta = make_selection("beta");
        let projected_native = ProjectedNativeToolSet::new(vec![alpha.clone()]).unwrap();
        let agent = agent_state(&session_id, None);
        let iteration = IterationPromptState {
            turn: PromptTurnData {
                session_id: session_id.clone(),
                turn_id: rcode_protocol::TurnId("turn-gate".to_string()),
                session_meta: None,
                primary_model: ModelSpec::parse("p/m:default").unwrap(),
                workspace_policy: None,
                pinned_config: root.config(),
                iteration: 1,
            },
            volatile_sections: Vec::new(),
            effective_tools: Vec::new(),
            registry_generation: registry.generation(),
            legacy_prompt: None,
        };
        let native_only = build_tail_messages(
            &iteration,
            &root,
            &agent,
            &epoch,
            1,
            Some(&DeferredTailInput {
                eligible: &[alpha.clone()],
                projected_native: &projected_native,
                previously_projected: &[],
                suppress_native_hints: true,
            }),
        )
        .unwrap();
        assert!(
            native_only.is_empty(),
            "native-only new ledger tail must leave an empty volatile tail for adapter placement"
        );
        let with_hint = build_tail_messages(
            &iteration,
            &root,
            &agent,
            &epoch,
            1,
            Some(&DeferredTailInput {
                eligible: &[alpha.clone()],
                projected_native: &projected_native,
                previously_projected: &[],
                suppress_native_hints: false,
            }),
        )
        .unwrap();
        assert_eq!(with_hint.len(), 1);
        assert!(with_hint[0].content.contains("available natively"));
        let ghost = vec!["ghost".to_string()];
        let mixed = build_tail_messages(
            &iteration,
            &root,
            &agent,
            &epoch,
            1,
            Some(&DeferredTailInput {
                eligible: &[alpha, beta],
                projected_native: &projected_native,
                previously_projected: &ghost,
                suppress_native_hints: true,
            }),
        )
        .unwrap();
        assert_eq!(mixed.len(), 2);
        assert!(mixed
            .iter()
            .all(|message| !message.content.contains("available natively")));
        assert!(mixed
            .iter()
            .any(|message| message.content.contains("through dynamic_tool")));
        assert!(mixed
            .iter()
            .any(|message| message.content.contains("Tool 'ghost' is no longer available")));
    }

    #[test]
    fn agt_api_11_bind_installs_epoch_and_p_together_and_scopes_ledger_by_target() {
        let scope = Scope::new_root(Default::default());
        let mut state = PromptBindingState::new();
        let target = ResolvedTarget {
            spec: ModelSpec::parse("p/m:default").unwrap(),
            dialect: None,
        };
        let epoch = state.allocate_epoch(0, &[]).unwrap();
        let binding = AcceptedPromptBinding {
            target: target.clone(),
            static_prefix: None,
            epoch: epoch.clone(),
            projected_native: ProjectedNativeToolSet::new(Vec::new()).unwrap(),
            projected_native_provenance: Vec::new(),
            epoch_placement_provenance: Vec::new(),
            native_tool_appends: vec![NativeToolAppend {
                before_message: 1,
                add: vec![stub_tool("ledger_tool").definition()],
                remove: Vec::new(),
            }],
            native_ledger_provenance: vec![vec![("ledger_tool".to_string(), 1)]],
        };
        assert!(scope
            .get_inherited::<ProjectedNativeToolSet>(&keys::TOOL_PROJECTED_NATIVE)
            .unwrap()
            .is_none());
        state.bind(&scope, binding, &rcode_protocol::TurnId("turn-1".to_string()));
        assert!(scope
            .get_inherited::<ToolCacheEpoch>(&keys::TOOL_CACHE_EPOCH)
            .unwrap()
            .is_some());
        assert!(scope
            .get_inherited::<ProjectedNativeToolSet>(&keys::TOOL_PROJECTED_NATIVE)
            .unwrap()
            .is_some());
        assert_eq!(state.prior_native_ledger(&target).0.len(), 1);
        let other_target = ResolvedTarget {
            spec: ModelSpec::parse("p/other:default").unwrap(),
            dialect: None,
        };
        assert!(state.prior_native_ledger(&other_target).0.is_empty());
    }

    struct ScopeDirPolicy {
        auto_dir: std::path::PathBuf,
        unscoped_calls: std::sync::atomic::AtomicUsize,
    }

    impl DeferredToolPresentationPolicy for ScopeDirPolicy {
        fn tool_mode(&self, _name: &str) -> DeferredToolMode {
            self.unscoped_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            DeferredToolMode::Dynamic
        }

        fn tool_mode_for_scope(&self, scope: &Scope, _name: &str) -> DeferredToolMode {
            let dir = scope
                .get_inherited(&keys::SESSION_META)
                .ok()
                .flatten()
                .and_then(|meta| meta.directory);
            if dir.as_deref() == Some(self.auto_dir.as_path()) {
                DeferredToolMode::Auto
            } else {
                DeferredToolMode::Dynamic
            }
        }

        fn always_show_schema(&self) -> bool { false }
    }

    #[test]
    fn w08_live_eligible_p_and_cards_bind_caller_workspace_and_withdraw() {
        let dir_a = std::path::PathBuf::from("/tmp/w08-volatile-a");
        let dir_b = std::path::PathBuf::from("/tmp/w08-volatile-b");
        let root = Scope::new_root(Default::default());
        let registry = Arc::new(ToolRegistry::new());
        root.register_service::<ToolRegistry>(registry.clone()).unwrap();
        let deferred = DeferredToolSet::new();
        root.set_local(&keys::TOOL_DEFERRED, deferred.clone());

        let def_a = ToolDefinition {
            description: "A workspace ws-tool definition".to_string(),
            ..stub_tool("ws-tool").definition()
        };
        let def_b = ToolDefinition {
            description: "B workspace ws-tool definition".to_string(),
            ..stub_tool("ws-tool").definition()
        };
        let tool_a: Arc<dyn Tool> = Arc::new(StubTool { definition: def_a.clone() });
        let tool_b: Arc<dyn Tool> = Arc::new(StubTool { definition: def_b.clone() });
        let decl_a = DeferredToolDeclaration::new(tool_a.clone(), def_a).unwrap();
        let decl_b = DeferredToolDeclaration::new(tool_b, def_b).unwrap();

        let owner_a = deferred.create_scoped_owner(&dir_a);
        let token_a = deferred.replace_owner(&registry, &owner_a, vec![decl_a.clone()]).unwrap();
        let owner_b = deferred.create_scoped_owner(&dir_b);
        let token_b = deferred.replace_owner(&registry, &owner_b, vec![decl_b.clone()]).unwrap();

        let sid_a = SessionId::new("w08-session-a");
        let sid_b = SessionId::new("w08-session-b");
        let meta = |directory: Option<std::path::PathBuf>, session_id: &SessionId| SessionMeta {
            session_id: session_id.clone(),
            title: None,
            directory,
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let make_session = |directory: Option<std::path::PathBuf>, sid: &SessionId| {
            let session_scope = root.fork();
            session_scope.set_local(&keys::SESSION_META, meta(directory, sid));
            let selections = NativeToolSelections::new(sid.clone());
            session_scope.set_local(&keys::NATIVE_TOOL_SELECTIONS, selections.clone());
            (session_scope.fork(), selections)
        };
        // Child iteration scopes inherit SESSION_META and selections from Session Scope.
        let (iter_a, sel_store_a) = make_session(Some(dir_a.clone()), &sid_a);
        let (iter_b, sel_store_b) = make_session(Some(dir_b.clone()), &sid_b);
        let (iter_none, sel_store_none) = make_session(None, &SessionId::new("w08-session-none"));
        sel_store_a.select(&decl_a, Some("mcp://schemas/a".into())).unwrap();
        sel_store_b.select(&decl_b, Some("mcp://schemas/b".into())).unwrap();
        sel_store_none.select(&decl_a, None).unwrap();

        let agent_a = agent_state(&sid_a, None);
        let agent_b = agent_state(&sid_b, None);
        let agent_none = agent_state(&SessionId::new("w08-session-none"), None);
        let (eligible_a, snap_a) = live_eligible_selections(&iter_a, &sid_a, &agent_a, &ToolOverlay::default()).unwrap();
        let (eligible_b, snap_b) = live_eligible_selections(&iter_b, &sid_b, &agent_b, &ToolOverlay::default()).unwrap();
        assert_eq!(eligible_a.len(), 1);
        assert_eq!(eligible_b.len(), 1);
        assert_eq!(eligible_a[0].version(), decl_a.version());
        assert_eq!(eligible_b[0].version(), decl_b.version());
        assert_ne!(eligible_a[0].version(), eligible_b[0].version());
        assert!(snap_a.is_some() && snap_b.is_some());

        // directory=None session sees neither workspace's ws-tool.
        let (eligible_none, _) = live_eligible_selections(&iter_none, &agent_none.session_id, &agent_none, &ToolOverlay::default()).unwrap();
        assert!(eligible_none.is_empty());

        let p_a = ProjectedNativeToolSet::new(vec![eligible_a[0].clone()]).unwrap();
        let resolved_a = p_a
            .resolve_projected_tool(
                &registry,
                &deferred.snapshot_for_scope(&iter_a),
                &sel_store_a.snapshot(),
                "ws-tool",
                &ToolOverlay::default(),
                None,
            )
            .expect("A resolves own scoped ws-tool");
        assert!(Arc::ptr_eq(&resolved_a.0, &tool_a));
        assert_eq!(resolved_a.1, decl_a.definition().clone());
        // A's P must not bind against B's partition snapshot.
        assert!(p_a
            .resolve_projected_tool(
                &registry,
                &deferred.snapshot_for_scope(&iter_b),
                &sel_store_b.snapshot(),
                "ws-tool",
                &ToolOverlay::default(),
                None,
            )
            .is_none());

        // Presentation consults tool_mode_for_scope (A -> Auto native) rather than tool_mode (Dynamic).
        let policy = Arc::new(ScopeDirPolicy {
            auto_dir: dir_a.clone(),
            unscoped_calls: std::sync::atomic::AtomicUsize::new(0),
        });
        iter_a.register_service::<dyn DeferredToolPresentationPolicy>(policy.clone()).unwrap();
        let epoch = ToolCacheEpoch::new(1, registry.generation(), vec![decl_a.definition().clone()]).unwrap();
        let mut tail = Vec::new();
        append_deferred_cards(
            &mut tail,
            &iter_a,
            &agent_a,
            &epoch,
            10,
            &DeferredTailInput {
                eligible: &eligible_a,
                projected_native: &p_a,
                previously_projected: &[],
                suppress_native_hints: false,
            },
            0,
        )
        .unwrap();
        assert_eq!(tail.len(), 1);
        assert!(tail[0].content.contains("available natively"), "{}", tail[0].content);
        assert_eq!(policy.unscoped_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        // Withdrawing B's partition drops B's E_live and P resolution immediately even though
        // B's NativeToolSelections store still holds the old selection record; A is unaffected.
        deferred.replace_owner(&registry, &token_b, vec![]).unwrap();
        assert!(live_eligible_selections(&iter_b, &sid_b, &agent_b, &ToolOverlay::default()).unwrap().0.is_empty());
        assert_eq!(live_eligible_selections(&iter_a, &sid_a, &agent_a, &ToolOverlay::default()).unwrap().0.len(), 1);
        assert!(p_a
            .resolve_projected_tool(
                &registry,
                &deferred.snapshot_for_scope(&iter_a),
                &sel_store_a.snapshot(),
                "ws-tool",
                &ToolOverlay::default(),
                None,
            )
            .is_some());
        drop(token_a);
    }
}
