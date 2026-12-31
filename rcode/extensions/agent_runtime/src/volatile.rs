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
    DialogMessage, LlmProvider, LlmRequest, ModelSpec, NativeCompaction,
    NativeContinuationCapability, NativeContinuationDialect, Role, SessionId, SessionMeta,
    ToolCacheEpoch, ToolDefinition, ToolOverlay, ToolRegistry, TurnState, WorkspacePolicy,
    DYNAMIC_TOOL_BRIDGE_NAME, VOLATILE_TAIL_KEY,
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
}

/// Successful real candidate acceptance payload.
#[derive(Clone, Debug)]
pub(crate) struct AcceptedPromptBinding {
    pub(crate) target: ResolvedTarget,
    pub(crate) static_prefix: Option<String>,
    pub(crate) epoch: ToolCacheEpoch,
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

    /// Installs the accepted candidate's exact epoch and retains its bound target.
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
        } = binding;
        turn_scope.set_local(&keys::TOOL_CACHE_EPOCH, epoch.clone());
        self.bound = Some(BoundPromptTarget {
            target,
            static_prefix,
            epoch,
            turn_id: turn_id.clone(),
        });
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

    Ok(AcceptedPromptBinding {
        target: final_target.clone(),
        static_prefix,
        epoch,
    })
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

    for definition in selected_epoch.definitions() {
        if registry
            .resolve_effective_tool(scope, allowlist, &overlay, &definition.name)
            .is_none()
        {
            tail.push(volatile_message(
                format!(
                    "Tool '{}' is no longer available for execution.",
                    definition.name
                ),
                turn_started_ms,
            ));
        }
    }

    let bridge_available = selected_epoch.contains_name(DYNAMIC_TOOL_BRIDGE_NAME)
        && registry
            .resolve_effective_tool(
                scope,
                allowlist,
                &overlay,
                DYNAMIC_TOOL_BRIDGE_NAME,
            )
            .is_some();
    if !bridge_available {
        return Ok(tail);
    }
    let mut schema_chars = 0_usize;
    for (name, entry) in overlay.added() {
        if selected_epoch.contains_name(name)
            || registry.is_reserved(name)
            || !allowlist_permits(allowlist, name)
        {
            continue;
        }
        let _ = entry;
        let Some((tool, definition)) =
            registry.resolve_effective_tool(scope, allowlist, &overlay, name)
        else {
            continue;
        };
        let mut schema = tool_json_schema(&definition);
        if tool.requires_description() {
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
            || schema_chars.saturating_add(chars) > MAX_DYNAMIC_TOOL_SCHEMA_CARD_CHARS
        {
            continue;
        }
        schema_chars += chars;
        tail.push(volatile_message(content, turn_started_ms));
    }
    Ok(tail)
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
