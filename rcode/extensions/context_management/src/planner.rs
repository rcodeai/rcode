//! Context projection planner, strategy registry, triggers and manual operations
//! (`CTX-API-03`, `CTX-API-04`, `CTX-API-05`).
//!
//! All derived-state mutations are validated against the lease-loaded canonical history and the
//! final post-hook request, then published through at most one compare-and-swap save.

use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{
    keys, ContextExecution, ContextObservation, ContextProjection, DialogMessage, LlmRequest,
    ModelSpec, NativeCompaction,
};

use crate::commands::ManualAction;
use crate::config::{self, ContextConfig};
use crate::files;
use crate::state::{self, ProjectionState, Replacement, StoredState, TargetPhase, TargetPolicy};

#[cfg(not(test))]
#[path = "projection.rs"]
mod projection;
#[cfg(test)]
#[path = "projection.rs"]
pub(crate) mod projection;
#[cfg(not(test))]
#[path = "strategies.rs"]
mod strategies;
#[cfg(test)]
#[path = "strategies.rs"]
pub(crate) mod strategies;
#[path = "summary.rs"]
mod summary;
#[path = "native.rs"]
mod native;

pub(crate) const NATIVE_STRATEGY: &str = "native";
pub(crate) const SUMMARY_STRATEGY: &str = "incremental_summary";

/// One compact strategy registered by this build.
#[derive(Clone, Copy)]
pub(crate) struct StrategyDeclaration {
    pub(crate) name: &'static str,
    pub(crate) label: &'static str,
    pub(crate) guide: &'static str,
}

pub(crate) const STRATEGY_DECLARATIONS: &[StrategyDeclaration] = &[
    StrategyDeclaration {
        name: NATIVE_STRATEGY,
        label: "native compaction",
        guide: "attempted only when the bound provider and model support it and it is compatible with the confirmed prefix.",
    },
    StrategyDeclaration {
        name: SUMMARY_STRATEGY,
        label: "incremental summary",
        guide: "replaces only settled source windows with incremental summaries, extending the previous validated summary.",
    },
];

/// Actual registered compaction strategy declarations in deterministic registry order.
pub(crate) fn strategy_declarations() -> &'static [StrategyDeclaration] {
    STRATEGY_DECLARATIONS
}

/// Actual registered compaction strategy names in deterministic registry order.
pub(crate) fn strategy_names() -> Vec<String> {
    STRATEGY_DECLARATIONS
        .iter()
        .map(|declaration| declaration.name.to_string())
        .collect()
}

#[derive(Clone, Copy)]
pub(crate) struct BindingParams<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) agent_id: &'a str,
    pub(crate) target: &'a ModelSpec,
    pub(crate) config: &'a serde_json::Value,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Trigger {
    Automatic,
    Overflow,
    Manual,
}

pub(crate) struct StrategyContext<'a> {
    pub(crate) execution: &'a dyn ContextExecution,
    pub(crate) config_value: &'a serde_json::Value,
    pub(crate) target: &'a ModelSpec,
    pub(crate) canonical: &'a [DialogMessage],
    pub(crate) effective: &'a LlmRequest,
    pub(crate) session_id: &'a str,
    pub(crate) agent_id: &'a str,
    pub(crate) state: &'a ProjectionState,
    pub(crate) trigger: Trigger,
}

pub(crate) enum StrategyChange {
    Replacements {
        strategy: String,
        replacements: Vec<Replacement>,
    },
    Native(NativeCompaction),
}

pub(crate) enum StrategyOutcome {
    Applied(StrategyChange),
    Unavailable(String),
    Inapplicable(String),
    Failed(String),
}

fn error(message: impl Into<String>) -> CoreError {
    CoreError::Config(format!("context planner: {}", message.into()))
}

const SUMMARY_NO_ELIGIBLE_WINDOW: &str = "no eligible settled source window";
const SUMMARY_ALREADY_SUMMARIZED: &str = "settled window is already summarized";

/// Public-safe failure for manual context operations; never carries internal diagnostics.
#[derive(Debug)]
pub(crate) enum ManualError {
    Cancelled,
    Public { reason: String },
}

impl std::fmt::Display for ManualError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => formatter.write_str("context operation cancelled"),
            Self::Public { reason } => formatter.write_str(reason),
        }
    }
}

impl std::error::Error for ManualError {}

impl From<CoreError> for ManualError {
    fn from(error: CoreError) -> Self {
        match error {
            CoreError::Cancelled => Self::Cancelled,
            _ => manual_failure(
                "context state could not be loaded or saved; retry when context activity settles",
            ),
        }
    }
}

fn manual_failure(public_reason: impl Into<String>) -> ManualError {
    ManualError::Public {
        reason: public_reason.into(),
    }
}

fn manual_map(public_reason: &'static str) -> impl FnOnce(CoreError) -> ManualError {
    move |failure| match failure {
        CoreError::Cancelled => ManualError::Cancelled,
        _ => manual_failure(public_reason),
    }
}

fn declared_strategy_label(name: &str) -> Option<&'static str> {
    STRATEGY_DECLARATIONS
        .iter()
        .find(|declaration| declaration.name == name)
        .map(|declaration| declaration.label)
}


fn check_cancel(execution: &dyn ContextExecution) -> CoreResult<()> {
    if execution.scope().cancellation().is_cancelled() {
        Err(CoreError::Cancelled)
    } else {
        Ok(())
    }
}

fn identities(execution: &dyn ContextExecution) -> CoreResult<(String, String)> {
    let session_id = execution.lease().session_id().0.clone();
    let agent_id = execution.agent_id().0.clone();
    if session_id.is_empty() || agent_id.is_empty() {
        return Err(error("execution identity is incomplete"));
    }
    if let Some(identity) = execution.scope().get_inherited(&keys::AGENT_CONTEXT)? {
        if identity.session_id.0 != session_id || identity.agent_id.0 != agent_id {
            return Err(error("execution scope identity does not match its lease or agent"));
        }
    }
    Ok((session_id, agent_id))
}

fn config_value(config: &ContextConfig) -> CoreResult<serde_json::Value> {
    serde_json::to_value(config).map_err(|_| error("cannot encode context configuration"))
}

fn manual_target(execution: &dyn ContextExecution) -> CoreResult<ModelSpec> {
    execution
        .resolve_models(None)?
        .into_iter()
        .next()
        .ok_or_else(|| error("no physical model target is available"))
}

fn base_request(target: &ModelSpec, messages: Vec<DialogMessage>) -> LlmRequest {
    LlmRequest {
        provider: target.provider.clone(),
        model: target.model.clone(),
        system_prompt: None,
        messages,
        tools: Vec::new(),
        native_tool_appends: Vec::new(),
        temperature: None,
        max_tokens: None,
        timeout_ms: None,
        streaming_timeout_ms: None,
        max_retries: None,
        thinking_level: target.thinking_level.clone(),
        extra: Default::default(),
    }
}

fn request_with_messages(request: &LlmRequest, messages: &[DialogMessage]) -> LlmRequest {
    let mut clone = request.clone();
    clone.messages = messages.to_vec();
    clone
}

fn is_empty_projection(projection: &ProjectionState) -> bool {
    *projection == ProjectionState::default()
}

struct LoadedProjection {
    state: StoredState,
    projection: ProjectionState,
    effective_messages: Vec<DialogMessage>,
    native: Option<NativeCompaction>,
    dirty: bool,
}

fn validate_loaded(
    mut state: StoredState,
    canonical: &[DialogMessage],
    request_messages: &[DialogMessage],
    template: &LlmRequest,
    target: &ModelSpec,
    binding: &BindingParams<'_>,
    forked: bool,
) -> CoreResult<LoadedProjection> {
    let mut projection = state.projection.take().unwrap_or_default();
    let report = projection::validate_state_with_fork(
        &mut projection,
        canonical,
        request_messages,
        binding,
        forked,
    )?;
    let mut dirty = report.changed() || forked;
    let effective_messages = projection::apply(&projection, request_messages, binding)?;
    let mut native = projection.native.clone();
    if let Some(stored) = native.clone() {
        let mut effective = template.clone();
        effective.messages = effective_messages.clone();
        if !native::validate_stored(&stored, canonical, &effective, target, &projection, binding)? {
            native = None;
            projection.native = None;
            dirty = true;
        }
    }
    if report.rebound || forked {
        state.observation = None;
        projection.native = None;
        native = None;
        dirty = true;
    }
    if dirty {
        // Invalidated derived state drops recovery-target feedback in the same commit while
        // preserving the consumed-measurement marker.
        if state.target_policy.as_ref().is_some_and(|policy| {
            matches!(policy.phase, TargetPhase::Armed | TargetPhase::Consumed)
        }) && !state::observation_consumed(&state)
        {
            state::consume_observation(&mut state);
        }
        state.target_policy = None;
    }
    Ok(LoadedProjection {
        state,
        projection,
        effective_messages,
        native,
        dirty,
    })
}

async fn publish_projection(
    execution: &dyn ContextExecution,
    state: &mut StoredState,
    projection: &ProjectionState,
    request: &LlmRequest,
    effective_messages: &[DialogMessage],
    native: &Option<NativeCompaction>,
    validate_replay: bool,
) -> CoreResult<()> {
    check_cancel(execution)?;
    if validate_replay {
        let candidate = ContextProjection {
            messages: effective_messages.to_vec(),
            native: native.clone(),
        };
        execution.validate_projection(request, &candidate).await?;
        check_cancel(execution)?;
    }
    state.projection = if is_empty_projection(projection) {
        None
    } else {
        Some(projection.clone())
    };
    state::save(execution, state).await
}

fn stage_projection(
    execution: &dyn ContextExecution,
    canonical: &[DialogMessage],
    effective_messages: &[DialogMessage],
    projection: &ProjectionState,
    native: Option<&NativeCompaction>,
    request: &LlmRequest,
    target: &ModelSpec,
    binding: &BindingParams<'_>,
) {
    projection::decisions::stage(
        execution,
        canonical,
        effective_messages,
        projection,
        native,
        request,
        target,
        binding,
    );
}

fn measured_used(observation: &ContextObservation, target: &ModelSpec) -> Option<u64> {
    if &observation.model != target {
        return None;
    }
    let (Some(input), Some(output)) = (observation.input_tokens, observation.output_tokens)
    else {
        return None;
    };
    input.checked_add(output)
}

fn input_budget(effective_window: Option<u64>, config: &ContextConfig) -> Option<u64> {
    let window = effective_window.filter(|window| *window > 0)?;
    let budget = ((window as f64) * (1.0 - config.output_reserve_ratio)).floor() as u64;
    (budget > 0).then_some(budget)
}

fn should_trigger(
    observation: &Option<ContextObservation>,
    target: &ModelSpec,
    effective_window: Option<u64>,
    config: &ContextConfig,
) -> bool {
    let Some(observation) = observation else {
        return false;
    };
    let Some(used) = measured_used(observation, target) else {
        return false;
    };
    // Spec: CTX-API-04
    if let Some(threshold_tokens) = config.threshold_tokens {
        return threshold_tokens > 0 && used >= threshold_tokens;
    }
    let Some(input_budget) = input_budget(effective_window, config) else {
        return false;
    };
    (used as f64) >= (input_budget as f64) * config.threshold
}

fn policy_drifted(policy: &TargetPolicy, canonical: &[DialogMessage]) -> bool {
    let Some(prefix) = canonical.get(..policy.boundary) else {
        return true;
    };
    projection::source_generation(prefix)
        .map(|generation| generation != policy.generation)
        .unwrap_or(true)
}

fn armed_policy(
    target: &ModelSpec,
    canonical: &[DialogMessage],
    session_id: &str,
) -> CoreResult<TargetPolicy> {
    let boundary = projection::eligible_prefix_boundary(canonical, session_id)?;
    let generation = projection::source_generation(&canonical[..boundary])?;
    Ok(TargetPolicy {
        target: target.clone(),
        boundary,
        generation,
        phase: TargetPhase::Armed,
    })
}

/// Whether the next accepted observation permits one supplemental compaction at the target.
///
/// Requires the same physical target, a known current budget, measured usage strictly above the
/// recovery target, an unchanged saved prefix and fresh eligible confirmed history beyond it.
fn target_supplement_eligible(
    policy: &TargetPolicy,
    observation: &Option<ContextObservation>,
    target: &ModelSpec,
    effective_window: Option<u64>,
    config: &ContextConfig,
    canonical: &[DialogMessage],
    session_id: &str,
) -> CoreResult<bool> {
    if &policy.target != target || policy.phase != TargetPhase::Observed {
        return Ok(false);
    }
    let Some(observation) = observation else {
        return Ok(false);
    };
    let Some(used) = measured_used(observation, target) else {
        return Ok(false);
    };
    let Some(input_budget) = input_budget(effective_window, config) else {
        return Ok(false);
    };
    if !((used as f64) > (input_budget as f64) * config.recovery_target_ratio) {
        return Ok(false);
    }
    if policy_drifted(policy, canonical) {
        return Ok(false);
    }
    Ok(projection::eligible_prefix_boundary(canonical, session_id)? > policy.boundary)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AutomaticAction {
    Primary,
    Supplemental,
}

struct ChainInput<'a> {
    execution: &'a dyn ContextExecution,
    config: &'a ContextConfig,
    config_value: &'a serde_json::Value,
    target: &'a ModelSpec,
    canonical: &'a [DialogMessage],
    request: &'a LlmRequest,
    effective: &'a LlmRequest,
    session_id: &'a str,
    agent_id: &'a str,
    binding: BindingParams<'a>,
    trigger: Trigger,
    projection: &'a ProjectionState,
    names: &'a [String],
}

struct ChainOutcome {
    applied: Option<String>,
    public_reasons: Vec<&'static str>,
    projection: ProjectionState,
    effective: LlmRequest,
    native: Option<NativeCompaction>,
    validated: bool,
}

enum Acceptance {
    Accepted {
        effective: LlmRequest,
        native: Option<NativeCompaction>,
    },
    Rejected(String),
}

fn accept_candidate(
    candidate: &mut ProjectionState,
    input: &ChainInput<'_>,
) -> CoreResult<Acceptance> {
    if let Err(failure) = projection::validate_candidate(
        candidate,
        input.canonical,
        &input.request.messages,
        &input.binding,
    ) {
        return Ok(Acceptance::Rejected(failure.to_string()));
    }
    let messages = match projection::apply(candidate, &input.request.messages, &input.binding) {
        Ok(messages) => messages,
        Err(failure) => return Ok(Acceptance::Rejected(failure.to_string())),
    };
    let mut effective = input.request.clone();
    effective.messages = messages;
    let existing_native = candidate.native.clone();
    let native = match existing_native {
        Some(stored) => {
            if native::validate_stored(&stored, input.canonical, &effective, input.target, candidate, &input.binding)? {
                Some(stored)
            } else if input.projection.native.as_ref() == Some(&stored) {
                // A newly applied replacement may have changed the prefix of a previously valid
                // native layer; discard that incompatible layer instead of serving it.
                candidate.native = None;
                None
            } else {
                return Ok(Acceptance::Rejected(
                    "native compaction binding does not match the effective request".into(),
                ));
            }
        }
        None => None,
    };
    Ok(Acceptance::Accepted { effective, native })
}

async fn run_chain(input: &ChainInput<'_>) -> CoreResult<ChainOutcome> {
    let mut public_reasons = Vec::new();
    macro_rules! reason {
        ($value:expr) => {
            if input.trigger == Trigger::Manual {
                public_reasons.push($value);
            }
        };
    }
    for name in input.names {
        check_cancel(input.execution)?;
        let outcome = match name.as_str() {
            NATIVE_STRATEGY => {
                if input.trigger == Trigger::Manual {
                    reason!("native compaction is unavailable for manual requests");
                    continue;
                }
                let context = StrategyContext {
                    execution: input.execution,
                    config_value: input.config_value,
                    target: input.target,
                    canonical: input.canonical,
                    effective: input.effective,
                    session_id: input.session_id,
                    agent_id: input.agent_id,
                    state: input.projection,
                    trigger: input.trigger,
                };
                native::compact(&context).await
            }
            SUMMARY_STRATEGY => summary_strategy(input).await,
            _ => {
                reason!("the requested strategy is not registered");
                continue;
            }
        };
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(CoreError::Cancelled) => return Err(CoreError::Cancelled),
            Err(failure) if name.as_str() == NATIVE_STRATEGY => return Err(failure),
            Err(_) => {
                reason!(match name.as_str() {
                    NATIVE_STRATEGY => "native compaction failed while processing context",
                    _ => "incremental summary failed while processing context",
                });
                continue;
            }
        };
        match outcome {
            StrategyOutcome::Unavailable(reason) => {
                let public = if name.as_str() == NATIVE_STRATEGY {
                    if reason == native::REASON_UNSUPPORTED {
                        "the current model or provider does not support native compaction"
                    } else {
                        "native compaction is unavailable for the current model or provider"
                    }
                } else {
                    "incremental summary is not available for the current context"
                };
                reason!(public);
            }
            StrategyOutcome::Inapplicable(reason) => {
                let public = match name.as_str() {
                    NATIVE_STRATEGY if reason == native::REASON_ALREADY_APPLIED => {
                        "native compaction is already applied"
                    }
                    NATIVE_STRATEGY => {
                        "native compaction needs a confirmed settled context window"
                    }
                    SUMMARY_STRATEGY if reason == SUMMARY_NO_ELIGIBLE_WINDOW => {
                        "incremental summary needs more completed conversation history"
                    }
                    SUMMARY_STRATEGY if reason == SUMMARY_ALREADY_SUMMARIZED => {
                        "eligible history is already summarized"
                    }
                    SUMMARY_STRATEGY => {
                        "incremental summary is not applicable to the current context"
                    }
                    _ => "the compaction strategy is not applicable to the current context",
                };
                reason!(public);
            }
            StrategyOutcome::Failed(_reason) => {
                reason!(match name.as_str() {
                    NATIVE_STRATEGY => "native compaction failed while processing context",
                    _ => "incremental summary failed while processing context",
                });
            }
            StrategyOutcome::Applied(change) => {
                let previous = input.projection.clone();
                let mut candidate = match change {
                    StrategyChange::Replacements {
                        strategy,
                        replacements,
                    } => {
                        let mut candidate = previous.clone();
                        candidate
                            .replacements
                            .retain(|replacement| replacement.strategy != strategy);
                        candidate.replacements.extend(replacements);
                        candidate
                            .replacements
                            .sort_by(|left, right| {
                                (left.start, left.end).cmp(&(right.start, right.end))
                            });
                        candidate
                    }
                    StrategyChange::Native(native) => {
                        let mut candidate = previous.clone();
                        candidate.native = Some(native);
                        candidate
                    }
                };
                if candidate == previous {
                    reason!(match name.as_str() {
                        NATIVE_STRATEGY => "native compaction made no context changes",
                        _ => "incremental summary made no context changes",
                    });
                    continue;
                }
                let acceptance = accept_candidate(&mut candidate, input)?;
                match acceptance {
                    Acceptance::Rejected(reason) => {
                        return Err(error(format!(
                            "compaction candidate was rejected: {reason}"
                        )));
                    }
                    Acceptance::Accepted { effective, native } => {
                        let candidate_projection = ContextProjection {
                            messages: effective.messages.clone(),
                            native: native.clone(),
                        };
                        input
                            .execution
                            .validate_projection(input.request, &candidate_projection)
                            .await?;
                        return Ok(ChainOutcome {
                            applied: Some(name.clone()),
                            public_reasons: Vec::new(),
                            projection: candidate,
                            effective,
                            native,
                            validated: true,
                        });
                    }
                }
            }
        }
    }
    Ok(ChainOutcome {
        applied: None,
        public_reasons,
        projection: input.projection.clone(),
        effective: input.effective.clone(),
        native: input.projection.native.clone(),
        validated: false,
    })
}

async fn summary_strategy(input: &ChainInput<'_>) -> CoreResult<StrategyOutcome> {
    let units = projection::eligible_settled_units(
        input.canonical,
        input.projection.logical_start,
        input.session_id,
    )?;
    if units.is_empty() {
        return Ok(StrategyOutcome::Inapplicable(
            SUMMARY_NO_ELIGIBLE_WINDOW.into(),
        ));
    }
    let previous = input
        .projection
        .replacements
        .iter()
        .filter(|replacement| replacement.strategy == summary::INCREMENTAL_SUMMARY)
        .max_by_key(|replacement| replacement.end);
    let start = match previous {
        Some(previous) => previous.start,
        None => units.iter().map(|unit| unit.start).min().unwrap_or(0),
    };
    let boundary = projection::eligible_prefix_end(
        input.canonical,
        start,
        input.session_id,
    )?;
    if start >= boundary {
        return Ok(StrategyOutcome::Inapplicable(
            SUMMARY_ALREADY_SUMMARIZED.into(),
        ));
    }
    if previous.is_some_and(|previous| previous.end >= boundary) {
        return Ok(StrategyOutcome::Inapplicable(
            SUMMARY_ALREADY_SUMMARIZED.into(),
        ));
    }
    let request = summary::SummaryInput {
        execution: input.execution,
        config: input.config,
        current_target: input.target,
        history: input.canonical,
        start,
        end: boundary,
        previous,
    };
    match summary::incremental_summary(request).await {
        Ok(replacement) => Ok(StrategyOutcome::Applied(StrategyChange::Replacements {
            strategy: summary::INCREMENTAL_SUMMARY.to_string(),
            replacements: vec![replacement],
        })),
        Err(CoreError::Cancelled) => Err(CoreError::Cancelled),
        Err(failure) => Ok(StrategyOutcome::Failed(failure.diagnostic().to_string())),
    }
}

/// Validate and apply an existing projection immediately before physical dispatch, performing
/// automatic measured compaction at a safe settled boundary when required.
pub(crate) async fn before_dispatch(
    execution: &dyn ContextExecution,
    request: &LlmRequest,
    target: &ModelSpec,
    effective_window: Option<u64>,
) -> CoreResult<ContextProjection> {
    check_cancel(execution)?;
    let config = config::resolve_for(execution)?;
    let config_value = config_value(&config)?;
    let (session_id, agent_id) = identities(execution)?;
    let binding = BindingParams {
        session_id: &session_id,
        agent_id: &agent_id,
        target,
        config: &config_value,
    };
    let canonical = execution.lease().load_messages(execution.agent_id()).await?;
    projection::validate_request(&request.messages)?;
    let mut stored = state::load(execution).await?;
    let forked = state::normalize_fork(execution, &mut stored)?;
    let mut loaded = validate_loaded(
        stored,
        &canonical,
        &request.messages,
        request,
        target,
        &binding,
        forked,
    )?;
    let mut projection = loaded.projection.clone();
    let mut effective_messages = loaded.effective_messages.clone();
    let mut native = loaded.native.clone();
    let mut projection_dirty = loaded.dirty;
    let mut state_dirty = false;

    // Feedback never crosses a target change, invalidated projection, drift or fork.
    let policy_reset = loaded.state.target_policy.as_ref().is_some_and(|policy| {
        &policy.target != target || policy_drifted(policy, &canonical)
    }) || !config.trigger_enabled(config::TRIGGER_USAGE_THRESHOLD);
    if policy_reset {
        if loaded.state.target_policy.as_ref().is_some_and(|policy| {
            matches!(policy.phase, TargetPhase::Armed | TargetPhase::Consumed)
        }) && !state::observation_consumed(&loaded.state)
        {
            // Migrated armed/consumed feedback still consumed the current measurement.
            state::consume_observation(&mut loaded.state);
        }
        if loaded.state.target_policy.take().is_some() {
            state_dirty = true;
        }
    }
    let usage_enabled = config.trigger_enabled(config::TRIGGER_USAGE_THRESHOLD);

    let mut action = None;
    if usage_enabled {
        let policy = loaded.state.target_policy.clone();
        match policy.as_ref().map(|policy| policy.phase) {
            Some(TargetPhase::Armed) | Some(TargetPhase::Consumed) => {}
            Some(TargetPhase::Observed) => {
                let policy = policy.expect("observed policy");
                // Consume once before any retry so this observation is never reused, including
                // when an overlapping threshold trigger is also met.
                let already_consumed = state::observation_consumed(&loaded.state);
                loaded.state.target_policy = Some(TargetPolicy {
                    phase: TargetPhase::Consumed,
                    ..policy.clone()
                });
                state_dirty = true;
                if !already_consumed {
                    state::consume_observation(&mut loaded.state);
                    let supplemental = target_supplement_eligible(
                        &policy,
                        &loaded.state.observation,
                        target,
                        effective_window,
                        &config,
                        &canonical,
                        &session_id,
                    )?;
                    // An armed evaluation never falls back to the primary threshold trigger
                    // and never rearms; it either performs the one supplemental action or
                    // consumes the observation.
                    if supplemental {
                        action = Some(AutomaticAction::Supplemental);
                    }
                }
            }
            None => {
                if !state::observation_consumed(&loaded.state)
                    && should_trigger(&loaded.state.observation, target, effective_window, &config)
                {
                    state::consume_observation(&mut loaded.state);
                    state_dirty = true;
                    action = Some(AutomaticAction::Primary);
                }
            }
        }
    }

    let Some(action) = action else {
        if projection_dirty {
            publish_projection(
                execution,
                &mut loaded.state,
                &projection,
                request,
                &effective_messages,
                &native,
                true,
            )
            .await?;
        } else if state_dirty {
            publish_projection(
                execution,
                &mut loaded.state,
                &projection,
                request,
                &effective_messages,
                &native,
                false,
            )
            .await?;
        } else {
            check_cancel(execution)?;
        }
        stage_projection(
            execution,
            &canonical,
            &effective_messages,
            &projection,
            native.as_ref(),
            request,
            target,
            &binding,
        );
        return Ok(ContextProjection {
            messages: effective_messages,
            native,
        });
    };

    let names = config.strategy_order.clone();
    let base_effective = request_with_messages(request, &loaded.effective_messages);
    let input = ChainInput {
        execution,
        config: &config,
        config_value: &config_value,
        target,
        canonical: &canonical,
        request,
        effective: &base_effective,
        session_id: &session_id,
        agent_id: &agent_id,
        binding,
        trigger: Trigger::Automatic,
        projection: &loaded.projection,
        names: &names,
    };
    let outcome = run_chain(&input).await?;
    let outcome_validated = outcome.validated;
    if outcome.applied.is_some() {
        projection = outcome.projection;
        effective_messages = outcome.effective.messages;
        native = outcome.native;
        projection_dirty = true;
        match action {
            AutomaticAction::Primary => {
                state::consume_observation(&mut loaded.state);
                loaded.state.target_policy =
                    Some(armed_policy(target, &canonical, &session_id)?);
                state_dirty = true;
            }
            AutomaticAction::Supplemental => {
                // Supplemental action never rearms; the consumed phase stays in place.
                state_dirty = true;
            }
        }
    }
    if projection_dirty {
        publish_projection(
            execution,
            &mut loaded.state,
            &projection,
            request,
            &effective_messages,
            &native,
            !outcome_validated,
        )
        .await?;
    } else if state_dirty {
        publish_projection(
            execution,
            &mut loaded.state,
            &projection,
            request,
            &effective_messages,
            &native,
            false,
        )
        .await?;
    } else {
        check_cancel(execution)?;
    }
    stage_projection(
        execution,
        &canonical,
        &effective_messages,
        &projection,
        native.as_ref(),
        request,
        target,
        &binding,
    );
    Ok(ContextProjection {
        messages: effective_messages,
        native,
    })
}

/// Handle one typed context overflow with at most one compaction attempt at a safe settled
/// boundary. The runtime owns the per-call recovery budget; this function never loops.
pub(crate) async fn on_overflow(
    execution: &dyn ContextExecution,
    request: &LlmRequest,
    target: &ModelSpec,
    _effective_window: Option<u64>,
) -> CoreResult<Option<ContextProjection>> {
    check_cancel(execution)?;
    let config = config::resolve_for(execution)?;
    if !config.trigger_enabled(config::TRIGGER_CONTEXT_OVERFLOW) {
        return Ok(None);
    }
    let config_value = config_value(&config)?;
    let (session_id, agent_id) = identities(execution)?;
    let binding = BindingParams {
        session_id: &session_id,
        agent_id: &agent_id,
        target,
        config: &config_value,
    };
    let canonical = execution.lease().load_messages(execution.agent_id()).await?;
    projection::validate_request(&request.messages)?;
    let mut stored = state::load(execution).await?;
    let forked = state::normalize_fork(execution, &mut stored)?;
    let mut loaded = validate_loaded(
        stored,
        &canonical,
        &request.messages,
        request,
        target,
        &binding,
        forked,
    )?;
    if loaded.state.target_policy.as_ref().is_some_and(|policy| {
        &policy.target != target || policy_drifted(policy, &canonical)
    }) {
        loaded.state.target_policy = None;
    }
    let usage_enabled = config.trigger_enabled(config::TRIGGER_USAGE_THRESHOLD);
    if !usage_enabled {
        loaded.state.target_policy = None;
    }
    let names = config.strategy_order.clone();
    let base_effective = request_with_messages(request, &loaded.effective_messages);
    let input = ChainInput {
        execution,
        config: &config,
        config_value: &config_value,
        target,
        canonical: &canonical,
        request,
        effective: &base_effective,
        session_id: &session_id,
        agent_id: &agent_id,
        binding,
        trigger: Trigger::Overflow,
        projection: &loaded.projection,
        names: &names,
    };
    let outcome = run_chain(&input).await?;
    if outcome.applied.is_none() {
        // Inapplicable overflow removes nothing and performs no cleanup write.
        check_cancel(execution)?;
        return Ok(None);
    }
    let projection = outcome.projection;
    let effective_messages = outcome.effective.messages;
    let native = outcome.native;
    let outcome_validated = outcome.validated;
    state::consume_observation(&mut loaded.state);
    loaded.state.target_policy = if usage_enabled {
        Some(armed_policy(target, &canonical, &session_id)?)
    } else {
        None
    };
    publish_projection(
        execution,
        &mut loaded.state,
        &projection,
        request,
        &effective_messages,
        &native,
        !outcome_validated,
    )
    .await?;
    stage_projection(
        execution,
        &canonical,
        &effective_messages,
        &projection,
        native.as_ref(),
        request,
        target,
        &binding,
    );
    Ok(Some(ContextProjection {
        messages: effective_messages,
        native,
    }))
}

async fn manual_chain(
    execution: &dyn ContextExecution,
    config: &ContextConfig,
    config_value: &serde_json::Value,
    target: &ModelSpec,
    canonical: &[DialogMessage],
    request: &LlmRequest,
    loaded: &mut LoadedProjection,
    session_id: &str,
    agent_id: &str,
    binding: BindingParams<'_>,
    names: &[String],
) -> Result<String, ManualError> {
    let base_effective = request_with_messages(request, &loaded.effective_messages);
    let input = ChainInput {
        execution,
        config,
        config_value,
        target,
        canonical,
        request,
        effective: &base_effective,
        session_id,
        agent_id,
        binding,
        trigger: Trigger::Manual,
        projection: &loaded.projection,
        names,
    };
    let outcome = run_chain(&input).await?;
    let Some(applied) = outcome.applied else {
        let reason = if outcome.public_reasons.is_empty() {
            "no compaction strategy is configured".to_string()
        } else {
            outcome.public_reasons.join("; ")
        };
        return Err(ManualError::Public { reason });
    };
    let validated = outcome.validated;
    let projection = outcome.projection;
    let effective = outcome.effective;
    let native = outcome.native;
    loaded.state.target_policy = None;
    publish_projection(
        execution,
        &mut loaded.state,
        &projection,
        request,
        &effective.messages,
        &native,
        !validated,
    )
    .await?;
    loaded.projection = projection;
    loaded.effective_messages = effective.messages;
    loaded.native = native;
    loaded.dirty = false;
    let strategy_name = declared_strategy_label(&applied).unwrap_or("the selected strategy");
    Ok(format!("Compacted context using {strategy_name}"))
}

async fn manual_restore(
    execution: &dyn ContextExecution,
    request: &LlmRequest,
    reference: &str,
    canonical: &[DialogMessage],
    loaded: &mut LoadedProjection,
    binding: BindingParams<'_>,
) -> Result<String, ManualError> {
    let mut matched: Vec<Replacement> = loaded
        .projection
        .replacements
        .iter()
        .filter(|replacement| replacement.reference == reference)
        .cloned()
        .collect();
    if matched.is_empty() {
        let scope = files::scope_fingerprint(binding.session_id, binding.agent_id);
        let index = files::resolve_source_reference(canonical, scope, reference)
            .map_err(|_| manual_failure("the selected context reference is unknown or stale"))?;
        matched = loaded
            .projection
            .replacements
            .iter()
            .filter(|replacement| replacement.start <= index && index < replacement.end)
            .cloned()
            .collect();
        if matched.is_empty() {
            return Err(manual_failure(
                "the selected context reference does not identify a compacted replacement",
            ));
        }
    }
    for replacement in &matched {
        if !projection::replacement_valid(replacement, canonical, canonical, &binding)
            .map_err(manual_map("the selected compacted replacement could not be validated"))?
        {
            return Err(manual_failure(
                "the selected compacted replacement is stale or incompatible",
            ));
        }
    }
    let removed: Vec<String> = matched
        .iter()
        .map(|replacement| replacement.reference.clone())
        .collect();
    let mut candidate = loaded.projection.clone();
    candidate
        .replacements
        .retain(|replacement| !removed.contains(&replacement.reference));
    if matched.iter().any(|replacement| {
        replacement.strategy == summary::HANDOFF
            && replacement.start == 0
            && replacement.end >= candidate.logical_start
    }) {
        // A rollover window and its covering handoff are indivisible.
        candidate.logical_start = 0;
    }
    candidate.native = None;
    loaded.state.target_policy = None;
    projection::validate_candidate(&candidate, canonical, canonical, &binding)
        .map_err(manual_map("the restored context did not pass validation"))?;
    let effective = projection::apply(&candidate, canonical, &binding)
        .map_err(manual_map("the restored context did not pass validation"))?;
    publish_projection(
        execution,
        &mut loaded.state,
        &candidate,
        request,
        &effective,
        &None,
        true,
    )
    .await?;
    loaded.effective_messages = effective;
    loaded.projection = candidate;
    loaded.dirty = false;
    Ok("Restored compacted context".to_string())
}

async fn manual_prune(
    execution: &dyn ContextExecution,
    request: &LlmRequest,
    reference: &str,
    canonical: &[DialogMessage],
    loaded: &mut LoadedProjection,
    generation: &str,
    binding: BindingParams<'_>,
) -> Result<String, ManualError> {
    let (replacement, _report) = strategies::prune(
        reference,
        canonical,
        &loaded.projection,
        &binding,
        generation,
    )
    .map_err(manual_map(
        "the selected reference is stale, invalid, or does not identify a prunable settled unit",
    ))?;
    let mut candidate = loaded.projection.clone();
    candidate.replacements.push(replacement);
    candidate.replacements.sort_by(|left, right| {
        (left.start, left.end).cmp(&(right.start, right.end))
    });
    candidate.native = None;
    loaded.state.target_policy = None;
    projection::validate_candidate(&candidate, canonical, canonical, &binding)
        .map_err(manual_map("the pruned context did not pass validation"))?;
    let effective = projection::apply(&candidate, canonical, &binding)
        .map_err(manual_map("the pruned context did not pass validation"))?;
    publish_projection(
        execution,
        &mut loaded.state,
        &candidate,
        request,
        &effective,
        &None,
        true,
    )
    .await?;
    loaded.projection = candidate;
    loaded.effective_messages = effective;
    loaded.dirty = false;
    Ok("Pruned selected context history".to_string())
}

async fn manual_relevance(
    execution: &dyn ContextExecution,
    request: &LlmRequest,
    query: &str,
    canonical: &[DialogMessage],
    loaded: &mut LoadedProjection,
    generation: &str,
    binding: BindingParams<'_>,
) -> Result<String, ManualError> {
    if query.trim().is_empty() {
        return Err(manual_failure("the relevance query must not be empty"));
    }
    let (replacements, _report) = strategies::relevance(
        query,
        canonical,
        &loaded.projection,
        &binding,
        generation,
    )
    .map_err(manual_map(
        "relevance compaction could not evaluate the current settled context",
    ))?;
    if replacements.is_empty() {
        return Err(manual_failure(
            "relevance compaction found no eligible settled context to compact",
        ));
    }
    let mut candidate = loaded.projection.clone();
    candidate
        .replacements
        .retain(|replacement| replacement.strategy != strategies::RELEVANCE);
    candidate.replacements.extend(replacements);
    candidate.replacements.sort_by(|left, right| {
        (left.start, left.end).cmp(&(right.start, right.end))
    });
    candidate.native = None;
    loaded.state.target_policy = None;
    projection::validate_candidate(&candidate, canonical, canonical, &binding)
        .map_err(manual_map("the selected relevant context did not pass validation"))?;
    let effective = projection::apply(&candidate, canonical, &binding)
        .map_err(manual_map("the selected relevant context did not pass validation"))?;
    publish_projection(
        execution,
        &mut loaded.state,
        &candidate,
        request,
        &effective,
        &None,
        true,
    )
    .await?;
    loaded.projection = candidate;
    loaded.effective_messages = effective;
    loaded.dirty = false;
    Ok("Compacted relevant context history".to_string())
}

async fn handoff_replacement(
    execution: &dyn ContextExecution,
    config: &ContextConfig,
    target: &ModelSpec,
    canonical: &[DialogMessage],
    logical_start: usize,
    session_id: &str,
) -> Result<Replacement, ManualError> {
    let boundary = projection::eligible_prefix_boundary(canonical, session_id)
        .map_err(manual_map("handoff context eligibility could not be evaluated"))?;
    if boundary == 0 || boundary <= logical_start {
        return Err(manual_failure(
            "no eligible settled context is available for handoff",
        ));
    }
    let input = summary::SummaryInput {
        execution,
        config,
        current_target: target,
        history: canonical,
        start: 0,
        end: boundary,
        previous: None,
    };
    summary::handoff(input).await.map_err(manual_map(
        "context handoff summary could not be generated",
    ))
}

async fn manual_handoff(
    execution: &dyn ContextExecution,
    request: &LlmRequest,
    config: &ContextConfig,
    target: &ModelSpec,
    canonical: &[DialogMessage],
    loaded: &mut LoadedProjection,
    binding: BindingParams<'_>,
) -> Result<String, ManualError> {
    let replacement = handoff_replacement(
        execution,
        config,
        target,
        canonical,
        loaded.projection.logical_start,
        binding.session_id,
    )
    .await?;
    let candidate = ProjectionState {
        logical_start: loaded.projection.logical_start,
        replacements: vec![replacement],
        native: None,
    };
    loaded.state.target_policy = None;
    projection::validate_candidate(&candidate, canonical, canonical, &binding)
        .map_err(manual_map("the context handoff did not pass validation"))?;
    let effective = projection::apply(&candidate, canonical, &binding)
        .map_err(manual_map("the context handoff did not pass validation"))?;
    publish_projection(
        execution,
        &mut loaded.state,
        &candidate,
        request,
        &effective,
        &None,
        true,
    )
    .await?;
    loaded.projection = candidate;
    loaded.effective_messages = effective;
    loaded.dirty = false;
    Ok("Prepared context handoff".to_string())
}

async fn manual_rollover(
    execution: &dyn ContextExecution,
    request: &LlmRequest,
    config: &ContextConfig,
    target: &ModelSpec,
    canonical: &[DialogMessage],
    loaded: &mut LoadedProjection,
    binding: BindingParams<'_>,
) -> Result<String, ManualError> {
    let boundary = projection::eligible_prefix_boundary(canonical, binding.session_id)
        .map_err(manual_map("rollover context eligibility could not be evaluated"))?;
    if boundary == 0 || boundary <= loaded.projection.logical_start {
        return Err(manual_failure(
            "there is no eligible settled context to advance the context window past",
        ));
    }
    let mut existing = None;
    for replacement in &loaded.projection.replacements {
        if replacement.strategy == summary::HANDOFF
            && replacement.start == 0
            && replacement.end == boundary
            && projection::replacement_valid(replacement, canonical, canonical, &binding)
                .map_err(manual_map("the rollover handoff snapshot could not be validated"))?
        {
            existing = Some(replacement.clone());
            break;
        }
    }
    let replacement = match existing {
        Some(replacement) => replacement,
        None => {
            handoff_replacement(
                execution,
                config,
                target,
                canonical,
                loaded.projection.logical_start,
                binding.session_id,
            )
            .await?
        }
    };
    let candidate = ProjectionState {
        logical_start: boundary,
        replacements: vec![replacement],
        native: None,
    };
    loaded.state.target_policy = None;
    projection::validate_candidate(&candidate, canonical, canonical, &binding)
        .map_err(manual_map("the advanced context window did not pass validation"))?;
    let effective = projection::apply(&candidate, canonical, &binding)
        .map_err(manual_map("the advanced context window did not pass validation"))?;
    publish_projection(
        execution,
        &mut loaded.state,
        &candidate,
        request,
        &effective,
        &None,
        true,
    )
    .await?;
    loaded.projection = candidate;
    loaded.effective_messages = effective;
    loaded.dirty = false;
    Ok("Advanced the context window".to_string())
}

/// Execute one manual `/compact` action atomically, publishing at most one validated state.
pub(crate) async fn manual(
    execution: &dyn ContextExecution,
    action: &ManualAction,
) -> Result<String, ManualError> {
    check_cancel(execution)?;
    let config = config::resolve_for(execution)
        .map_err(manual_map("context configuration is invalid"))?;
    let config_value = config_value(&config)?;
    let (session_id, agent_id) = identities(execution)?;
    let target = manual_target(execution)
        .map_err(manual_map("no physical model target is available"))?;
    let canonical = execution.lease().load_messages(execution.agent_id()).await?;
    let binding = BindingParams {
        session_id: &session_id,
        agent_id: &agent_id,
        target: &target,
        config: &config_value,
    };
    let request = base_request(&target, canonical.clone());
    let mut stored = state::load(execution).await?;
    let forked = state::normalize_fork(execution, &mut stored)?;
    let mut loaded = validate_loaded(
        stored,
        &canonical,
        &request.messages,
        &request,
        &target,
        &binding,
        forked,
    )?;
    let generation = projection::source_generation(&canonical)?;
    match action {
        ManualAction::Chain => {
            let names = config.strategy_order.clone();
            manual_chain(
                execution,
                &config,
                &config_value,
                &target,
                &canonical,
                &request,
                &mut loaded,
                &session_id,
                &agent_id,
                binding,
                &names,
            )
            .await
        }
        ManualAction::Strategy(name) => {
            if !strategy_names().iter().any(|registered| registered == name) {
                return Err(manual_failure("the requested strategy is not registered"));
            }
            let names = vec![name.clone()];
            manual_chain(
                execution,
                &config,
                &config_value,
                &target,
                &canonical,
                &request,
                &mut loaded,
                &session_id,
                &agent_id,
                binding,
                &names,
            )
            .await
        }
        ManualAction::Restore(reference) => {
            manual_restore(execution, &request, reference, &canonical, &mut loaded, binding).await
        }
        ManualAction::Prune(reference) => {
            manual_prune(
                execution,
                &request,
                reference,
                &canonical,
                &mut loaded,
                &generation,
                binding,
            )
            .await
        }
        ManualAction::Relevance(query) => {
            manual_relevance(
                execution,
                &request,
                query,
                &canonical,
                &mut loaded,
                &generation,
                binding,
            )
            .await
        }
        ManualAction::Handoff => {
            manual_handoff(
                execution,
                &request,
                &config,
                &target,
                &canonical,
                &mut loaded,
                binding,
            )
            .await
        }
        ManualAction::Rollover => {
            manual_rollover(
                execution,
                &request,
                &config,
                &target,
                &canonical,
                &mut loaded,
                binding,
            )
            .await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::Scope;
    use rcode_protocol::{AgentBlob, AgentId, SessionId, SessionLease};
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    fn block_on<F: Future>(future: F) -> F::Output {
        use std::task::{Context, Poll, Waker};
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        let mut future = std::pin::pin!(future);
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(output) => return output,
                Poll::Pending => {}
            }
        }
    }

    fn target() -> ModelSpec {
        ModelSpec::parse("provider/model:default").unwrap()
    }

    fn config() -> ContextConfig {
        ContextConfig::default()
    }

    fn observation(input: Option<u64>, output: Option<u64>, window: Option<u64>) -> ContextObservation {
        ContextObservation {
            model: target(),
            input_tokens: input,
            output_tokens: output,
            context_window: window,
        }
    }

    struct FakeLease {
        session: SessionId,
        messages: Vec<DialogMessage>,
        blob: Mutex<Option<AgentBlob>>,
        saves: AtomicUsize,
        reject_save: AtomicBool,
        save_attempts: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl SessionLease for FakeLease {
        fn session_id(&self) -> &SessionId {
            &self.session
        }

        async fn load_agent_blob(
            &self,
            _agent_id: &AgentId,
            _namespace: &str,
        ) -> CoreResult<Option<AgentBlob>> {
            Ok(self.blob.lock().unwrap().clone())
        }

        async fn save_agent_blob(
            &self,
            _agent_id: &AgentId,
            _namespace: &str,
            expected_revision: Option<u64>,
            blob: &AgentBlob,
        ) -> CoreResult<bool> {
            self.save_attempts.fetch_add(1, Ordering::SeqCst);
            if self.reject_save.load(Ordering::SeqCst) {
                return Err(CoreError::Config("lease lost".into()));
            }
            let mut slot = self.blob.lock().unwrap();
            let current = slot.as_ref().map(|value| value.revision);
            if current != expected_revision {
                return Ok(false);
            }
            *slot = Some(blob.clone());
            self.saves.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        }

        async fn append_message(
            &self,
            _agent_id: &AgentId,
            _message: DialogMessage,
        ) -> CoreResult<()> {
            Err(CoreError::Config("append is unsupported in test lease".into()))
        }

        async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            Ok(self.messages.clone())
        }

        async fn fork_messages(
            &self,
            _source_agent: &AgentId,
            _target_agent: &AgentId,
        ) -> CoreResult<()> {
            Err(CoreError::Config("fork is unsupported in test lease".into()))
        }

        async fn release(&self) -> CoreResult<()> {
            Ok(())
        }
    }

    struct FakeExecution {
        scope: Scope,
        lease: Arc<FakeLease>,
        agent: AgentId,
        models: Vec<ModelSpec>,
        summary: Option<String>,
        native: Option<NativeCompaction>,
        native_error: Option<String>,
        native_binding: Option<(String, rcode_protocol::NativeContinuationDialect)>,
        reject_projection: Option<String>,
        cancel_on_replay: bool,
        summary_prompts: Mutex<Vec<String>>,
        resolved: Mutex<Vec<Option<String>>>,
        pause_summary: bool,
        native_calls: AtomicUsize,
        summary_calls: AtomicUsize,
        replay_calls: AtomicUsize,
        staged: Mutex<Vec<rcode_protocol::ContextDecision>>,
        stage_calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ContextExecution for FakeExecution {
        fn scope(&self) -> &Scope {
            &self.scope
        }

        fn lease(&self) -> &dyn SessionLease {
            self.lease.as_ref()
        }

        fn agent_id(&self) -> &AgentId {
            &self.agent
        }

        fn resolve_models(&self, selection: Option<&str>) -> CoreResult<Vec<ModelSpec>> {
            self.resolved.lock().unwrap().push(selection.map(str::to_owned));
            Ok(self.models.clone())
        }

        async fn summarize(
            &self,
            _target: &ModelSpec,
            request: &LlmRequest,
        ) -> CoreResult<rcode_protocol::LlmResponse> {
            self.summary_calls.fetch_add(1, Ordering::SeqCst);
            if self.pause_summary {
                let mut paused = false;
                std::future::poll_fn(|_| {
                    if paused {
                        std::task::Poll::Ready(())
                    } else {
                        paused = true;
                        std::task::Poll::Pending
                    }
                }).await;
            }
            self.summary_prompts.lock().unwrap().push(request.messages[0].content.clone());
            let Some(content) = self.summary.as_ref() else {
                return Err(CoreError::Config("summarize is unsupported in test execution".into()));
            };
            Ok(rcode_protocol::LlmResponse {
                message: DialogMessage::assistant(content.clone(), Vec::new(), 0),
                finish_reason: rcode_protocol::FinishReason::Stop,
                usage: rcode_protocol::TokenUsage::default(),
                request_output_duration_ns: None,
                extra: Default::default(),
            })
        }

        async fn compact_native(
            &self,
            _target: &ModelSpec,
            _request: &LlmRequest,
        ) -> CoreResult<Option<NativeCompaction>> {
            self.native_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(message) = self.native_error.as_ref() {
                return Err(CoreError::External {
                    extension: "context_management".into(),
                    message: message.clone(),
                });
            }
            Ok(self.native.clone())
        }

        async fn validate_projection(
            &self,
            _request: &LlmRequest,
            projection: &ContextProjection,
        ) -> CoreResult<()> {
            self.replay_calls.fetch_add(1, Ordering::SeqCst);
            if self.cancel_on_replay {
                self.scope.cancel();
            }
            if let (Some(native), Some((scope, dialect))) =
                (projection.native.as_ref(), self.native_binding.as_ref())
            {
                if &native.scope != scope || native.dialect != *dialect {
                    return Err(CoreError::Config(
                        "runtime replay rejected: native scope/dialect mismatch".into(),
                    ));
                }
            }
            match &self.reject_projection {
                Some(reason) => Err(CoreError::Config(format!("runtime replay rejected: {reason}"))),
                None => Ok(()),
            }
        }

        fn stage_decisions(&self, decisions: Vec<rcode_protocol::ContextDecision>) {
            self.stage_calls.fetch_add(1, Ordering::SeqCst);
            *self.staged.lock().unwrap() = decisions;
        }

        async fn close(self: Box<Self>) -> CoreResult<()> {
            Ok(())
        }
    }

    fn execution(
        messages: Vec<DialogMessage>,
        blob: Option<AgentBlob>,
    ) -> FakeExecution {
        let lease = Arc::new(FakeLease {
            session: SessionId("session.one".into()),
            messages: identified(messages),
            blob: Mutex::new(blob),
            saves: AtomicUsize::new(0),
            reject_save: AtomicBool::new(false),
            save_attempts: AtomicUsize::new(0),
        });
        let scope = Scope::new_root(Default::default());
        FakeExecution {
            scope,
            lease,
            agent: AgentId("session.one.agent-0".into()),
            models: vec![target()],
            summary: None,
            native: None,
            native_error: None,
            native_binding: None,
            reject_projection: None,
            cancel_on_replay: false,
            summary_prompts: Mutex::new(Vec::new()),
            resolved: Mutex::new(Vec::new()),
            pause_summary: false,
            native_calls: AtomicUsize::new(0),
            summary_calls: AtomicUsize::new(0),
            replay_calls: AtomicUsize::new(0),
            staged: Mutex::new(Vec::new()),
            stage_calls: AtomicUsize::new(0),
        }
    }

    fn identified(mut messages: Vec<DialogMessage>) -> Vec<DialogMessage> {
        for (index, message) in messages.iter_mut().enumerate() {
            if message.id.is_none() {
                message.id = Some(rcode_protocol::MessageId::new(format!("msg-{index}")));
            }
        }
        for index in 1..messages.len() {
            if messages[index].role == rcode_protocol::Role::Assistant
                && messages[index].tool_call_id.is_none()
                && !messages[index].content.is_empty()
                && matches!(messages[index - 1].role, rcode_protocol::Role::User | rcode_protocol::Role::Tool)
            {
                let Some(reply_id) = messages[index].id.clone() else { continue };
                let Some(input_id) = messages[index - 1].id.clone() else { continue };
                let proof = rcode_protocol::AcceptedReplyProof::new(
                    rcode_protocol::SessionId("session.one".into()),
                    rcode_protocol::AgentId("session.one.agent-0".into()),
                    reply_id,
                    input_id,
                );
                let _ = proof.write_to_message(&mut messages[index]);
            }
        }
        messages
    }

    fn request(messages: Vec<DialogMessage>) -> LlmRequest {
        base_request(&target(), identified(messages))
    }

    fn replacement(
        strategy: &str,
        canonical: &[DialogMessage],
        start: usize,
        end: usize,
        content: &str,
    ) -> Replacement {
        let source = canonical[start..end].to_vec();
        let scope = files::scope_fingerprint("session.one", "session.one.agent-0");
        let derived_id = files::derived_message_id(strategy, scope, &source).unwrap();
        let reference = files::replacement_reference(scope, &derived_id, &source).unwrap();
        let mut message = DialogMessage::system(content, canonical[start].timestamp_ms);
        message.id = Some(derived_id);
        Replacement {
            reference,
            start,
            end,
            source,
            replacement: vec![message],
            strategy: strategy.into(),
            model: target(),
            config: config_value(&config()).unwrap(),
            session_id: "session.one".into(),
            agent_id: "session.one.agent-0".into(),
            source_generation: projection::source_generation(&canonical[..end]).unwrap(),
        }
    }

    fn stored_blob(state: &StoredState) -> AgentBlob {
        AgentBlob {
            version: 1,
            revision: 1,
            payload: serde_json::to_vec(state).unwrap(),
        }
    }

    #[test]
    fn registry_names_are_actual_available_strategies() {
        assert_eq!(
            strategy_names(),
            vec![NATIVE_STRATEGY.to_string(), SUMMARY_STRATEGY.to_string()]
        );
    }

    #[test]
    fn measured_trigger_requires_known_usage_window_and_matching_model() {
        let config = config();
        // Window 1000 -> input budget floor(1000 * 0.85) = 850; threshold 0.90 -> 765.
        assert!(!should_trigger(&Some(observation(Some(764), Some(0), Some(1000))), &target(), Some(1000), &config));
        assert!(should_trigger(&Some(observation(Some(765), Some(0), Some(1000))), &target(), Some(1000), &config));
        assert!(should_trigger(&Some(observation(Some(700), Some(65), None)), &target(), Some(1000), &config));
        // Unknown usage/window never triggers; zero is distinct from absent but still measured.
        assert!(!should_trigger(&Some(observation(Some(900), Some(0), None)), &target(), None, &config));
        assert!(!should_trigger(&Some(observation(Some(900), None, Some(1000))), &target(), Some(1000), &config));
        assert!(!should_trigger(&None, &target(), Some(1000), &config));
        // Only the current effective window drives ratios; a prior observation window is never used.
        assert!(!should_trigger(&Some(observation(Some(900), Some(0), Some(1000))), &target(), None, &config));
        assert!(should_trigger(&Some(observation(Some(900), Some(0), Some(1000))), &target(), Some(500), &config));
        let other = ModelSpec::parse("provider/other:default").unwrap();
        assert!(!should_trigger(&Some(observation(Some(900), Some(0), Some(1000))), &other, Some(1000), &config));
    }

    #[test]
    fn threshold_tokens_takes_precedence_over_ratio_and_works_without_window() {
        let mut earlier = config();
        earlier.threshold_tokens = Some(500);
        // Unknown window still triggers from fixed token count.
        assert!(!should_trigger(&Some(observation(Some(499), Some(0), None)), &target(), None, &earlier));
        assert!(should_trigger(&Some(observation(Some(400), Some(100), None)), &target(), None, &earlier));
        // Known window 1000 has ratio trigger 765; threshold_tokens 500 triggers earlier.
        assert!(!should_trigger(&Some(observation(Some(499), Some(0), Some(1000))), &target(), Some(1000), &earlier));
        assert!(should_trigger(&Some(observation(Some(500), Some(0), Some(1000))), &target(), Some(1000), &earlier));
        // Known window 1000 has ratio trigger 765; threshold_tokens 900 takes precedence (not OR).
        let mut later = config();
        later.threshold_tokens = Some(900);
        assert!(!should_trigger(&Some(observation(Some(800), Some(0), Some(1000))), &target(), Some(1000), &later));
        assert!(should_trigger(&Some(observation(Some(900), Some(0), Some(1000))), &target(), Some(1000), &later));
        // Still requires measured usage, non-overflowing sum, and matching target model.
        assert!(!should_trigger(&None, &target(), None, &earlier));
        assert!(!should_trigger(&Some(observation(Some(600), None, None)), &target(), None, &earlier));
        assert!(!should_trigger(&Some(observation(None, Some(600), None)), &target(), None, &earlier));
        assert!(!should_trigger(&Some(observation(Some(u64::MAX), Some(1), None)), &target(), None, &earlier));
        let other = ModelSpec::parse("provider/other:default").unwrap();
        assert!(!should_trigger(&Some(observation(Some(600), Some(0), None)), &other, None, &earlier));
        // Omitting threshold_tokens falls back to ratio calculation.
        let ratio_only = config();
        assert!(!should_trigger(&Some(observation(Some(764), Some(0), Some(1000))), &target(), Some(1000), &ratio_only));
        assert!(should_trigger(&Some(observation(Some(765), Some(0), Some(1000))), &target(), Some(1000), &ratio_only));
    }

    #[test]
    fn cancelled_before_dispatch_publishes_nothing() {
        block_on(async {
            let execution = self::execution(
                vec![DialogMessage::system("sys", 0), DialogMessage::user("hi", 1)],
                None,
            );
            execution.scope.cancel();
            let request = request(vec![DialogMessage::system("sys", 0), DialogMessage::user("hi", 1)]);
            let failure = before_dispatch(&execution, &request, &target(), None)
                .await
                .unwrap_err();
            assert!(matches!(failure, CoreError::Cancelled));
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
        });
    }

    #[test]
    fn unknown_explicit_strategy_fails_without_mutation() {
        block_on(async {
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes { version: 3, text: "keep notes".into() },
                observation: Some(observation(Some(10), Some(2), Some(1000))),
                projection: None,
            };
            let execution = self::execution(
                vec![DialogMessage::system("sys", 0), DialogMessage::user("hi", 1)],
                Some(stored_blob(&state)),
            );
            let failure = manual(&execution, &ManualAction::Strategy("missing".into()))
                .await
                .unwrap_err();
            assert_eq!(failure.to_string(), "the requested strategy is not registered");
            assert!(!failure.to_string().contains("missing"));
            assert!(matches!(failure, ManualError::Public { .. }));
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(blob.revision, 1);
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(persisted.notes.text, "keep notes");
            assert_eq!(persisted.notes.version, 3);
        });
    }

    #[test]
    fn overflow_without_settled_context_returns_none_and_keeps_state() {
        block_on(async {
            let messages = vec![DialogMessage::system("sys", 0), DialogMessage::user("hi", 1)];
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes { version: 1, text: "notes".into() },
                observation: Some(observation(Some(50), Some(5), Some(1000))),
                projection: None,
            };
            let execution = self::execution(messages.clone(), Some(stored_blob(&state)));
            let result = on_overflow(&execution, &request(messages), &target(), Some(1000))
                .await
                .unwrap();
            assert!(result.is_none());
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
        });
    }

    #[test]
    fn restore_removes_valid_replacement_atomically_preserving_notes_and_observation() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("second", 3),
            ]);
            let replacement = replacement("prune", &canonical, 1, 3, "[omitted]");
            let reference = replacement.reference.clone();
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes { version: 4, text: "notes stay".into() },
                observation: Some(observation(Some(11), Some(2), Some(1000))),
                projection: Some(ProjectionState {
                    logical_start: 0,
                    replacements: vec![replacement],
                    native: None,
                }),
            };
            let execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            let message = manual(&execution, &ManualAction::Restore(reference.clone()))
                .await
                .unwrap();
            assert_eq!(message, "Restored compacted context");
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(blob.revision, 2);
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(persisted.notes.text, "notes stay");
            assert_eq!(persisted.notes.version, 4);
            assert_eq!(persisted.observation.as_ref().unwrap().input_tokens, Some(11));
            assert!(persisted.projection.is_none());
        });
    }

    #[test]
    fn before_dispatch_applies_valid_replacement_without_saving() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("second", 3),
            ]);
            let replacement = replacement("prune", &canonical, 1, 3, "[omitted]");
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes::default(),
                observation: None,
                projection: Some(ProjectionState {
                    logical_start: 0,
                    replacements: vec![replacement],
                    native: None,
                }),
            };
            let execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            let projection = before_dispatch(&execution, &request(canonical), &target(), None)
                .await
                .unwrap();
            assert_eq!(projection.messages.len(), 3);
            assert_eq!(projection.messages[1].content, "[omitted]");
            assert_eq!(projection.messages[2].content, "second");
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
        });
    }

    #[test]
    fn projection_bindings_survive_trigger_reload_empty_and_reenable() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let legacy_replacement = replacement("prune", &canonical, 1, 3, "[omitted]");
            assert_eq!(
                legacy_replacement.config["triggers"],
                serde_json::json!(["usage_threshold", "context_overflow"])
            );
            let replacement_state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes::default(),
                observation: None,
                projection: Some(ProjectionState {
                    logical_start: 0,
                    replacements: vec![legacy_replacement],
                    native: None,
                }),
            };
            let rollover_state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes::default(),
                observation: None,
                projection: Some(ProjectionState {
                    logical_start: 2,
                    replacements: vec![replacement("handoff", &canonical, 0, 2, "handoff")],
                    native: None,
                }),
            };

            for (label, configuration) in [
                ("empty reload", serde_json::json!({"triggers": []})),
                (
                    "re-enabled",
                    serde_json::json!({"triggers": ["usage_threshold", "context_overflow"]}),
                ),
            ] {
                let mut exec =
                    self::execution(canonical.clone(), Some(stored_blob(&replacement_state)));
                exec.scope = scope_with(configuration.clone());
                let projection =
                    before_dispatch(&exec, &request(canonical.clone()), &target(), None)
                        .await
                        .unwrap();
                assert_eq!(projection.messages.len(), 3, "{label}");
                assert_eq!(projection.messages[1].content, "[omitted]", "{label}");
                assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 0, "{label}");

                let mut exec =
                    self::execution(canonical.clone(), Some(stored_blob(&rollover_state)));
                exec.scope = scope_with(configuration);
                let projection =
                    before_dispatch(&exec, &request(canonical.clone()), &target(), None)
                        .await
                        .unwrap();
                assert_eq!(projection.messages.len(), 3, "{label}");
                assert_eq!(projection.messages[0].content, "handoff", "{label}");
                assert_eq!(&projection.messages[1..], &canonical[2..], "{label}");
                assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 0, "{label}");
            }

            // Any other config drift still invalidates replacements and rollovers.
            let mut exec =
                self::execution(canonical.clone(), Some(stored_blob(&replacement_state)));
            exec.scope = scope_with(serde_json::json!({"triggers": [], "threshold": 0.8}));
            let projection = before_dispatch(&exec, &request(canonical.clone()), &target(), None)
                .await
                .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 1);

            let mut exec = self::execution(canonical.clone(), Some(stored_blob(&rollover_state)));
            exec.scope = scope_with(serde_json::json!({"triggers": [], "threshold": 0.8}));
            let projection = before_dispatch(&exec, &request(canonical.clone()), &target(), None)
                .await
                .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn before_dispatch_discards_stale_replacement_and_preserves_independent_state() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("second", 3),
            ]);
            let mut source = canonical[1..3].to_vec();
            source[0].content = "changed upstream".into();
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes { version: 7, text: "independent".into() },
                observation: Some(observation(Some(12), Some(3), Some(1000))),
                projection: Some(ProjectionState {
                    logical_start: 0,
                    replacements: vec![Replacement {
                        reference: "stale:1-3:0000000000000000".into(),
                        start: 1,
                        end: 3,
                        source,
                        replacement: vec![DialogMessage::system("[omitted]", 1)],
                        strategy: "prune".into(),
                        model: target(),
                        config: config_value(&config()).unwrap(),
                        session_id: "session.one".into(),
                        agent_id: "session.one.agent-0".into(),
                        source_generation: "stale".into(),
                    }],
                    native: None,
                }),
            };
            let execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            let projection = before_dispatch(&execution, &request(canonical.clone()), &target(), None)
                .await
                .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(blob.revision, 2);
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(persisted.notes.text, "independent");
            assert_eq!(persisted.notes.version, 7);
            assert_eq!(persisted.observation.as_ref().unwrap().input_tokens, Some(12));
            assert!(persisted.projection.is_none());
        });
    }

    #[test]
    fn replay_validation_rejection_commits_nothing() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("second", 3),
            ]);
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes { version: 7, text: "independent".into() },
                observation: Some(observation(Some(12), Some(3), Some(1000))),
                projection: Some(ProjectionState {
                    logical_start: 0,
                    replacements: vec![Replacement {
                        reference: "stale:1-3:0000000000000000".into(),
                        start: 1,
                        end: 3,
                        source: {
                            let mut source = canonical[1..3].to_vec();
                            source[0].content = "changed upstream".into();
                            source
                        },
                        replacement: vec![DialogMessage::system("[omitted]", 1)],
                        strategy: "prune".into(),
                        model: target(),
                        config: config_value(&config()).unwrap(),
                        session_id: "session.one".into(),
                        agent_id: "session.one.agent-0".into(),
                        source_generation: "stale".into(),
                    }],
                    native: None,
                }),
            };
            let mut execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            execution.reject_projection = Some("native replay unavailable".into());
            let failure = before_dispatch(&execution, &request(canonical), &target(), None)
                .await
                .unwrap_err();
            assert!(failure.to_string().contains("replay rejected"), "{failure}");
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
            assert_eq!(execution.stage_calls.load(Ordering::SeqCst), 0);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(blob.revision, 1);
        });
    }

    #[test]
    fn before_dispatch_stages_identity_decisions_once() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", Vec::new(), 2),
            ]);
            let execution = self::execution(canonical.clone(), None);
            let projection = before_dispatch(
                &execution,
                &request(canonical.clone()),
                &target(),
                None,
            )
            .await
            .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(execution.stage_calls.load(Ordering::SeqCst), 1);
            let staged = execution.staged.lock().unwrap().clone();
            assert_eq!(staged.len(), 3);
            assert!(staged
                .iter()
                .all(|decision| decision.action == rcode_protocol::ContextDecisionAction::Included));
            assert!(staged.iter().all(|decision| !decision.refs.is_empty()));
            assert!(staged.iter().all(|decision| decision.token_delta.is_none()));
        });
    }

    #[test]
    fn trigger_configuration_gates_threshold_and_overflow_independently() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes::default(),
                observation: Some(observation(Some(900), Some(50), Some(1000))),
                projection: None,
            };

            // Overflow disabled: typed overflow performs no mutation or save.
            let mut overflow_document = rcode_core::ConfigDocument::new();
            overflow_document.insert(
                "context_management".into(),
                serde_json::json!({"triggers": ["usage_threshold"]}),
            );
            let mut exec = self::execution(canonical.clone(), Some(stored_blob(&state)));
            exec.scope = Scope::new_root(overflow_document);
            exec.summary = Some("should not run".into());
            let result = on_overflow(&exec, &request(canonical.clone()), &target(), Some(1000))
                .await
                .unwrap();
            assert!(result.is_none());
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 0);

            // Usage threshold disabled: high measured usage performs no compaction or save.
            let mut threshold_document = rcode_core::ConfigDocument::new();
            threshold_document.insert(
                "context_management".into(),
                serde_json::json!({"triggers": ["context_overflow"]}),
            );
            let mut exec = self::execution(canonical.clone(), Some(stored_blob(&state)));
            exec.scope = Scope::new_root(threshold_document);
            exec.summary = Some("should not run".into());
            let projection =
                before_dispatch(&exec, &request(canonical.clone()), &target(), Some(1000))
                    .await
                    .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 0);

            // Empty triggers disable both automatic triggers including overflow, while manual compaction stays.
            let mut disabled_document = rcode_core::ConfigDocument::new();
            disabled_document.insert(
                "context_management".into(),
                serde_json::json!({"triggers": []}),
            );
            let mut exec = self::execution(canonical.clone(), Some(stored_blob(&state)));
            exec.scope = Scope::new_root(disabled_document);
            exec.summary = Some("should not run".into());
            let projection =
                before_dispatch(&exec, &request(canonical.clone()), &target(), Some(1000))
                    .await
                    .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 0);

            let mut disabled_overflow = rcode_core::ConfigDocument::new();
            disabled_overflow.insert(
                "context_management".into(),
                serde_json::json!({"triggers": []}),
            );
            let mut exec = self::execution(canonical.clone(), Some(stored_blob(&state)));
            exec.scope = Scope::new_root(disabled_overflow);
            exec.summary = Some("should not run".into());
            let result = on_overflow(&exec, &request(canonical.clone()), &target(), Some(1000))
                .await
                .unwrap();
            assert!(result.is_none());
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 0);

            let mut manual_document = rcode_core::ConfigDocument::new();
            manual_document.insert(
                "context_management".into(),
                serde_json::json!({"triggers": []}),
            );
            let mut exec = self::execution(canonical.clone(), Some(stored_blob(&state)));
            exec.scope = Scope::new_root(manual_document);
            exec.summary = Some("manual summary".into());
            let message = manual(&exec, &ManualAction::Chain).await.unwrap();
            assert_eq!(message, "Compacted context using incremental summary");
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 1);

            // Context overflow recovers without any usage observation or effective window.
            let mut overflow_only = rcode_core::ConfigDocument::new();
            overflow_only.insert(
                "context_management".into(),
                serde_json::json!({"triggers": ["context_overflow"]}),
            );
            let mut exec = self::execution(canonical.clone(), None);
            exec.scope = Scope::new_root(overflow_only);
            exec.summary = Some("overflow summary".into());
            let projection = on_overflow(&exec, &request(canonical.clone()), &target(), None)
                .await
                .unwrap()
                .expect("overflow recovery");
            assert!(projection
                .messages
                .iter()
                .any(|message| message.role == rcode_protocol::Role::System
                    && message.content == "overflow summary"));
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 1);

            // threshold_tokens triggers without a known window when usage_threshold is enabled.
            let unknown_window_state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes::default(),
                observation: Some(observation(Some(400), Some(100), None)),
                projection: None,
            };
            let mut fixed_enabled = rcode_core::ConfigDocument::new();
            fixed_enabled.insert(
                "context_management".into(),
                serde_json::json!({"threshold_tokens": 500}),
            );
            let mut exec = self::execution(canonical.clone(), Some(stored_blob(&unknown_window_state)));
            exec.scope = Scope::new_root(fixed_enabled);
            exec.summary = Some("fixed token summary".into());
            let projection =
                before_dispatch(&exec, &request(canonical.clone()), &target(), None)
                    .await
                    .unwrap();
            assert!(projection
                .messages
                .iter()
                .any(|message| message.role == rcode_protocol::Role::System
                    && message.content == "fixed token summary"));
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 1);

            // Disabling usage_threshold also gates threshold_tokens.
            let mut fixed_disabled = rcode_core::ConfigDocument::new();
            fixed_disabled.insert(
                "context_management".into(),
                serde_json::json!({"triggers": ["context_overflow"], "threshold_tokens": 500}),
            );
            let mut exec = self::execution(canonical.clone(), Some(stored_blob(&unknown_window_state)));
            exec.scope = Scope::new_root(fixed_disabled);
            exec.summary = Some("should not run".into());
            let projection =
                before_dispatch(&exec, &request(canonical.clone()), &target(), None)
                    .await
                    .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 0);

            // Base-1000 decimal count string ("0.5k" -> 500) triggers without a known window.
            let mut fixed_string = rcode_core::ConfigDocument::new();
            fixed_string.insert(
                "context_management".into(),
                serde_json::json!({"threshold_tokens": "0.5k"}),
            );
            let mut exec = self::execution(canonical.clone(), Some(stored_blob(&unknown_window_state)));
            exec.scope = Scope::new_root(fixed_string);
            exec.summary = Some("decimal count summary".into());
            let projection =
                before_dispatch(&exec, &request(canonical.clone()), &target(), None)
                    .await
                    .unwrap();
            assert!(projection
                .messages
                .iter()
                .any(|message| message.role == rcode_protocol::Role::System
                    && message.content == "decimal count summary"));
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn measured_trigger_falls_back_from_native_to_summary_with_one_save() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes { version: 2, text: "keep".into() },
                observation: Some(observation(Some(900), Some(50), Some(1000))),
                projection: None,
            };
            let mut execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            execution.summary = Some("summary of answer".into());
            let projection = before_dispatch(
                &execution,
                &request(canonical),
                &target(),
                Some(1000),
            )
            .await
            .unwrap();
            assert!(
                projection
                    .messages
                    .iter()
                    .any(|message| message.role == rcode_protocol::Role::System
                        && message.content == "summary of answer"),
                "{projection:?}"
            );
            assert!(projection.native.is_none());
            assert_eq!(execution.native_calls.load(Ordering::SeqCst), 1);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(blob.revision, 2);
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(persisted.notes.text, "keep");
            assert_eq!(persisted.observation.as_ref().unwrap().input_tokens, Some(900));
            let stored = persisted.projection.as_ref().unwrap();
            assert_eq!(stored.replacements.len(), 1);
            assert_eq!(stored.replacements[0].strategy, SUMMARY_STRATEGY);
        });
    }

    #[test]
    fn manual_native_without_dispatch_binding_reports_unavailable_and_falls_back() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes { version: 1, text: "keep".into() },
                observation: None,
                projection: None,
            };
            let exec = self::execution(canonical.clone(), Some(stored_blob(&state)));
            let failure = manual(&exec, &ManualAction::Strategy("native".into()))
                .await
                .unwrap_err();
            assert_eq!(
                failure.to_string(),
                "native compaction is unavailable for manual requests"
            );
            assert!(!failure.to_string().contains("context planner:"));
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 0);

            let mut exec = self::execution(canonical.clone(), Some(stored_blob(&state)));
            exec.summary = Some("fallback summary".into());
            let message = manual(&exec, &ManualAction::Chain).await.unwrap();
            assert_eq!(message, "Compacted context using incremental summary");
            assert!(!message.contains("skipped:"));
            assert!(!message.contains("selected refs:"));
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 1);
            let blob = exec.lease.blob.lock().unwrap().clone().unwrap();
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(persisted.notes.text, "keep");
            assert_eq!(persisted.owner.as_ref().unwrap().agent_id, "session.one.agent-0");
            let stored = persisted.projection.as_ref().unwrap();
            assert_eq!(stored.replacements.len(), 1);
            assert_eq!(stored.replacements[0].strategy, SUMMARY_STRATEGY);
        });
    }

    #[test]
    fn manual_chain_insufficient_history_exposes_closed_public_reasons() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("unanswered private prompt", 1),
            ]);
            let exec = self::execution(canonical, None);
            let failure = manual(&exec, &ManualAction::Chain).await.unwrap_err();
            let text = failure.to_string();
            assert_eq!(
                text,
                "native compaction is unavailable for manual requests; incremental summary needs more completed conversation history"
            );
            for forbidden in [
                "context planner:",
                "unavailable (",
                "inapplicable (",
                "configuration error:",
                "unanswered private prompt",
            ] {
                assert!(!text.contains(forbidden), "leaked {forbidden} in {text}");
            }
            assert!(!text.starts_with('['));
            assert!(matches!(failure, ManualError::Public { .. }));
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 0);
        });
    }

    #[test]
    fn manual_operand_errors_never_leak_ref_query_or_strategy_input() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("hi", 1),
            ]);
            let exec = self::execution(canonical, None);
            let strategy_failure = manual(
                &exec,
                &ManualAction::Strategy("custom_private_strategy".into()),
            )
            .await
            .unwrap_err();
            assert_eq!(
                strategy_failure.to_string(),
                "the requested strategy is not registered"
            );
            assert!(!strategy_failure.to_string().contains("custom_private_strategy"));
            assert!(matches!(strategy_failure, ManualError::Public { .. }));

            let reference_failure = manual(
                &exec,
                &ManualAction::Restore("opaque-secret-ref".into()),
            )
            .await
            .unwrap_err();
            let reference_text = reference_failure.to_string();
            assert_eq!(
                reference_text,
                "the selected context reference is unknown or stale"
            );
            assert!(!reference_text.contains("opaque-secret-ref"));
            assert!(!reference_text.contains("context planner:"));
            assert!(matches!(reference_failure, ManualError::Public { .. }));

            let query_failure = manual(
                &exec,
                &ManualAction::Relevance("private relevance query".into()),
            )
            .await
            .unwrap_err();
            let query_text = query_failure.to_string();
            assert!(!query_text.contains("private relevance query"), "{query_text}");
            assert!(!query_text.contains("context planner:"), "{query_text}");
            assert!(!query_text.contains("configuration error:"), "{query_text}");
            assert_eq!(exec.lease.saves.load(Ordering::SeqCst), 0);
        });
    }

    #[test]
    fn foreign_owner_session_is_rejected_before_serving_or_saving() {
        block_on(async {
            let canonical = vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ];
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: Some(crate::state::OwnerBinding {
                    session_id: "session.other".into(),
                    agent_id: "session.other.agent-0".into(),
                }),
                notes: crate::state::Notes { version: 1, text: "foreign".into() },
                observation: Some(observation(Some(10), Some(2), Some(1000))),
                projection: None,
            };
            let execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            let failure = before_dispatch(&execution, &request(canonical), &target(), None)
                .await
                .unwrap_err();
            assert!(failure.to_string().contains("owner session"), "{failure}");
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
        });
    }

    #[test]
    fn forked_owner_invalidates_observation_and_native_and_remaps_scoped_refs() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let model = target();
            let config_value = config_value(&config()).unwrap();
            let parent_binding = BindingParams {
                session_id: "session.one",
                agent_id: "session.one.agent-0",
                target: &model,
                config: &config_value,
            };
            let parent_scope = files::scope_fingerprint("session.one", "session.one.agent-0");
            let source_ref = files::source_ref(&canonical, parent_scope, 2).unwrap();
            let generation = projection::source_generation(&canonical).unwrap();
            let (replacement, _) = strategies::prune(
                &source_ref,
                &canonical,
                &ProjectionState::default(),
                &parent_binding,
                &generation,
            )
            .unwrap();
            let parent_ref_text = source_ref.clone();
            let native = NativeCompaction {
                version: 1,
                provider: model.provider.clone(),
                model: model.model.clone(),
                dialect: rcode_protocol::NativeContinuationDialect::OpenaiResponses,
                scope: "scope".into(),
                source_prefix: "0".repeat(64),
                payload: serde_json::json!({}),
            };
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: Some(TargetPolicy {
                    target: model.clone(),
                    boundary: 3,
                    generation: projection::source_generation(&canonical[..3]).unwrap(),
                    phase: TargetPhase::Armed,
                }),
                owner: Some(crate::state::OwnerBinding {
                    session_id: "session.one".into(),
                    agent_id: "session.one.agent-0".into(),
                }),
                notes: crate::state::Notes { version: 3, text: "keep notes".into() },
                observation: Some(observation(Some(900), Some(50), Some(1000))),
                projection: Some(ProjectionState {
                    logical_start: 0,
                    replacements: vec![replacement],
                    native: Some(native),
                }),
            };
            let mut execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            execution.agent = AgentId("session.one.agent-1".into());
            let projection = before_dispatch(&execution, &request(canonical.clone()), &target(), None)
                .await
                .unwrap();
            assert!(projection.native.is_none());
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(blob.revision, 2);
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(persisted.notes.text, "keep notes");
            assert!(persisted.observation.is_none());
            assert!(persisted.target_policy.is_none());
            assert_eq!(
                persisted.owner.as_ref().unwrap(),
                &crate::state::OwnerBinding {
                    session_id: "session.one".into(),
                    agent_id: "session.one.agent-1".into(),
                }
            );
            let stored = persisted.projection.as_ref().unwrap();
            assert!(stored.native.is_none());
            assert_eq!(stored.replacements.len(), 1);
            let rebound = &stored.replacements[0];
            assert_eq!(rebound.agent_id, "session.one.agent-1");
            let child_scope = files::scope_fingerprint("session.one", "session.one.agent-1");
            let child_ref = files::source_ref(&canonical, child_scope, 2).unwrap();
            let marker = &rebound.replacement[0].content;
            assert!(marker.contains(&child_ref), "{marker}");
            assert!(!marker.contains(&parent_ref_text), "{marker}");
            assert_eq!(
                files::resolve_source_reference(&canonical, child_scope, &child_ref).unwrap(),
                2
            );
        });
    }

    fn target_policy_for(
        canonical: &[DialogMessage],
        boundary: usize,
        phase: TargetPhase,
    ) -> TargetPolicy {
        TargetPolicy {
            target: target(),
            boundary,
            generation: projection::source_generation(&canonical[..boundary]).unwrap(),
            phase,
        }
    }

    fn policy_state(
        canonical: &[DialogMessage],
        boundary: usize,
        phase: TargetPhase,
        observation: Option<ContextObservation>,
    ) -> StoredState {
        StoredState {
            revision: Some(1),
            measurement: Default::default(),
            target_policy: Some(target_policy_for(canonical, boundary, phase)),
            owner: None,
            notes: crate::state::Notes::default(),
            observation,
            projection: None,
        }
    }

    fn accepted_response(input: u64, output: u64) -> rcode_protocol::LlmResponse {
        rcode_protocol::LlmResponse {
            message: DialogMessage::assistant("next reply", Vec::new(), 5),
            finish_reason: rcode_protocol::FinishReason::Stop,
            usage: rcode_protocol::TokenUsage {
                input_tokens: input,
                output_tokens: output,
                measured: rcode_protocol::TokenMeasurements {
                    input_tokens: Some(input),
                    output_tokens: Some(output),
                    ..Default::default()
                },
            },
            request_output_duration_ns: None,
            extra: Default::default(),
        }
    }

    async fn primary_recovery_fixture() -> (Vec<DialogMessage>, FakeExecution, StoredState) {
        let canonical = identified(vec![
            DialogMessage::system("sys", 0),
            DialogMessage::user("first", 1),
            DialogMessage::assistant("answer", vec![], 2),
            DialogMessage::user("current", 3),
        ]);
        let state = StoredState {
            revision: Some(1),
            measurement: Default::default(),
            target_policy: None,
            owner: None,
            notes: crate::state::Notes::default(),
            observation: Some(observation(Some(950), Some(0), Some(1000))),
            projection: None,
        };
        let mut execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
        execution.summary = Some("first summary".into());
        let projection = before_dispatch(
            &execution,
            &request(canonical.clone()),
            &target(),
            Some(1000),
        )
        .await
        .unwrap();
        assert!(projection
            .messages
            .iter()
            .any(|message| message.content == "first summary"));
        let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
        let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
        (canonical, execution, persisted)
    }

    #[test]
    fn ctx_acc_03_saved_replacement_reload_rejects_source_drift_and_restoration_stays_noop() {
        block_on(async {
            let (canonical, execution, persisted) = primary_recovery_fixture().await;
            let replacement = &persisted.projection.as_ref().unwrap().replacements[0];
            assert_eq!(
                replacement.source_generation,
                projection::source_generation(&canonical[..replacement.end]).unwrap()
            );
            let reference = replacement.reference.clone();
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();

            let reloaded = self::execution(canonical.clone(), Some(blob.clone()));
            let projection = before_dispatch(
                &reloaded, &request(canonical.clone()), &target(), Some(1000),
            ).await.unwrap();
            assert!(projection.messages.iter().any(|message| message.content == "first summary"));
            assert_eq!(reloaded.lease.saves.load(Ordering::SeqCst), 0);

            let mut reordered = self::execution(canonical.clone(), Some(blob.clone()));
            reordered.scope = scope_with(serde_json::json!({
                "strategy_order": ["incremental_summary"]
            }));
            let projection = before_dispatch(
                &reordered, &request(canonical.clone()), &target(), Some(1000),
            ).await.unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(reordered.summary_calls.load(Ordering::SeqCst), 0);
            let saved = reordered.lease.blob.lock().unwrap().clone().unwrap();
            let state: StoredState = serde_json::from_slice(&saved.payload).unwrap();
            assert!(state.projection.is_none());

            for model in [
                ModelSpec::parse("other/model:default").unwrap(),
                ModelSpec::parse("provider/other:default").unwrap(),
            ] {
                let changed = self::execution(canonical.clone(), Some(blob.clone()));
                let projection = before_dispatch(
                    &changed, &request(canonical.clone()), &model, Some(1000),
                ).await.unwrap();
                assert_eq!(projection.messages, canonical);
                assert_eq!(changed.summary_calls.load(Ordering::SeqCst), 0);
                let saved = changed.lease.blob.lock().unwrap().clone().unwrap();
                let state: StoredState = serde_json::from_slice(&saved.payload).unwrap();
                assert!(state.projection.is_none());
            }

            let mut drifted = canonical.clone();
            drifted[2].content = "changed answer".into();
            let drifted_execution = self::execution(drifted.clone(), Some(blob));
            let projection = before_dispatch(
                &drifted_execution, &request(drifted.clone()), &target(), Some(1000),
            ).await.unwrap();
            assert_eq!(projection.messages, drifted);
            let saved = drifted_execution.lease.blob.lock().unwrap().clone().unwrap();
            let state: StoredState = serde_json::from_slice(&saved.payload).unwrap();
            assert!(state.projection.is_none());

            assert_eq!(
                manual(&execution, &ManualAction::Restore(reference)).await.unwrap(),
                "Restored compacted context"
            );
            let restored = execution.lease.blob.lock().unwrap().clone().unwrap();
            let reloaded = self::execution(canonical.clone(), Some(restored));
            for model in [
                ModelSpec::parse("other/model:default").unwrap(),
                ModelSpec::parse("provider/other:default").unwrap(),
                target(),
            ] {
                let projection = before_dispatch(
                    &reloaded, &request(canonical.clone()), &model, Some(1000),
                ).await.unwrap();
                assert_eq!(projection.messages, canonical);
            }
            assert_eq!(reloaded.summary_calls.load(Ordering::SeqCst), 0);
        });
    }

    #[test]
    fn ctx_acc_03_saved_native_reload_withholds_changed_prefix() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let original_request = request(canonical.clone());
            let model = target();
            let mut execution = self::execution(canonical.clone(), None);
            execution.native = Some(NativeCompaction {
                version: 1,
                provider: model.provider.clone(),
                model: model.model.clone(),
                dialect: rcode_protocol::NativeContinuationDialect::OpenaiResponses,
                scope: "scope".into(),
                source_prefix: native::prefix_digest(&original_request, 3).unwrap(),
                payload: serde_json::json!({}),
            });
            let result = on_overflow(&execution, &original_request, &model, None)
                .await.unwrap().unwrap();
            assert!(result.native.is_some());
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            let stored: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(
                stored.projection.as_ref().unwrap().native.as_ref().unwrap().source_prefix,
                native::prefix_digest(&original_request, 3).unwrap()
            );

            let reloaded = self::execution(canonical.clone(), Some(blob.clone()));
            let projection = before_dispatch(&reloaded, &original_request, &model, None)
                .await.unwrap();
            assert!(projection.native.is_some());

            let mut changed_request = original_request.clone();
            changed_request.messages[1].content = "changed first".into();
            let reloaded = self::execution(canonical.clone(), Some(blob));
            let projection = before_dispatch(&reloaded, &changed_request, &model, None)
                .await.unwrap();
            assert!(projection.native.is_none());
            assert_eq!(projection.messages, changed_request.messages);
            let projection = before_dispatch(&reloaded, &changed_request, &model, None)
                .await.unwrap();
            assert!(projection.native.is_none());
            assert_eq!(projection.messages, changed_request.messages);
        });
    }

    #[test]
    fn consumed_measurement_is_not_reused_after_target_change_manual_reset_or_drift() {
        block_on(async {
            // Route A -> B -> A without a fresh accepted response never reuses A's measurement.
            let (canonical, execution, persisted) = primary_recovery_fixture().await;
            assert_eq!(
                persisted.measurement.consumed,
                Some(persisted.measurement.epoch)
            );
            let other = ModelSpec::parse("provider/other:default").unwrap();
            let _ = before_dispatch(
                &execution,
                &request(canonical.clone()),
                &other,
                Some(1000),
            )
            .await
            .unwrap();
            let saves = execution.lease.saves.load(Ordering::SeqCst);
            let projection = before_dispatch(
                &execution,
                &request(canonical.clone()),
                &target(),
                Some(1000),
            )
            .await
            .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), saves);

            // Manual invalidation clears route feedback but never the consumed measurement.
            let (canonical, execution, persisted) = primary_recovery_fixture().await;
            let reference = persisted.projection.as_ref().unwrap().replacements[0]
                .reference
                .clone();
            let message = manual(&execution, &ManualAction::Restore(reference))
                .await
                .unwrap();
            assert_eq!(message, "Restored compacted context");
            let saves = execution.lease.saves.load(Ordering::SeqCst);
            let projection = before_dispatch(
                &execution,
                &request(canonical.clone()),
                &target(),
                Some(1000),
            )
            .await
            .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), saves);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert!(persisted.target_policy.is_none());
            assert_eq!(
                persisted.measurement.consumed,
                Some(persisted.measurement.epoch)
            );

            // A fresh accepted observation advances the epoch and may trigger again.
            let manager = crate::Manager;
            <crate::Manager as rcode_protocol::ContextManager>::after_response(
                &manager,
                &execution,
                &target(),
                Some(1000),
                &accepted_response(950, 0),
            )
            .await
            .unwrap();
            let projection = before_dispatch(
                &execution,
                &request(canonical.clone()),
                &target(),
                Some(1000),
            )
            .await
            .unwrap();
            assert!(projection
                .messages
                .iter()
                .any(|message| message.content == "first summary"));

            // Drift clears route feedback but still suppresses the consumed measurement.
            let (canonical, execution, _persisted) = primary_recovery_fixture().await;
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            let mut drifted = canonical.clone();
            drifted[2].content = "changed upstream".into();
            let drifted_execution = self::execution(drifted.clone(), Some(blob));
            let projection = before_dispatch(
                &drifted_execution,
                &request(drifted.clone()),
                &target(),
                Some(1000),
            )
            .await
            .unwrap();
            assert_eq!(projection.messages, drifted);
            assert_eq!(drifted_execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = drifted_execution.lease.blob.lock().unwrap().clone().unwrap();
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert!(persisted.target_policy.is_none());
            assert_eq!(
                persisted.measurement.consumed,
                Some(persisted.measurement.epoch)
            );
        });
    }

    fn scope_with(configuration: serde_json::Value) -> Scope {
        let mut document = rcode_core::ConfigDocument::new();
        document.insert("context_management".into(), configuration);
        Scope::new_root(document)
    }

    async fn observed_supplemental_run(
        usage: u64,
    ) -> (bool, TargetPhase, usize, usize, Vec<DialogMessage>, Vec<DialogMessage>) {
        let canonical = identified(vec![
            DialogMessage::system("sys", 0),
            DialogMessage::user("first", 1),
            DialogMessage::assistant("answer", vec![], 2),
            DialogMessage::user("current", 3),
        ]);
        let state = StoredState {
            revision: Some(1),
            measurement: Default::default(),
            target_policy: None,
            owner: None,
            notes: crate::state::Notes::default(),
            observation: Some(observation(Some(950), Some(0), Some(1000))),
            projection: None,
        };
        let mut execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
        execution.summary = Some("summary of answer".into());
        let projection = before_dispatch(&execution, &request(canonical.clone()), &target(), Some(1000))
            .await
            .unwrap();
        assert!(projection
            .messages
            .iter()
            .any(|message| message.role == rcode_protocol::Role::System
                && message.content == "summary of answer"));
        assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
        assert_eq!(execution.stage_calls.load(Ordering::SeqCst), 1);
        assert!(execution.staged.lock().unwrap().iter().any(|decision| {
            decision.action == rcode_protocol::ContextDecisionAction::Replaced
                && decision.reason == rcode_protocol::ContextDecisionReason::Summary
        }));
        let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
        let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
        let armed = persisted.target_policy.as_ref().unwrap();
        assert_eq!(armed.phase, TargetPhase::Armed);
        let boundary = projection::eligible_prefix_boundary(&canonical, "session.one").unwrap();
        assert_eq!(armed.boundary, boundary);
        assert_eq!(
            armed.generation,
            projection::source_generation(&canonical[..boundary]).unwrap()
        );

        let extended = identified(vec![
            DialogMessage::system("sys", 0),
            DialogMessage::user("first", 1),
            DialogMessage::assistant("answer", vec![], 2),
            DialogMessage::user("current", 3),
            DialogMessage::assistant("final", vec![], 4),
        ]);
        let mut extended_execution = self::execution(extended.clone(), Some(blob));
        extended_execution.summary = Some("supplemental summary".into());
        let manager = crate::Manager;
        <crate::Manager as rcode_protocol::ContextManager>::after_response(
            &manager,
            &extended_execution,
            &target(),
            Some(1000),
            &accepted_response(usage, 0),
        )
        .await
        .unwrap();
        assert_eq!(extended_execution.lease.saves.load(Ordering::SeqCst), 1);
        let blob = extended_execution.lease.blob.lock().unwrap().clone().unwrap();
        let observed: StoredState = serde_json::from_slice(&blob.payload).unwrap();
        assert_eq!(
            observed.target_policy.as_ref().unwrap().phase,
            TargetPhase::Observed
        );
        assert_eq!(observed.observation.as_ref().unwrap().input_tokens, Some(usage));

        let projection = before_dispatch(
            &extended_execution,
            &request(extended.clone()),
            &target(),
            Some(1000),
        )
        .await
        .unwrap();
        let applied = projection
            .messages
            .iter()
            .any(|message| message.role == rcode_protocol::Role::System
                && message.content == "supplemental summary");
        let saves = extended_execution.lease.saves.load(Ordering::SeqCst);
        let blob = extended_execution.lease.blob.lock().unwrap().clone().unwrap();
        let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
        let phase = persisted.target_policy.as_ref().unwrap().phase;

        let retry = before_dispatch(
            &extended_execution,
            &request(extended),
            &target(),
            Some(1000),
        )
        .await
        .unwrap();
        let retry_saves = extended_execution.lease.saves.load(Ordering::SeqCst);
        (applied, phase, saves, retry_saves, projection.messages, retry.messages)
    }

    #[test]
    fn restore_of_covering_handoff_clears_logical_start_and_policy_in_same_commit() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("second", 3),
                DialogMessage::assistant("answer two", vec![], 4),
                DialogMessage::user("current", 5),
            ]);
            let handoff = replacement("handoff", &canonical, 0, 3, "handoff marker");
            let prune = replacement("prune", &canonical, 3, 5, "[pruned]");
            let reference = handoff.reference.clone();
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: Some(target_policy_for(&canonical, 3, TargetPhase::Armed)),
                owner: None,
                notes: crate::state::Notes::default(),
                observation: Some(observation(Some(40), Some(2), Some(1000))),
                projection: Some(ProjectionState {
                    logical_start: 3,
                    replacements: vec![handoff, prune],
                    native: None,
                }),
            };
            let execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            let message = manual(&execution, &ManualAction::Restore(reference))
                .await
                .unwrap();
            assert_eq!(message, "Restored compacted context");
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(blob.revision, 2);
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert!(persisted.target_policy.is_none());
            let stored = persisted.projection.as_ref().unwrap();
            assert_eq!(stored.logical_start, 0);
            assert_eq!(stored.replacements.len(), 1);
            assert_eq!(stored.replacements[0].strategy, "prune");
        });
    }

    #[test]
    fn target_supplemental_compaction_runs_once_and_never_rearms() {
        block_on(async {
            // 700 tokens is above the 0.65 ratio target (552) but below the 0.90 threshold.
            let (applied, phase, saves, retry_saves, messages, retry_messages) =
                observed_supplemental_run(700).await;
            assert!(applied);
            assert_eq!(phase, TargetPhase::Consumed);
            assert_eq!(saves, 2);
            assert_eq!(retry_saves, 2);
            assert_eq!(retry_messages, messages);
        });
    }

    #[test]
    fn overlapping_threshold_and_target_coalesce_without_reusing_observation() {
        block_on(async {
            // 800 tokens overlaps both the 0.90 threshold and the 0.65 target.
            let (applied, phase, saves, retry_saves, messages, retry_messages) =
                observed_supplemental_run(800).await;
            assert!(applied);
            assert_eq!(phase, TargetPhase::Consumed);
            assert_eq!(saves, 2);
            assert_eq!(retry_saves, 2);
            assert_eq!(retry_messages, messages);
            assert_eq!(
                messages
                    .iter()
                    .filter(|message| message.content == "supplemental summary")
                    .count(),
                1
            );
        });
    }

    #[test]
    fn target_condition_requires_strictly_above_target_and_fresh_progress() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
                DialogMessage::assistant("final", vec![], 4),
            ]);
            // Window 1000 with 0.5 reserve => budget 500; target 0.5 => 250; threshold 0.75 => 375.
            let mut execution = self::execution(
                canonical.clone(),
                Some(stored_blob(&policy_state(
                    &canonical,
                    3,
                    TargetPhase::Observed,
                    Some(observation(Some(250), Some(0), Some(1000))),
                ))),
            );
            execution.scope = scope_with(serde_json::json!({
                "output_reserve_ratio": 0.5,
                "threshold": 0.75,
                "recovery_target_ratio": 0.5,
            }));
            execution.summary = Some("must not run".into());
            let projection = before_dispatch(
                &execution,
                &request(canonical.clone()),
                &target(),
                Some(1000),
            )
            .await
            .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(
                persisted.target_policy.as_ref().unwrap().phase,
                TargetPhase::Consumed
            );

            // No newly confirmed eligible history beyond the saved boundary blocks compaction.
            let short = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let mut execution = self::execution(
                short.clone(),
                Some(stored_blob(&policy_state(
                    &short,
                    3,
                    TargetPhase::Observed,
                    Some(observation(Some(700), Some(0), Some(1000))),
                ))),
            );
            execution.summary = Some("must not run".into());
            let projection =
                before_dispatch(&execution, &request(short.clone()), &target(), Some(1000))
                    .await
                    .unwrap();
            assert_eq!(projection.messages, short);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(
                persisted.target_policy.as_ref().unwrap().phase,
                TargetPhase::Consumed
            );
        });
    }

    #[test]
    fn target_evaluation_requires_current_window_and_consumes_without_strategy() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
                DialogMessage::assistant("final", vec![], 4),
            ]);
            // A prior observation window is never used as the current budget.
            let mut execution = self::execution(
                canonical.clone(),
                Some(stored_blob(&policy_state(
                    &canonical,
                    3,
                    TargetPhase::Observed,
                    Some(observation(Some(800), Some(0), Some(1000))),
                ))),
            );
            execution.summary = Some("must not run".into());
            let projection =
                before_dispatch(&execution, &request(canonical.clone()), &target(), None)
                    .await
                    .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(
                persisted.target_policy.as_ref().unwrap().phase,
                TargetPhase::Consumed
            );

            // Evaluation is consumed once even when no strategy applies; a retry saves nothing.
            let execution = self::execution(
                canonical.clone(),
                Some(stored_blob(&policy_state(
                    &canonical,
                    3,
                    TargetPhase::Observed,
                    Some(observation(Some(700), Some(0), Some(1000))),
                ))),
            );
            let projection =
                before_dispatch(&execution, &request(canonical.clone()), &target(), Some(1000))
                    .await
                    .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let retry =
                before_dispatch(&execution, &request(canonical.clone()), &target(), Some(1000))
                    .await
                    .unwrap();
            assert_eq!(retry.messages, canonical);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn target_feedback_clears_on_drift_and_target_change() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
                DialogMessage::assistant("final", vec![], 4),
            ]);
            let policy = policy_state(
                &canonical,
                3,
                TargetPhase::Observed,
                Some(observation(Some(700), Some(0), Some(1000))),
            );
            let mut drifted = canonical.clone();
            drifted[2].content = "changed upstream".into();
            let execution = self::execution(drifted.clone(), Some(stored_blob(&policy)));
            let projection = before_dispatch(
                &execution,
                &request(drifted.clone()),
                &target(),
                Some(1000),
            )
            .await
            .unwrap();
            assert_eq!(projection.messages, drifted);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert!(persisted.target_policy.is_none());

            let other = ModelSpec::parse("provider/other:default").unwrap();
            let execution = self::execution(canonical.clone(), Some(stored_blob(&policy)));
            let projection = before_dispatch(
                &execution,
                &request(canonical.clone()),
                &other,
                Some(1000),
            )
            .await
            .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert!(persisted.target_policy.is_none());
        });
    }

    #[test]
    fn observed_feedback_above_threshold_without_fresh_history_consumes_without_primary_or_rearm() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let state = policy_state(
                &canonical,
                3,
                TargetPhase::Observed,
                Some(observation(Some(800), Some(0), Some(1000))),
            );
            let mut execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            execution.summary = Some("must not run".into());
            let projection = before_dispatch(
                &execution,
                &request(canonical.clone()),
                &target(),
                Some(1000),
            )
            .await
            .unwrap();
            assert_eq!(projection.messages, canonical);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(
                persisted.target_policy.as_ref().unwrap().phase,
                TargetPhase::Consumed
            );
            let retry = before_dispatch(
                &execution,
                &request(canonical.clone()),
                &target(),
                Some(1000),
            )
            .await
            .unwrap();
            assert_eq!(retry.messages, canonical);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn overflow_replay_rejection_is_terminal_and_commits_nothing() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes { version: 2, text: "keep".into() },
                observation: Some(observation(Some(900), Some(0), Some(1000))),
                projection: None,
            };
            let mut execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            execution.summary = Some("unsafe summary".into());
            execution.reject_projection = Some("unsafe replay".into());
            let failure = on_overflow(
                &execution,
                &request(canonical.clone()),
                &target(),
                None,
            )
            .await
            .unwrap_err();
            assert!(failure.to_string().contains("runtime replay rejected"), "{failure}");
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
            assert_eq!(execution.stage_calls.load(Ordering::SeqCst), 0);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(blob.revision, 1);
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(persisted.notes.text, "keep");
            assert!(persisted.projection.is_none());
            assert!(persisted.target_policy.is_none());
        });
    }

    #[test]
    fn overflow_native_unsafe_binding_is_terminal_without_summary_fallback() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes { version: 4, text: "keep".into() },
                observation: None,
                projection: None,
            };
            let mut execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            execution.summary = Some("must not run".into());
            let model = target();
            execution.native = Some(NativeCompaction {
                version: 1,
                provider: model.provider.clone(),
                model: model.model.clone(),
                dialect: rcode_protocol::NativeContinuationDialect::OpenaiResponses,
                scope: "scope".into(),
                source_prefix: "0".repeat(64),
                payload: serde_json::json!({}),
            });
            let failure = on_overflow(
                &execution,
                &request(canonical.clone()),
                &target(),
                None,
            )
            .await
            .unwrap_err();
            assert!(
                failure
                    .to_string()
                    .contains("native compaction binding does not match"),
                "{failure}"
            );
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(blob.revision, 1);
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(persisted.notes.text, "keep");
            assert!(persisted.projection.is_none());
        });
    }

    #[test]
    fn overflow_native_wrong_scope_or_dialect_is_terminal_at_replay_callback() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let overflow_request = request(canonical.clone());
            let source_prefix = native::prefix_digest(&overflow_request, 3).unwrap();
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes { version: 5, text: "keep".into() },
                observation: None,
                projection: None,
            };
            let model = target();
            let mut execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            execution.summary = Some("must not run".into());
            execution.native = Some(NativeCompaction {
                version: 1,
                provider: model.provider.clone(),
                model: model.model.clone(),
                dialect: rcode_protocol::NativeContinuationDialect::AnthropicMessages,
                scope: "wrong-scope".into(),
                source_prefix,
                payload: serde_json::json!({}),
            });
            execution.native_binding = Some((
                "expected-scope".into(),
                rcode_protocol::NativeContinuationDialect::OpenaiResponses,
            ));
            let failure = on_overflow(&execution, &overflow_request, &target(), None)
                .await
                .unwrap_err();
            assert!(
                failure.to_string().contains("native scope/dialect mismatch"),
                "{failure}"
            );
            assert_eq!(execution.replay_calls.load(Ordering::SeqCst), 1);
            assert_eq!(execution.summary_calls.load(Ordering::SeqCst), 0);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(blob.revision, 1);
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(persisted.notes.text, "keep");
            assert!(persisted.projection.is_none());
        });
    }

    #[test]
    fn overflow_native_provider_failure_still_falls_back_to_summary() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes { version: 6, text: "keep".into() },
                observation: None,
                projection: None,
            };
            let mut execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
            execution.native_error = Some("provider temporarily unavailable".into());
            execution.summary = Some("overflow fallback summary".into());
            let projection = on_overflow(
                &execution,
                &request(canonical.clone()),
                &target(),
                None,
            )
            .await
            .unwrap()
            .expect("provider failure falls back to summary");
            assert!(projection
                .messages
                .iter()
                .any(|message| message.content == "overflow fallback summary"));
            assert_eq!(execution.summary_calls.load(Ordering::SeqCst), 1);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(persisted.notes.text, "keep");
            assert!(persisted.projection.is_some());
        });
    }

    #[test]
    fn overflow_none_performs_no_cleanup_or_cas_write() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
            ]);
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: Some(TargetPolicy {
                    target: target(),
                    boundary: 99,
                    generation: "drifted".into(),
                    phase: TargetPhase::Observed,
                }),
                owner: None,
                notes: crate::state::Notes { version: 3, text: "keep".into() },
                observation: Some(observation(Some(900), Some(0), Some(1000))),
                projection: Some(ProjectionState {
                    logical_start: 99,
                    replacements: Vec::new(),
                    native: None,
                }),
            };
            let original = stored_blob(&state);
            let execution = self::execution(canonical.clone(), Some(original.clone()));
            let result = on_overflow(
                &execution,
                &request(canonical.clone()),
                &target(),
                Some(1000),
            )
            .await
            .unwrap();
            assert!(result.is_none());
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
            assert_eq!(execution.stage_calls.load(Ordering::SeqCst), 0);
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(blob.revision, 1);
            assert_eq!(blob.payload, original.payload);
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            assert_eq!(persisted.notes.text, "keep");
            assert!(persisted.target_policy.is_some());
            assert_eq!(persisted.projection.as_ref().unwrap().logical_start, 99);
        });
    }

    #[test]
    fn overflow_recovery_atomically_arms_target_policy() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let mut execution = self::execution(canonical.clone(), None);
            execution.summary = Some("overflow summary".into());
            let projection = on_overflow(
                &execution,
                &request(canonical.clone()),
                &target(),
                None,
            )
            .await
            .unwrap()
            .expect("overflow recovery");
            assert!(projection
                .messages
                .iter()
                .any(|message| message.content == "overflow summary"));
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            assert_eq!(execution.stage_calls.load(Ordering::SeqCst), 1);
            assert!(execution.staged.lock().unwrap().iter().any(|decision| {
                decision.action == rcode_protocol::ContextDecisionAction::Replaced
                    && decision.reason == rcode_protocol::ContextDecisionReason::Summary
                    && decision.token_delta.is_none()
            }));
            let blob = execution.lease.blob.lock().unwrap().clone().unwrap();
            let persisted: StoredState = serde_json::from_slice(&blob.payload).unwrap();
            let armed = persisted.target_policy.as_ref().unwrap();
            assert_eq!(armed.phase, TargetPhase::Armed);
            let boundary = projection::eligible_prefix_boundary(&canonical, "session.one").unwrap();
            assert_eq!(armed.boundary, boundary);
            assert_eq!(
                armed.generation,
                projection::source_generation(&canonical[..boundary]).unwrap()
            );
        });
    }
    #[test]
    fn configured_summary_first_stops_before_native() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let mut execution = self::execution(canonical.clone(), None);
            execution.scope = scope_with(serde_json::json!({
                "strategy_order": ["incremental_summary", "native"]
            }));
            execution.summary = Some("first strategy summary".into());
            let projection = on_overflow(&execution, &request(canonical), &target(), None)
                .await.unwrap().unwrap();
            assert!(projection.messages.iter().any(|message| message.content == "first strategy summary"));
            assert!(projection.native.is_none());
            assert_eq!(execution.summary_calls.load(Ordering::SeqCst), 1);
            assert_eq!(execution.native_calls.load(Ordering::SeqCst), 0);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn cancellation_after_replay_validation_publishes_nothing() {
        block_on(async {
            let canonical = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let mut execution = self::execution(canonical.clone(), None);
            execution.summary = Some("summary".into());
            execution.cancel_on_replay = true;
            let failure = on_overflow(&execution, &request(canonical), &target(), None)
                .await.unwrap_err();
            assert!(matches!(failure, CoreError::Cancelled));
            assert_eq!(execution.replay_calls.load(Ordering::SeqCst), 1);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
            assert_eq!(execution.stage_calls.load(Ordering::SeqCst), 0);
            assert!(execution.lease.blob.lock().unwrap().is_none());
        });
    }

    #[test]
    fn incremental_summary_uses_valid_prefix_and_rebuilds_stale_prefix() {
        block_on(async {
            let original = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("old question", 1),
                DialogMessage::assistant("old answer", vec![], 2),
                DialogMessage::user("new question", 3),
                DialogMessage::assistant("new answer", vec![], 4),
                DialogMessage::user("current", 5),
            ]);
            let previous = replacement(SUMMARY_STRATEGY, &original, 2, 3, "previous summary marker");
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes::default(),
                observation: None,
                projection: Some(ProjectionState {
                    logical_start: 0,
                    replacements: vec![previous],
                    native: None,
                }),
            };
            for stale in [false, true] {
                let mut canonical = original.clone();
                if stale {
                    canonical[2].content = "changed old answer".into();
                }
                let mut execution = self::execution(canonical.clone(), Some(stored_blob(&state)));
                execution.summary = Some("updated summary".into());
                let projection = on_overflow(&execution, &request(canonical), &target(), None)
                    .await.unwrap().unwrap();
                assert!(projection.native.is_none());
                let prompts = execution.summary_prompts.lock().unwrap();
                assert_eq!(prompts.len(), 1);
                assert_eq!(prompts[0].contains("previous summary marker"), !stale);
                assert_eq!(prompts[0].contains("changed old answer"), stale);
                assert!(prompts[0].contains("new answer"));
                assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 1);
            }
        });
    }

    #[test]
    fn handoff_keeps_lease_and_does_not_publish_on_cancel_or_lost_lease() {
        use std::task::{Context, Poll, Waker};

        let canonical = identified(vec![
            DialogMessage::system("sys", 0),
            DialogMessage::user("first", 1),
            DialogMessage::assistant("answer", vec![], 2),
            DialogMessage::user("current", 3),
        ]);
        let old = stored_blob(&StoredState {
            revision: Some(1),
            measurement: Default::default(),
            target_policy: None,
            owner: None,
            notes: crate::state::Notes { version: 1, text: "keep".into() },
            observation: None,
            projection: None,
        });
        for cancel in [true, false] {
            let mut execution = self::execution(canonical.clone(), Some(old.clone()));
            execution.summary = Some("handoff snapshot".into());
            execution.pause_summary = true;
            let action = ManualAction::Handoff;
            let mut operation = std::pin::pin!(manual(&execution, &action));
            let mut context = Context::from_waker(Waker::noop());
            assert!(matches!(operation.as_mut().poll(&mut context), Poll::Pending));
            assert!(std::ptr::eq(execution.lease(), execution.lease.as_ref() as &dyn SessionLease));
            let during = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(during.revision, old.revision);
            assert_eq!(during.payload, old.payload);
            assert_eq!(execution.lease.save_attempts.load(Ordering::SeqCst), 0);
            assert_eq!(execution.stage_calls.load(Ordering::SeqCst), 0);
            if cancel {
                execution.scope.cancel();
            } else {
                execution.lease.reject_save.store(true, Ordering::SeqCst);
            }
            let failure = block_on(operation.as_mut()).unwrap_err();
            if cancel {
                assert!(matches!(failure, ManualError::Cancelled));
            } else {
                assert!(matches!(failure, ManualError::Public { .. }));
            }
            let after = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(after.revision, old.revision);
            assert_eq!(after.payload, old.payload);
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
            assert_eq!(execution.lease.save_attempts.load(Ordering::SeqCst), usize::from(!cancel));
            assert_eq!(execution.summary_calls.load(Ordering::SeqCst), 1);
            assert_eq!(execution.replay_calls.load(Ordering::SeqCst), usize::from(!cancel));
            assert_eq!(execution.native_calls.load(Ordering::SeqCst), 0);
            assert_eq!(execution.stage_calls.load(Ordering::SeqCst), 0);
        }
    }

    #[test]
    fn stale_handoff_cannot_be_restored_after_source_changes() {
        block_on(async {
            let original = identified(vec![
                DialogMessage::system("sys", 0),
                DialogMessage::user("first", 1),
                DialogMessage::assistant("answer", vec![], 2),
                DialogMessage::user("current", 3),
            ]);
            let handoff = replacement(summary::HANDOFF, &original, 0, 3, "old handoff");
            let reference = handoff.reference.clone();
            let state = StoredState {
                revision: Some(1),
                measurement: Default::default(),
                target_policy: None,
                owner: None,
                notes: crate::state::Notes::default(),
                observation: None,
                projection: Some(ProjectionState {
                    logical_start: 3,
                    replacements: vec![handoff],
                    native: None,
                }),
            };
            let old = stored_blob(&state);
            let mut changed = original;
            changed[2].content = "changed answer".into();
            let execution = self::execution(changed, Some(old.clone()));
            assert!(manual(&execution, &ManualAction::Restore(reference)).await.is_err());
            assert_eq!(execution.lease.saves.load(Ordering::SeqCst), 0);
            let after = execution.lease.blob.lock().unwrap().clone().unwrap();
            assert_eq!(after.revision, old.revision);
            assert_eq!(after.payload, old.payload);
        });
    }

    #[test]
    fn manual_summary_preserves_canonical_history_and_cancellation_preserves_blob() {
        use std::task::{Context, Poll, Waker};

        let canonical = identified(vec![
            DialogMessage::system("system context", 0),
            DialogMessage::user("settled question", 1),
            DialogMessage::assistant("settled answer", vec![], 2),
            DialogMessage::user("protected unanswered input", 3),
        ]);
        let old = stored_blob(&StoredState {
            revision: Some(1),
            measurement: Default::default(),
            target_policy: None,
            owner: None,
            notes: crate::state::Notes { version: 1, text: "keep".into() },
            observation: None,
            projection: None,
        });
        let mut execution = self::execution(canonical.clone(), Some(old.clone()));
        execution.summary = Some("manual summary".into());
        let action = ManualAction::Strategy(SUMMARY_STRATEGY.into());
        assert_eq!(block_on(manual(&execution, &action)).unwrap(),
            "Compacted context using incremental summary");
        assert_eq!(execution.lease.messages, canonical);
        let saved = execution.lease.blob.lock().unwrap().clone().unwrap();
        let state: StoredState = serde_json::from_slice(&saved.payload).unwrap();
        let replacements = &state.projection.as_ref().unwrap().replacements;
        assert_eq!(replacements.len(), 1);
        assert_eq!((replacements[0].start, replacements[0].end), (2, 3));
        assert_eq!(
            replacements[0].source.iter().map(|message| &message.id).collect::<Vec<_>>(),
            canonical[2..3].iter().map(|message| &message.id).collect::<Vec<_>>()
        );
        let effective = block_on(before_dispatch(&execution, &request(canonical.clone()), &target(), None)).unwrap();
        assert_eq!(effective.messages.last(), canonical.last());
        assert!(effective.messages.iter().any(|message| message.content == "manual summary"));

        let mut cancelled = self::execution(canonical.clone(), Some(old.clone()));
        cancelled.summary = Some("must not publish".into());
        cancelled.pause_summary = true;
        let mut operation = std::pin::pin!(manual(&cancelled, &action));
        let mut context = Context::from_waker(Waker::noop());
        assert!(matches!(operation.as_mut().poll(&mut context), Poll::Pending));
        cancelled.scope.cancel();
        assert!(matches!(block_on(operation.as_mut()), Err(ManualError::Cancelled)));
        assert_eq!(cancelled.lease.messages, canonical);
        assert_eq!(cancelled.lease.save_attempts.load(Ordering::SeqCst), 0);
        let after = cancelled.lease.blob.lock().unwrap().clone().unwrap();
        assert_eq!(after.revision, old.revision);
        assert_eq!(after.payload, old.payload);
    }

    mod workspace_next_use {
        use super::*;
        use rcode_config_contract::{
            ConfigScope, Disclosure, SourcedConfigRead, SourcedConfigReadInput, SourceFlags,
            SourcedConfigReader, WorkspaceLeaseFuture, WorkspaceProjectionSubscription,
        };
        use rcode_core::{ConfigDocument, ConfigSnapshot, Scope};
        use rcode_protocol::{ContextManager, SessionMeta};
        use serde_json::{json, Value};
        use std::collections::BTreeMap;
        use std::path::{Path, PathBuf};

        struct StubReader {
            reads: Mutex<Vec<(ConfigScope, Option<Arc<SourcedConfigRead>>)>>,
        }

        impl StubReader {
            fn publish(&self, scope: ConfigScope, snapshot: &Arc<ConfigSnapshot>) {
                let read = Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
                    scope: scope.clone(),
                    snapshot: Arc::clone(snapshot),
                    global_layer: None,
                    project_shared: None,
                    project_local: None,
                    aggregate_source: Disclosure::Known(SourceFlags::default()),
                    field_sources: Vec::new(),
                    trust_generation: Some(1),
                    global_fallback: false,
                }));
                let mut reads = self.reads.lock().unwrap();
                if let Some(entry) = reads.iter_mut().find(|(candidate, _)| candidate == &scope) {
                    entry.1 = Some(read);
                } else {
                    reads.push((scope, Some(read)));
                }
            }
        }

        impl SourcedConfigReader for StubReader {
            fn read(&self, scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
                self.reads.lock().unwrap().iter().find(|(candidate, _)| candidate == scope).and_then(|(_, read)| read.clone())
            }
            fn acquire_workspace<'a>(&'a self, _: &'a Path) -> WorkspaceLeaseFuture<'a> { Box::pin(async { None }) }
            fn subscribe_workspace(&self, _: &Path) -> Option<WorkspaceProjectionSubscription> { None }
        }

        fn snapshot(section: Value) -> Arc<ConfigSnapshot> {
            let mut doc = ConfigDocument::new();
            doc.insert("context_management".into(), section);
            ConfigSnapshot::detached(doc, 1, 0)
        }

        fn session_meta(session: &str, dir: PathBuf) -> SessionMeta {
            SessionMeta {
                session_id: SessionId::new(session),
                title: None,
                directory: Some(dir),
                created_at_ms: 0,
                tags: Vec::new(),
                metadata: BTreeMap::new(),
                extra: serde_json::Map::new(),
            }
        }

        fn session_canonical(session: &str) -> Vec<DialogMessage> {
            let mut messages = vec![
                DialogMessage::system("system context", 0),
                DialogMessage::user("settled question", 1),
                DialogMessage::assistant("settled answer", vec![], 2),
                DialogMessage::user("protected unanswered input", 3),
            ];
            for (index, message) in messages.iter_mut().enumerate() {
                message.id = Some(rcode_protocol::MessageId::new(format!("msg-{index}")));
            }
            let proof = rcode_protocol::AcceptedReplyProof::new(
                SessionId::new(session),
                AgentId(format!("{session}.agent-0")),
                messages[2].id.clone().unwrap(),
                messages[1].id.clone().unwrap(),
            );
            proof.write_to_message(&mut messages[2]).unwrap();
            messages
        }

        #[test]
        fn ctx_acc_07_dispatch_overflow_manual_status_use_cwd_next_use_config() {
            block_on(async {
                let state = StoredState {
                    revision: Some(1),
                    measurement: Default::default(),
                    target_policy: None,
                    owner: None,
                    notes: crate::state::Notes::default(),
                    observation: Some(observation(Some(900), Some(50), Some(1000))),
                    projection: None,
                };
                let mut global_doc = ConfigDocument::new();
                global_doc.insert("context_management".into(), json!({"triggers": [], "output_reserve_ratio": 0.1}));
                let root = Scope::new_root(global_doc);
                let reader = Arc::new(StubReader { reads: Mutex::new(Vec::new()) });
                root.register_service::<dyn SourcedConfigReader>(reader.clone()).unwrap();
                let dir_a = PathBuf::from("/tmp/ctx-plan-a");
                let dir_b = PathBuf::from("/tmp/ctx-plan-b");
                let scope_a_key = ConfigScope::Workspace { canonical_cwd: dir_a.clone() };
                let scope_b_key = ConfigScope::Workspace { canonical_cwd: dir_b.clone() };
                reader.publish(scope_a_key.clone(), &snapshot(json!({
                    "triggers": [],
                    "output_reserve_ratio": 0.25,
                    "summary_target": "@preset_a",
                    "strategy_order": ["incremental_summary"]
                })));
                reader.publish(scope_b_key, &snapshot(json!({
                    "triggers": ["usage_threshold", "context_overflow"],
                    "threshold": 0.5,
                    "recovery_target_ratio": 0.2,
                    "output_reserve_ratio": 0.4,
                    "summary_target": "@preset_b",
                    "strategy_order": ["incremental_summary"]
                })));
                let pinned = snapshot(json!({"triggers": ["usage_threshold"], "threshold": 0.7, "output_reserve_ratio": 0.9}));
                let make_exec = |session: &str, dir: PathBuf, summary: &str| {
                    let mut exec = super::execution(Vec::new(), Some(stored_blob(&state)));
                    let lease = Arc::get_mut(&mut exec.lease).unwrap();
                    lease.session = SessionId::new(session);
                    lease.messages = session_canonical(session);
                    exec.agent = AgentId(format!("{session}.agent-0"));
                    exec.summary = Some(summary.to_string());
                    let scope = root.fork_with_pinned_config(pinned.clone());
                    scope.set_local(&keys::SESSION_META, session_meta(session, dir));
                    exec.scope = scope;
                    exec
                };
                let req_for = |exec: &FakeExecution| base_request(&target(), exec.lease.messages.clone());

                // status_for output_reserve_ratio is per-cwd and ignores the pinned turn config.
                let status_a = crate::manager::status_for(&make_exec("session.one", dir_a.clone(), "unused"), &AgentId::new("session.one.agent-0")).await.unwrap();
                assert_eq!(status_a.input_budget, Some(750));
                let exec_b_status = make_exec("session-b", dir_b.clone(), "unused");
                assert_eq!(crate::manager::status_for(&exec_b_status, &exec_b_status.agent).await.unwrap().input_budget, Some(600));
                let status_via_service = crate::Manager.status(&make_exec("session.one", dir_a.clone(), "unused")).await.unwrap();
                assert_eq!(status_via_service.input_budget, Some(750));

                // before_dispatch and summary_target: B compacts with @preset_b; A does not trigger.
                let exec_a = make_exec("session.one", dir_a.clone(), "summary A");
                let canonical_a = exec_a.lease.messages.clone();
                let proj_a = before_dispatch(&exec_a, &req_for(&exec_a), &target(), Some(1000)).await.unwrap();
                assert_eq!(proj_a.messages, canonical_a);
                assert_eq!(exec_a.summary_calls.load(Ordering::SeqCst), 0);

                let exec_b = make_exec("session-b", dir_b.clone(), "summary B");
                let canonical_b = exec_b.lease.messages.clone();
                let proj_b = before_dispatch(&exec_b, &req_for(&exec_b), &target(), Some(1000)).await.unwrap();
                assert!(proj_b.messages.iter().any(|message| message.content == "summary B"));
                assert!(exec_b.resolved.lock().unwrap().contains(&Some("@preset_b".into())));
                assert_eq!(exec_b.lease.messages, canonical_b);

                // on_overflow reads A's workspace triggers (disabled) and B's (enabled).
                let exec_overflow_a = make_exec("session.one", dir_a.clone(), "overflow A");
                assert!(on_overflow(&exec_overflow_a, &req_for(&exec_overflow_a), &target(), None).await.unwrap().is_none());
                let exec_overflow_b = make_exec("session-b", dir_b.clone(), "overflow B");
                let canonical_b_overflow = exec_overflow_b.lease.messages.clone();
                let overflow_b = on_overflow(&exec_overflow_b, &req_for(&exec_overflow_b), &target(), None).await.unwrap().expect("B overflow enabled");
                assert!(overflow_b.messages.iter().any(|message| message.content == "overflow B"));
                assert_eq!(exec_overflow_b.lease.messages, canonical_b_overflow);

                // Manual /compact resolves A's summary_target through session-captured resolve_models.
                let exec_manual_a = make_exec("session.one", dir_a.clone(), "manual A");
                assert_eq!(manual(&exec_manual_a, &ManualAction::Strategy(SUMMARY_STRATEGY.into())).await.unwrap(), "Compacted context using incremental summary");
                assert!(exec_manual_a.resolved.lock().unwrap().contains(&Some("@preset_a".into())));

                // Mid-turn publication switch on A is observed at the next use on the same scope.
                reader.publish(scope_a_key, &snapshot(json!({
                    "triggers": ["context_overflow"],
                    "output_reserve_ratio": 0.5,
                    "strategy_order": ["incremental_summary"]
                })));
                let reused_scope = exec_a.scope.clone();
                assert_eq!(crate::manager::status_for(&exec_a, &exec_a.agent).await.unwrap().input_budget, Some(500));
                let mut exec_a_next = make_exec("session.one", dir_a.clone(), "overflow after edit");
                exec_a_next.scope = reused_scope;
                let canonical_a_next = exec_a_next.lease.messages.clone();
                assert!(on_overflow(&exec_a_next, &req_for(&exec_a_next), &target(), None).await.unwrap().is_some());
                assert_eq!(exec_a_next.lease.messages, canonical_a_next);
            });
        }
    }

}
