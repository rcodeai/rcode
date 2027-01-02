//! Context service and measured usage (CTX-API-02, PROTO-API-14).
use rcode_core::CoreResult;
use rcode_protocol::{AgentId, ContextExecution, ContextManager, ContextObservation, ContextProjection, ContextStatus, ImageAttachment, ImageInput, LlmRequest, LlmResponse, ModelSpec};

use crate::{config, images, planner, state, Manager};

fn status(observation: Option<ContextObservation>, reserve: f64) -> ContextStatus {
    let used_tokens = observation.as_ref().and_then(|value| {
        value.input_tokens.zip(value.output_tokens).and_then(|(input, output)| input.checked_add(output))
    });
    let input_budget = observation.as_ref().and_then(|value| value.context_window)
        .map(|window| ((window as f64) * (1.0 - reserve)).floor() as u64);
    ContextStatus { observation, used_tokens, input_budget }
}

/// Computes measured usage for one selected same-session agent through the caller's execution.
pub(crate) async fn status_for(execution: &dyn ContextExecution, agent: &AgentId) -> CoreResult<ContextStatus> {
    let config = config::resolve_for(execution)?;
    let state = state::load_for(execution, agent).await?;
    let observation = match state::check_owner_for(execution, agent, &state)? {
        state::OwnerState::Fork => None,
        state::OwnerState::Current | state::OwnerState::Missing => state.observation,
    };
    Ok(status(observation, config.output_reserve_ratio))
}

#[async_trait::async_trait]
impl ContextManager for Manager {
    fn available_strategies(&self) -> Vec<String> {
        crate::planner::strategy_names()
    }

    fn normalize_images(&self, images: &[ImageInput]) -> CoreResult<Vec<ImageAttachment>> {
        images::normalize_images(images)
    }

    async fn status(&self, execution: &dyn ContextExecution) -> CoreResult<ContextStatus> {
        status_for(execution, execution.agent_id()).await
    }

    async fn before_dispatch(&self, execution: &dyn ContextExecution, request: &LlmRequest, target: &ModelSpec, effective_window: Option<u64>) -> CoreResult<ContextProjection> {
        planner::before_dispatch(execution, request, target, effective_window).await
    }

    async fn after_response(&self, execution: &dyn ContextExecution, target: &ModelSpec, effective_window: Option<u64>, response: &LlmResponse) -> CoreResult<()> {
        let mut state = state::load(execution).await?;
        let _ = state::normalize_fork(execution, &mut state)?;
        state.observation = Some(ContextObservation {
            model: target.clone(),
            input_tokens: response.usage.measured.input_tokens,
            output_tokens: response.usage.measured.output_tokens,
            context_window: effective_window,
        });
        state::record_observation(&mut state)?;
        state::save(execution, &mut state).await
    }

    async fn on_overflow(&self, execution: &dyn ContextExecution, request: &LlmRequest, target: &ModelSpec, effective_window: Option<u64>) -> CoreResult<Option<ContextProjection>> {
        planner::on_overflow(execution, request, target, effective_window).await
    }
}

#[cfg(test)]
mod tests {
    use super::status;
    use rcode_protocol::{ContextObservation, ModelSpec};

    fn observation(input: Option<u64>, output: Option<u64>, window: Option<u64>) -> ContextObservation {
        ContextObservation { model: ModelSpec::parse("provider/model:default").unwrap(), input_tokens: input, output_tokens: output, context_window: window }
    }

    #[test]
    fn ctx_acc_02_measured_zero_and_unknown_remain_distinct() {
        let known = status(Some(observation(Some(0), Some(0), Some(100))), 0.15);
        assert_eq!(known.used_tokens, Some(0));
        assert_eq!(known.input_budget, Some(85));
        let unknown = status(Some(observation(Some(9), None, None)), 0.15);
        assert_eq!(unknown.used_tokens, None);
        assert_eq!(unknown.input_budget, None);
        assert_eq!(status(None, 0.15).used_tokens, None);
    }

    #[test]
    fn ctx_acc_02_usage_sum_never_wraps() {
        assert_eq!(status(Some(observation(Some(u64::MAX), Some(1), None)), 0.15).used_tokens, None);
    }
}
