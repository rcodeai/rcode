//! `PROTO-ACC-03`: every canonical `keys::*`, `topics::*`, and `hooks::*` constant must match the
//! names, delivery modes, and error policies registered in `contracts.spec.md`
//! (`CTR-API-03`, `CTR-EVT-02`, `CTR-HOOK-02`).
//!
//! CTR-INV-07: pure constant inspection, no shared mutable state.

use rcode_core::{DeliveryMode, EventTopic, HookErrorPolicy, HookKey, StateKey};
use rcode_protocol::{
    hooks, keys, session_metadata_keys, topics, ModelSpec, ToolCacheEpoch, ToolOverlay,
};
use std::collections::BTreeSet;

fn assert_topic<T: Send + Sync + 'static>(
    topic: &EventTopic<T>,
    expected_name: &str,
    expected_delivery: DeliveryMode,
) {
    assert_eq!(topic.name(), expected_name, "topic name drifted");
    assert_eq!(
        topic.delivery(),
        expected_delivery,
        "delivery mode drifted for topic '{expected_name}'"
    );
}

fn assert_hook<P: Send + 'static>(
    hook: &HookKey<P>,
    expected_name: &str,
    expected_policy: HookErrorPolicy,
) {
    assert_eq!(hook.name(), expected_name, "hook name drifted");
    assert_eq!(
        hook.error_policy(),
        expected_policy,
        "error policy drifted for hook '{expected_name}'"
    );
}

#[test]
fn state_keys_match_ctr_api_03() {
    let names: [(&str, &str); 12] = [
        ("session.meta", keys::SESSION_META.name()),
        ("agent.context", keys::AGENT_CONTEXT.name()),
        ("session.data", keys::SESSION_DATA.name()),
        ("turn.state", keys::TURN_STATE.name()),
        ("tool.primary_model", keys::TOOL_PRIMARY_MODEL.name()),
        ("tool.overlay", keys::TOOL_OVERLAY.name()),
        ("tool.cache_epoch", keys::TOOL_CACHE_EPOCH.name()),
        ("child.display_sink", keys::CHILD_DISPLAY_SINK.name()),
        ("workspace.policy", keys::WORKSPACE_POLICY.name()),
        ("shared.artifacts", keys::SHARED_ARTIFACTS.name()),
        ("agent.mailbox", keys::AGENT_MAILBOX.name()),
        ("tool.private_results", keys::PRIVATE_RESULTS.name()),
    ];

    for (expected, actual) in names {
        assert_eq!(actual, expected, "state key name drifted");
    }

    let unique: BTreeSet<&str> = names.iter().map(|(expected, _)| *expected).collect();
    assert_eq!(unique.len(), names.len(), "state key names must be unique");

    let model_key: &StateKey<ModelSpec> = &keys::TOOL_PRIMARY_MODEL;
    assert_eq!(model_key.name(), "tool.primary_model");
    let overlay_key: &StateKey<ToolOverlay> = &keys::TOOL_OVERLAY;
    assert_eq!(overlay_key.name(), "tool.overlay");
    let epoch_key: &StateKey<ToolCacheEpoch> = &keys::TOOL_CACHE_EPOCH;
    assert_eq!(epoch_key.name(), "tool.cache_epoch");
}

#[test]
fn session_reserved_keys_match_protocol_contract() {
    assert_eq!(session_metadata_keys::MODEL, "model");
    assert_eq!(session_metadata_keys::MODEL_FALLBACKS, "model_fallbacks");
    assert_eq!(
        session_metadata_keys::SESSION_SETTINGS,
        "session_settings_v1"
    );
}

#[test]
fn event_topics_match_ctr_evt_02() {
    assert_topic(&topics::SESSION_CREATED, "session.created", DeliveryMode::Reliable);
    assert_topic(&topics::SESSION_CLOSED, "session.closed", DeliveryMode::Reliable);
    assert_topic(&topics::SESSION_DELETED, "session.deleted", DeliveryMode::Reliable);
    assert_topic(
        &topics::SESSION_METADATA_UPDATED,
        "session.metadata_updated",
        DeliveryMode::Reliable,
    );
    assert_topic(
        &topics::WORKSPACE_MOVED,
        "workspace.moved",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::SESSION_MOVED,
        "session.moved",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::SESSION_TURN_SUBMITTED,
        "session.turn.submitted",
        DeliveryMode::Reliable,
    );
    assert_topic(
        &topics::SESSION_TURN_STARTED,
        "session.turn.started",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::SESSION_TURN_COMPLETED,
        "session.turn.completed",
        DeliveryMode::Reliable,
    );
    assert_topic(
        &topics::TURN_INJECTION_UPDATED,
        "turn.injection.updated",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::TURN_INJECTION_USER_COMMITTED,
        "turn.injection.user_committed",
        DeliveryMode::Reliable,
    );
    assert_topic(
        &topics::TURN_INJECTION_SYSTEM_COMMITTED,
        "turn.injection.system_committed",
        DeliveryMode::Reliable,
    );
    assert_topic(
        &topics::AGENT_SUBAGENT_SPAWNED,
        "agent.subagent.spawned",
        DeliveryMode::Reliable,
    );
    assert_topic(
        &topics::AGENT_SUBAGENT_COMPLETED,
        "agent.subagent.completed",
        DeliveryMode::Reliable,
    );
    assert_topic(
        &topics::AGENT_MAILBOX_MESSAGE,
        "agent.mailbox.message",
        DeliveryMode::Reliable,
    );
    assert_topic(
        &topics::LLM_REQUEST_SENT,
        "llm.request.sent",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::LLM_RESPONSE_CHUNK,
        "llm.response.chunk",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::LLM_THINKING_CHUNK,
        "llm.thinking.chunk",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::LLM_RESPONSE_COMPLETED,
        "llm.response.completed",
        DeliveryMode::Broadcast,
    );
    assert_topic(&topics::LLM_ERROR, "llm.error", DeliveryMode::Broadcast);
    assert_topic(
        &topics::TOOL_BATCH_REQUESTED,
        "tool.batch.requested",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::TOOL_PRESENTATION_STARTED,
        "tool.presentation.started",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::TOOL_PRESENTATION_UPDATED,
        "tool.presentation.updated",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::TOOL_PRESENTATION_COMPLETED,
        "tool.presentation.completed",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::TOOL_CALL_STARTED,
        "tool.call.started",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::TOOL_CALL_OUTPUT_CHUNK,
        "tool.call.output_chunk",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::TOOL_CALL_COMPLETED,
        "tool.call.completed",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::TOOL_FILE_VISITED,
        "tool.file_visited",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::TOOL_BATCH_COMPLETED,
        "tool.batch.completed",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::FRONTEND_OUTPUT_DISPLAY,
        "frontend.output.display",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::FRONTEND_PRESENTATION,
        "frontend.presentation",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::STATUS_BAR_UPDATED,
        "status_bar.updated",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::ACTIVITY_COMPLETED,
        "activity.completed",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::OPERATION_MESSAGE,
        "operation.message",
        DeliveryMode::Broadcast,
    );
    assert_topic(
        &topics::MODELS_UPDATED,
        "models.updated",
        DeliveryMode::Broadcast,
    );

    let names = [
        topics::SESSION_CREATED.name(),
        topics::SESSION_CLOSED.name(),
        topics::SESSION_DELETED.name(),
        topics::SESSION_METADATA_UPDATED.name(),
        topics::WORKSPACE_MOVED.name(),
        topics::SESSION_MOVED.name(),
        topics::SESSION_TURN_SUBMITTED.name(),
        topics::SESSION_TURN_STARTED.name(),
        topics::SESSION_TURN_COMPLETED.name(),
        topics::TURN_INJECTION_UPDATED.name(),
        topics::TURN_INJECTION_USER_COMMITTED.name(),
        topics::TURN_INJECTION_SYSTEM_COMMITTED.name(),
        topics::AGENT_SUBAGENT_SPAWNED.name(),
        topics::AGENT_SUBAGENT_COMPLETED.name(),
        topics::AGENT_MAILBOX_MESSAGE.name(),
        topics::LLM_REQUEST_SENT.name(),
        topics::LLM_RESPONSE_CHUNK.name(),
        topics::LLM_THINKING_CHUNK.name(),
        topics::LLM_RESPONSE_COMPLETED.name(),
        topics::LLM_ERROR.name(),
        topics::TOOL_BATCH_REQUESTED.name(),
        topics::TOOL_PRESENTATION_STARTED.name(),
        topics::TOOL_PRESENTATION_UPDATED.name(),
        topics::TOOL_PRESENTATION_COMPLETED.name(),
        topics::TOOL_CALL_STARTED.name(),
        topics::TOOL_CALL_OUTPUT_CHUNK.name(),
        topics::TOOL_CALL_COMPLETED.name(),
        topics::TOOL_FILE_VISITED.name(),
        topics::TOOL_BATCH_COMPLETED.name(),
        topics::FRONTEND_OUTPUT_DISPLAY.name(),
        topics::FRONTEND_PRESENTATION.name(),
        topics::STATUS_BAR_UPDATED.name(),
        topics::ACTIVITY_COMPLETED.name(),
        topics::OPERATION_MESSAGE.name(),
        topics::MODELS_UPDATED.name(),
    ];
    let unique: BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(unique.len(), names.len(), "topic names must be unique");
}

#[test]
fn turn_injection_updated_topic_matches_ctr_evt_02() {
    assert_topic(
        &topics::TURN_INJECTION_UPDATED,
        "turn.injection.updated",
        DeliveryMode::Broadcast,
    );
}

#[test]
fn turn_injection_user_committed_topic_matches_ctr_evt_02() {
    assert_topic(
        &topics::TURN_INJECTION_USER_COMMITTED,
        "turn.injection.user_committed",
        DeliveryMode::Reliable,
    );
}

#[test]
fn turn_injection_system_committed_topic_matches_ctr_evt_02() {
    assert_topic(
        &topics::TURN_INJECTION_SYSTEM_COMMITTED,
        "turn.injection.system_committed",
        DeliveryMode::Reliable,
    );
}

#[test]
fn hooks_match_ctr_hook_02() {
    assert_hook(
        &hooks::SESSION_BEFORE_TURN,
        "session.before_turn",
        HookErrorPolicy::FailFast,
    );
    assert_hook(
        &hooks::SESSION_AFTER_TURN,
        "session.after_turn",
        HookErrorPolicy::IsolateAndLog,
    );
    assert_hook(
        &hooks::AGENT_BEFORE_SUBAGENT_SPAWN,
        "agent.before_subagent_spawn",
        HookErrorPolicy::FailFast,
    );
    assert_hook(
        &hooks::AGENT_AFTER_SUBAGENT_COMPLETE,
        "agent.after_subagent_complete",
        HookErrorPolicy::IsolateAndLog,
    );
    assert_hook(
        &hooks::LLM_BEFORE_REQUEST,
        "llm.before_request",
        HookErrorPolicy::FailFast,
    );
    assert_hook(
        &hooks::LLM_AFTER_RESPONSE,
        "llm.after_response",
        HookErrorPolicy::FailFast,
    );
    assert_hook(
        &hooks::LLM_ON_ERROR,
        "llm.on_error",
        HookErrorPolicy::IsolateAndLog,
    );
    assert_hook(
        &hooks::TOOL_BEFORE_EXECUTE,
        "tool.before_execute",
        HookErrorPolicy::FailFast,
    );
    assert_hook(
        &hooks::TOOL_AFTER_EXECUTE,
        "tool.after_execute",
        HookErrorPolicy::FailFast,
    );
    assert_hook(
        &hooks::TOOL_ON_ERROR,
        "tool.on_error",
        HookErrorPolicy::IsolateAndLog,
    );
    assert_hook(
        &hooks::FRONTEND_ON_OUTPUT_DISPLAY,
        "frontend.on_output_display",
        HookErrorPolicy::IsolateAndLog,
    );

    let names = [
        hooks::SESSION_BEFORE_TURN.name(),
        hooks::SESSION_AFTER_TURN.name(),
        hooks::AGENT_BEFORE_SUBAGENT_SPAWN.name(),
        hooks::AGENT_AFTER_SUBAGENT_COMPLETE.name(),
        hooks::LLM_BEFORE_REQUEST.name(),
        hooks::LLM_AFTER_RESPONSE.name(),
        hooks::LLM_ON_ERROR.name(),
        hooks::TOOL_BEFORE_EXECUTE.name(),
        hooks::TOOL_AFTER_EXECUTE.name(),
        hooks::TOOL_ON_ERROR.name(),
        hooks::FRONTEND_ON_OUTPUT_DISPLAY.name(),
    ];
    let unique: BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(unique.len(), names.len(), "hook names must be unique");
}
