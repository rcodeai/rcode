//! Focused publish-time owner capture and root tool-presentation fence tests
//! (`PROTO-API-03`, `PROTO-API-13`, `CTR-EVT-01`).
//!
//! CTR-INV-07: every test builds local scopes and shares no global state.

use rcode_core::{ConfigDocument, EventOwner, EventTopic, Scope, ScopeFilter, StateKey};
use rcode_protocol::*;
use serde_json::Map;
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

const SESSION: &str = "session-owner";
const ROOT_AGENT: &str = "session-owner.agent-0";

struct NoopWake;

impl Wake for NoopWake {
    fn wake(self: Arc<Self>) {}
}

fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(NoopWake));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    match Future::poll(future.as_mut(), &mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("test event operation must complete immediately"),
    }
}

fn context_for(
    session_id: &str,
    agent_id: &str,
    parent_agent_id: Option<&str>,
    depth: u32,
) -> AgentContextState {
    AgentContextState {
        session_id: SessionId::new(session_id),
        agent_id: AgentId::new(agent_id),
        parent_agent_id: parent_agent_id.map(AgentId::new),
        depth,
        context_mode: ContextMode::Isolated,
        allowed_tools: None,
        role: None,
    }
}

fn root_agent_scope() -> Scope {
    let root = Scope::new_root(ConfigDocument::new());
    let session_scope = root.fork();
    let agent_scope = session_scope.fork();
    agent_scope.set_local(
        &keys::AGENT_CONTEXT,
        context_for(SESSION, ROOT_AGENT, None, 0),
    );
    agent_scope
}

fn published_owner<T: Send + Sync + 'static>(
    scope: &Scope,
    topic: &EventTopic<T>,
    payload: T,
) -> Option<EventOwner> {
    let bus = scope.event_bus();
    let mut receiver = bus
        .subscribe_observer(topic, ScopeFilter::All)
        .expect("observer subscription");
    block_on(bus.publish(topic, scope, "owner-test", None, payload)).expect("publish");
    block_on(receiver.recv()).expect("captured event").owner
}

fn agent_owner(owner: Option<&EventOwner>) -> Option<&AgentEventOwner> {
    owner.and_then(|owner| owner.downcast_ref::<AgentEventOwner>())
}

fn assert_root_owner(owner: Option<&EventOwner>, label: &str) {
    let captured =
        agent_owner(owner).unwrap_or_else(|| panic!("{label}: missing AgentEventOwner"));
    assert_eq!(
        captured,
        &AgentEventOwner {
            session_id: SessionId::new(SESSION),
            agent_id: AgentId::new(ROOT_AGENT),
            is_root: true,
        },
        "{label}: captured owner must be root"
    );
}

fn tool_call() -> ToolCallRequest {
    ToolCallRequest {
        id: "call-1".to_string(),
        name: "read_file".to_string(),
        arguments: Map::new(),
    }
}

fn presentation(
    session_id: &str,
    agent_id: &str,
    execution_id: &str,
    parent_execution_id: Option<&str>,
    is_root: bool,
) -> ToolPresentation {
    ToolPresentation::running(
        SessionId::new(session_id),
        AgentId::new(agent_id),
        TurnId::new("turn-1"),
        execution_id.to_string(),
        parent_execution_id.map(str::to_string),
        is_root,
        &tool_call(),
    )
}

fn root_presentation() -> ToolPresentation {
    presentation(SESSION, ROOT_AGENT, "exec-root", None, true)
}

#[test]
fn real_root_owner_is_captured_under_extra_scopes_for_all_marked_topics() {
    let agent_scope = root_agent_scope();
    let extra = agent_scope.fork().fork().fork();

    for topic in [
        &topics::TOOL_PRESENTATION_STARTED,
        &topics::TOOL_PRESENTATION_UPDATED,
        &topics::TOOL_PRESENTATION_COMPLETED,
    ] {
        let payload = root_presentation();
        let owner = published_owner(&extra, topic, payload.clone());
        assert_root_owner(owner.as_ref(), topic.name());
        assert!(
            is_root_tool_presentation(owner.as_ref(), &payload),
            "{}: captured root owner must validate the root snapshot",
            topic.name()
        );
    }

    let session_id = SessionId::new(SESSION);
    let agent_id = AgentId::new(ROOT_AGENT);
    let turn_id = TurnId::new("turn-1");

    let owner = published_owner(
        &extra,
        &topics::SESSION_TURN_STARTED,
        TurnStartedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            config_version: 1,
            operation_id: None,
        },
    );
    assert_root_owner(owner.as_ref(), topics::SESSION_TURN_STARTED.name());

    let owner = published_owner(
        &extra,
        &topics::SESSION_TURN_COMPLETED,
        TurnCompletedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            status: TurnCompletionStatus::Completed,
            final_content: None,
            error: None,
            total_usage: TokenUsage::default(),
            turn_metrics: None,
            operation_id: None,
        },
    );
    assert_root_owner(owner.as_ref(), topics::SESSION_TURN_COMPLETED.name());

    let owner = published_owner(
        &extra,
        &topics::LLM_RESPONSE_CHUNK,
        LlmResponseChunkEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            llm_call_id: None,
            turn_id: turn_id.clone(),
            delta: "answer".to_string(),
        },
    );
    assert_root_owner(owner.as_ref(), topics::LLM_RESPONSE_CHUNK.name());

    let owner = published_owner(
        &extra,
        &topics::LLM_THINKING_CHUNK,
        LlmThinkingChunkEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            delta: "thinking".to_string(),
        },
    );
    assert_root_owner(owner.as_ref(), topics::LLM_THINKING_CHUNK.name());

    let owner = published_owner(
        &extra,
        &topics::LLM_RESPONSE_COMPLETED,
        LlmResponseCompletedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            llm_call_id: None,
            message: DialogMessage::assistant("answer", Vec::new(), 1),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        },
    );
    assert_root_owner(owner.as_ref(), topics::LLM_RESPONSE_COMPLETED.name());

    let owner = published_owner(
        &extra,
        &topics::LLM_ERROR,
        LlmErrorEvent {
            session_id,
            agent_id,
            turn_id,
            provider: "test-provider".to_string(),
            message: "provider failure".to_string(),
            retryable: false,
        },
    );
    assert_root_owner(owner.as_ref(), topics::LLM_ERROR.name());
}

#[test]
fn nearest_inherited_context_shadows_root_and_rejects_child_root_claims() {
    let agent_scope = root_agent_scope();
    let child_scope = agent_scope.fork();
    child_scope.set_local(
        &keys::AGENT_CONTEXT,
        context_for(SESSION, "agent-child", Some(ROOT_AGENT), 1),
    );
    let leaf = child_scope.fork().fork();

    let spoof = root_presentation();
    let owner = published_owner(&leaf, &topics::TOOL_PRESENTATION_STARTED, spoof.clone());
    let captured = agent_owner(owner.as_ref()).expect("child AgentEventOwner");
    assert_eq!(captured.session_id, SessionId::new(SESSION));
    assert_eq!(captured.agent_id, AgentId::new("agent-child"));
    assert!(!captured.is_root);
    assert!(
        !is_root_tool_presentation(owner.as_ref(), &spoof),
        "root-claiming child payload must be rejected"
    );

    let owner = published_owner(
        &leaf,
        &topics::LLM_RESPONSE_CHUNK,
        LlmResponseChunkEvent {
            session_id: SessionId::new(SESSION),
            agent_id: AgentId::new("agent-child"),
            llm_call_id: None,
            turn_id: TurnId::new("turn-child"),
            delta: "child answer".to_string(),
        },
    );
    let captured = agent_owner(owner.as_ref()).expect("child transcript owner");
    assert_eq!(captured.agent_id, AgentId::new("agent-child"));
    assert!(!captured.is_root);
}

#[test]
fn invalid_nearest_context_cannot_establish_root_ownership() {
    let agent_scope = root_agent_scope();

    let inconsistent = agent_scope.fork();
    inconsistent.set_local(
        &keys::AGENT_CONTEXT,
        context_for(SESSION, ROOT_AGENT, Some("agent-parent"), 1),
    );
    let spoof = root_presentation();
    let owner = published_owner(
        &inconsistent,
        &topics::TOOL_PRESENTATION_STARTED,
        spoof.clone(),
    );
    let captured = agent_owner(owner.as_ref()).expect("inconsistent context still projects");
    assert!(!captured.is_root, "root id with a parent/depth is not root");
    assert!(
        !is_root_tool_presentation(owner.as_ref(), &spoof),
        "inconsistent root context cannot authorize a root snapshot"
    );

    let mistyped = agent_scope.fork();
    mistyped.set_local(&StateKey::<u64>::new(keys::AGENT_CONTEXT.name()), 7u64);
    let owner = published_owner(
        &mistyped,
        &topics::TOOL_PRESENTATION_STARTED,
        root_presentation(),
    );
    assert!(
        owner.is_none(),
        "a mistyped nearest context must not fall back to the inherited root"
    );
}

#[test]
fn missing_context_captures_no_owner_and_cannot_establish_root() {
    let scope = Scope::new_root(ConfigDocument::new()).fork().fork();
    let spoof = root_presentation();

    let owner = published_owner(&scope, &topics::TOOL_PRESENTATION_STARTED, spoof.clone());
    assert!(owner.is_none());
    assert!(agent_owner(owner.as_ref()).is_none());
    assert!(!is_root_tool_presentation(owner.as_ref(), &spoof));

    let owner = published_owner(
        &scope,
        &topics::LLM_THINKING_CHUNK,
        LlmThinkingChunkEvent {
            session_id: SessionId::new(SESSION),
            agent_id: AgentId::new(ROOT_AGENT),
            turn_id: TurnId::new("turn-1"),
            delta: "unowned".to_string(),
        },
    );
    assert!(owner.is_none());
}

#[test]
fn root_ownership_requires_matching_payload_identity_and_valid_root_linkage() {
    let extra = root_agent_scope().fork().fork();
    let valid = root_presentation();
    let owner = published_owner(
        &extra,
        &topics::TOOL_PRESENTATION_COMPLETED,
        valid.clone(),
    );
    assert!(is_root_tool_presentation(owner.as_ref(), &valid));

    let mut wrong_session = valid.clone();
    wrong_session.session_id = SessionId::new("session-other");
    assert!(!is_root_tool_presentation(
        owner.as_ref(),
        &wrong_session
    ));

    let mut wrong_agent = valid.clone();
    wrong_agent.agent_id = AgentId::new("agent-child");
    assert!(!is_root_tool_presentation(owner.as_ref(), &wrong_agent));

    let mut not_root = valid.clone();
    not_root.is_root = false;
    assert!(!is_root_tool_presentation(owner.as_ref(), &not_root));

    let mut parented = valid.clone();
    parented.parent_execution_id = Some("exec-parent".to_string());
    assert!(!is_root_tool_presentation(owner.as_ref(), &parented));

    let mut empty_execution = valid.clone();
    empty_execution.execution_id.clear();
    assert!(!is_root_tool_presentation(
        owner.as_ref(),
        &empty_execution
    ));

    assert!(!is_root_tool_presentation(None, &valid));
    let foreign_owner: EventOwner = Arc::new(42u64);
    assert!(!is_root_tool_presentation(Some(&foreign_owner), &valid));

    let non_root_owner: EventOwner = Arc::new(AgentEventOwner {
        session_id: SessionId::new(SESSION),
        agent_id: AgentId::new(ROOT_AGENT),
        is_root: false,
    });
    assert!(!is_root_tool_presentation(Some(&non_root_owner), &valid));

    let forged_owner: EventOwner = Arc::new(AgentEventOwner {
        session_id: SessionId::new(SESSION),
        agent_id: AgentId::new("agent-other"),
        is_root: true,
    });
    let mut forged_payload = valid;
    forged_payload.agent_id = AgentId::new("agent-other");
    assert!(!is_root_tool_presentation(
        Some(&forged_owner),
        &forged_payload
    ));
}
