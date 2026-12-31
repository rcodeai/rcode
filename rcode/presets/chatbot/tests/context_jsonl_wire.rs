#[path = "common/provider_plugin.rs"]
mod provider_plugin;
#[path = "common/context_wire.rs"]
mod context_wire;
#[path = "common/context_harness.rs"]
mod context_harness;

use context_harness::*;
use rcode_core::{CoreError, CoreResult, HookOutcome, Scope, ScopeFilter};
use rcode_protocol::{
    topics, AgentBlob, AgentId, ContextDecisionAction, ContextDecisionReason, ContextExecution,
    ContextManager, ContextProjection, ContextRequestCounts, ContextRuntime, DialogMessage,
    ImageAttachment, ImageAttachments, ImageInput, LlmRequest, LlmResponse, ModelSpec,
    NativeCompaction, OperationContext, OperationIdIssuer, Role, SessionController, SessionId,
    SessionLease, SessionStore, TokenMeasurements, ToolRegistry, TurnCompletionStatus,
    IMAGE_ATTACHMENTS_KEY,
};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

const CONTEXT_NAMESPACE: &str = "context_management";
const OLD_INPUT: &str = "context-wire-old-user";
const IMAGE_INPUT: &str = "context-wire-new-image-user";
const TOOL_READ_INPUT: &str = "context-wire-read-image-user";
const TINY_PNG_BASE64: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
const TINY_PNG_BYTES: &[u8] = &[
    137, 80, 78, 71, 13, 10, 26, 10, 0, 0, 0, 13, 73, 72, 68, 82, 0, 0, 0, 1, 0, 0, 0, 1, 8, 4, 0,
    0, 0, 181, 28, 12, 2, 0, 0, 0, 11, 73, 68, 65, 84, 120, 218, 99, 100, 248, 15, 0, 1, 5, 1, 1,
    39, 24, 227, 102, 0, 0, 0, 0, 73, 69, 78, 68, 174, 66, 96, 130,
];

async fn open_authorized_trace(
    root: &Scope,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> Option<Arc<rcode_protocol::ContextDispatchTrace>> {
    let runtime = root
        .require_service::<dyn ContextRuntime>()
        .expect("context runtime service");
    let execution = runtime
        .open(root, session_id, agent_id)
        .await
        .expect("authorized context open");
    let trace = execution.dispatch_trace();
    execution.close().await.expect("close context execution");
    trace
}

fn model_target() -> ModelSpec {
    ModelSpec::parse(&format!(
        "{}/{}:default",
        context_wire::PROVIDER_ID,
        context_wire::MODEL
    ))
    .expect("context wire model target")
}

type SavedContextFuture<'a, T> = Pin<Box<dyn Future<Output = CoreResult<T>> + Send + 'a>>;

struct SavedContextExecution {
    scope: Scope,
    lease: Arc<dyn SessionLease>,
    agent_id: AgentId,
}

impl SavedContextExecution {
    fn new(scope: &Scope, lease: &Arc<dyn SessionLease>, agent_id: &AgentId) -> Self {
        Self {
            scope: scope.clone(),
            lease: Arc::clone(lease),
            agent_id: agent_id.clone(),
        }
    }
}

impl ContextExecution for SavedContextExecution {
    fn scope(&self) -> &Scope {
        &self.scope
    }

    fn lease(&self) -> &dyn SessionLease {
        self.lease.as_ref()
    }

    fn agent_id(&self) -> &AgentId {
        &self.agent_id
    }

    fn resolve_models(&self, _selection: Option<&str>) -> CoreResult<Vec<ModelSpec>> {
        Ok(vec![model_target()])
    }

    fn summarize<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _target: &'life1 ModelSpec,
        _request: &'life2 LlmRequest,
    ) -> SavedContextFuture<'async_trait, LlmResponse>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async {
            Err(CoreError::Config(
                "saved context observation does not perform summary side calls".to_string(),
            ))
        })
    }

    fn compact_native<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _target: &'life1 ModelSpec,
        _request: &'life2 LlmRequest,
    ) -> SavedContextFuture<'async_trait, Option<NativeCompaction>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async { Ok(None) })
    }

    fn validate_projection<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _request: &'life1 LlmRequest,
        _projection: &'life2 ContextProjection,
    ) -> SavedContextFuture<'async_trait, ()>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async { Ok(()) })
    }

    fn close<'async_trait>(self: Box<Self>) -> SavedContextFuture<'async_trait, ()>
    where
        Self: 'async_trait,
    {
        Box::pin(async { Ok(()) })
    }
}

fn wire_images(message: &serde_json::Value) -> Vec<String> {
    message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|part| {
            (part["type"] == "image_url")
                .then(|| part["image_url"]["url"].as_str().map(str::to_string))
                .flatten()
        })
        .collect()
}

fn assert_image_attachments(message: &DialogMessage) {
    let attachments: ImageAttachments = serde_json::from_value(
        message
            .extra
            .get(IMAGE_ATTACHMENTS_KEY)
            .expect("image-bearing message carries public image attachments")
            .clone(),
    )
    .expect("parse public image attachments");
    assert_eq!(attachments.version, 1);
    assert_eq!(attachments.images.len(), 1);
    assert_eq!(attachments.images[0].mime_type, "image/png");
    assert_eq!(attachments.images[0].data_base64, TINY_PNG_BASE64);
}

fn assert_projected_summary(projection: &ContextProjection) {
    assert!(projection.native.is_none());
    assert_eq!(projection.messages.len(), 4);
    assert_eq!(projection.messages[0].role, Role::User);
    assert_eq!(projection.messages[0].content, OLD_INPUT);
    assert_eq!(projection.messages[1].role, Role::System);
    assert_eq!(projection.messages[1].content, context_wire::SUMMARY_RESPONSE);
    assert_eq!(projection.messages[2].role, Role::User);
    assert_eq!(projection.messages[2].content, IMAGE_INPUT);
    assert_image_attachments(&projection.messages[2]);
    assert_eq!(projection.messages[3].role, Role::Assistant);
    assert_eq!(
        projection.messages[3].content,
        context_wire::ROOT_RECOVERED_RESPONSE
    );
    assert!(projection
        .messages
        .iter()
        .all(|message| message.content != context_wire::ROOT_FIRST_RESPONSE));
}

fn projection_request(canonical: &[DialogMessage], target: &ModelSpec) -> LlmRequest {
    LlmRequest {
        provider: target.provider.clone(),
        model: target.model.clone(),
        system_prompt: None,
        messages: canonical.to_vec(),
        tools: Vec::new(),
        temperature: None,
        max_tokens: None,
        timeout_ms: None,
        streaming_timeout_ms: None,
        max_retries: None,
        thinking_level: target.thinking_level.clone(),
        extra: serde_json::Map::new(),
    }
}

/// `CTX-API-03`, `CTX-ACC-03`, `PROTO-API-05`: malformed hook drafts fail before dispatch
/// without becoming canonical history.
#[tokio::test]
async fn c29_invalid_projection_never_reaches_provider() {
    let temporary = tempfile::tempdir().expect("create isolated data directory");
    let (provider, wire) = context_wire::spawn();
    let (engine, engine_task) = start_engine(temporary.path(), provider).await;
    let root = engine.root_scope();
    let mut completed = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("subscribe to turn completions");
    let controller = root
        .require_service::<dyn SessionController>()
        .expect("session controller");

    let call = rcode_protocol::ToolCallRequest {
        id: "c29-call".to_string(),
        name: "read".to_string(),
        arguments: serde_json::Map::new(),
    };
    let mut non_assistant = DialogMessage::user("c29-invalid", 0);
    non_assistant.tool_calls.push(call.clone());
    let incomplete = DialogMessage::assistant("c29-invalid", vec![call.clone()], 0);
    let mut orphan = DialogMessage::tool_outcome_unknown("c29-orphan".to_string(), 0);
    orphan.content = "c29-invalid".to_string();
    let mut mismatch = DialogMessage::tool_outcome_unknown("c29-other".to_string(), 0);
    mismatch.content = "c29-invalid".to_string();
    let drafts = [
        vec![non_assistant],
        vec![incomplete],
        vec![orphan],
        vec![DialogMessage::assistant("c29-invalid", vec![call], 0), mismatch],
    ];
    let hook_runs = Arc::new(AtomicUsize::new(0));
    let hook_counter = Arc::clone(&hook_runs);
    root.hooks()
        .register(&rcode_protocol::hooks::LLM_BEFORE_REQUEST, 0, move |_scope, payload| {
            let index = hook_counter.fetch_add(1, Ordering::SeqCst);
            // Consecutive ordinary roles remain legal; only the following tool group is invalid.
            payload.request.messages.push(DialogMessage::assistant("c29-ordinary", vec![], 0));
            payload.request.messages.push(DialogMessage::user("c29-ordinary", 0));
            payload.request.messages.extend(drafts[index].clone());
            Box::pin(async { Ok(HookOutcome::Continue) })
        })
        .expect("register before_request hook");

    for (index, reason) in [
        "non-assistant history message",
        "missing ordered results",
        "unmatched tool result",
        "does not match its assistant call",
    ].iter().enumerate() {
        let session_id = SessionId::new(format!("c29-invalid-{index}"));
        let turn = submit_turn(
            &root,
            &mut completed,
            &session_id,
            &format!("c29-turn-{index}"),
            "c29-user-input",
            Vec::new(),
        ).await;
        assert_eq!(hook_runs.load(Ordering::SeqCst), index + 1);
        assert_eq!(turn.status, TurnCompletionStatus::Failed);
        let error = turn.error.as_deref().expect("projection rejection reason");
        assert!(error.contains("invalid context history") && error.contains(*reason), "{error}");
        assert!(wire.requests().is_empty(), "invalid projection reached provider wire");
        let history = controller.load_session_messages(&session_id).await.expect("load canonical history");
        assert!(history.iter().any(|message| message.content == "c29-user-input"));
        assert!(history.iter().all(|message| !message.content.starts_with("c29-invalid") && message.content != "c29-ordinary"));
        rcode_protocol::validate_tool_history(&history).expect("canonical history remains valid");
    }
    stop_engine(&root, engine_task).await;
}

/// `CTX-ACC-02`, `CTX-ACC-03`, `CTX-ACC-04`, `CTX-ACC-05`, `PROTO-API-14`, `AGT-API-04`,
/// `PBOT-API-01`: structured context overflow performs one real incremental-summary side call
/// before recovery, preserves the protected image-bearing user turn on the provider wire and in
/// canonical JSONL history, persists context observation across JSONL reopen, forks saved context
/// with parent/child isolation, and rejects writes through a released lease without committing.
#[tokio::test]
async fn context_overflow_summary_image_wire_reopens_and_forks_on_jsonl() {
    let temporary = tempfile::tempdir().expect("create isolated data directory");
    let data_dir = temporary.path();
    let session_id = SessionId::new("chatbot-context-wire-jsonl");
    let root_agent = AgentId::new(format!("{}.agent-0", session_id.0));
    let fork_agent = AgentId::new(format!("{}.agent-fork", session_id.0));
    let (provider, wire) = context_wire::spawn();
    let (engine, engine_task) = start_engine(data_dir, provider.clone()).await;
    let root = engine.root_scope();
    let mut completed = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("subscribe to turn completions");

    let old_turn = submit_turn(
        &root,
        &mut completed,
        &session_id,
        "context-wire-old-turn",
        OLD_INPUT,
        Vec::new(),
    )
    .await;
    assert_eq!(old_turn.status, TurnCompletionStatus::Completed);
    assert_eq!(
        old_turn.final_content.as_deref(),
        Some(context_wire::ROOT_FIRST_RESPONSE)
    );

    let image_turn = submit_turn(
        &root,
        &mut completed,
        &session_id,
        "context-wire-image-turn",
        IMAGE_INPUT,
        vec![ImageInput::Inline(ImageAttachment {
            mime_type: "image/png".to_string(),
            data_base64: TINY_PNG_BASE64.to_string(),
        })],
    )
    .await;
    assert_eq!(image_turn.status, TurnCompletionStatus::Completed);
    assert_eq!(
        image_turn.final_content.as_deref(),
        Some(context_wire::ROOT_RECOVERED_RESPONSE)
    );

    let data_url = format!("data:image/png;base64,{TINY_PNG_BASE64}");
    let requests = wire.requests();
    assert_eq!(
        requests.len(),
        4,
        "expected old root, structured overflow root, real summary, and recovered root"
    );
    for request in &requests {
        assert_eq!(request["model"].as_str(), Some(context_wire::MODEL));
    }

    let old_messages = wire_messages(&requests[0]);
    assert_eq!(old_messages.len(), 2);
    assert_eq!(old_messages[0]["role"].as_str(), Some("system"));
    assert_eq!(old_messages[1]["role"].as_str(), Some("user"));
    assert_eq!(wire_text(&old_messages[1]), OLD_INPUT);
    assert!(wire_images(&old_messages[1]).is_empty());

    assert_eq!(requests[1]["stream"].as_bool(), Some(true));
    let overflow_messages = wire_messages(&requests[1]);
    assert_eq!(overflow_messages.len(), 4);
    assert_eq!(overflow_messages[0]["role"].as_str(), Some("system"));
    assert_eq!(wire_text(&overflow_messages[1]), OLD_INPUT);
    assert_eq!(overflow_messages[2]["role"].as_str(), Some("assistant"));
    assert_eq!(
        wire_text(&overflow_messages[2]),
        context_wire::ROOT_FIRST_RESPONSE
    );
    let newest_image_message = &overflow_messages[3];
    assert_eq!(newest_image_message["role"].as_str(), Some("user"));
    assert_eq!(wire_text(newest_image_message), IMAGE_INPUT);
    assert_eq!(wire_images(newest_image_message), vec![data_url.clone()]);

    assert_eq!(requests[2]["stream"].as_bool(), Some(false));
    let summary_messages = wire_messages(&requests[2]);
    assert!(summary_messages.len() >= 2);
    let summary_prompt_message = summary_messages.last().expect("summary prompt message");
    assert_eq!(summary_prompt_message["role"].as_str(), Some("user"));
    let summary_prompt = wire_text(summary_prompt_message);
    assert!(summary_prompt.contains(context_wire::ROOT_FIRST_RESPONSE));
    assert!(!summary_prompt.contains(IMAGE_INPUT));
    assert!(!summary_prompt.contains(TINY_PNG_BASE64));
    assert!(!requests[2].to_string().contains("image_url"));

    assert_eq!(requests[3]["stream"].as_bool(), Some(true));
    let recovered_messages = wire_messages(&requests[3]);
    assert_eq!(recovered_messages.len(), 4);
    assert_eq!(recovered_messages[0]["role"].as_str(), Some("system"));
    assert_eq!(wire_text(&recovered_messages[1]), OLD_INPUT);
    assert_eq!(recovered_messages[2]["role"].as_str(), Some("system"));
    assert_eq!(
        wire_text(&recovered_messages[2]),
        context_wire::SUMMARY_RESPONSE
    );
    assert_eq!(recovered_messages[3], *newest_image_message);
    assert!(!recovered_messages
        .iter()
        .any(|message| wire_text(message) == context_wire::ROOT_FIRST_RESPONSE));

    let trace = open_authorized_trace(&root, &session_id, &root_agent)
        .await
        .expect("recovered dispatch publishes a context trace");
    assert!(trace.generation > 0);
    assert_eq!(trace.call_id, 1);
    assert_eq!(trace.target, model_target());
    assert_eq!(trace.window, None);
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    let definitions = registry.definitions(None);
    let expected_schema_bytes = definitions
        .iter()
        .map(|tool| {
            serde_json::to_string(tool)
                .expect("serialize tool definition")
                .len() as u64
        })
        .sum::<u64>();
    let expected_text_bytes = wire_text(&recovered_messages[0]).len() as u64
        + recovered_messages[1..]
            .iter()
            .map(|message| wire_text(message).len() as u64)
            .sum::<u64>();
    assert_eq!(
        requests[3]["tools"]
            .as_array()
            .expect("recovered request tools")
            .len(),
        definitions.len()
    );
    assert_eq!(
        trace.counts,
        ContextRequestCounts {
            messages: 3,
            tools: definitions.len() as u64,
            images: 1,
            text_bytes: expected_text_bytes,
            schema_bytes: expected_schema_bytes,
            image_bytes: TINY_PNG_BASE64.len() as u64,
            text_tokens: None,
            schema_tokens: None,
            media_tokens: None,
            output_reserve_tokens: None,
        }
    );
    assert_eq!(
        trace.measurements,
        Some(TokenMeasurements {
            input_tokens: Some(23),
            output_tokens: Some(7),
            cache_read_input_tokens: None,
            cache_write_input_tokens: None,
        })
    );
    assert_eq!(trace.decisions.len(), 3);
    assert_eq!(
        trace
            .decisions
            .iter()
            .map(|decision| (decision.action, decision.reason, decision.token_delta))
            .collect::<Vec<_>>(),
        vec![
            (
                ContextDecisionAction::Included,
                ContextDecisionReason::Retained,
                None,
            ),
            (
                ContextDecisionAction::Replaced,
                ContextDecisionReason::Summary,
                None,
            ),
            (
                ContextDecisionAction::Included,
                ContextDecisionReason::Retained,
                None,
            ),
        ]
    );
    for decision in &trace.decisions {
        assert_eq!(decision.refs.len(), 1);
        assert!(!decision.refs[0].is_empty());
    }
    let mut decision_refs = trace
        .decisions
        .iter()
        .map(|decision| decision.refs[0].clone())
        .collect::<Vec<_>>();
    decision_refs.sort();
    decision_refs.dedup();
    assert_eq!(decision_refs.len(), 3);

    let store = root
        .require_service::<dyn SessionStore>()
        .expect("session store service");
    let lease = bounded("acquire JSONL session lease", store.lease_session(&session_id))
        .await
        .expect("acquire real JSONL session lease");
    let canonical = lease
        .load_messages(&root_agent)
        .await
        .expect("load canonical history");
    assert_eq!(canonical.len(), 4);
    assert_eq!(canonical[0].role, Role::User);
    assert_eq!(canonical[0].content, OLD_INPUT);
    assert_eq!(canonical[1].role, Role::Assistant);
    assert_eq!(canonical[1].content, context_wire::ROOT_FIRST_RESPONSE);
    assert_eq!(canonical[2].role, Role::User);
    assert_eq!(canonical[2].content, IMAGE_INPUT);
    assert_image_attachments(&canonical[2]);
    assert_eq!(canonical[3].role, Role::Assistant);
    assert_eq!(canonical[3].content, context_wire::ROOT_RECOVERED_RESPONSE);
    assert!(canonical.iter().all(|message| message.id.is_some()));
    assert!(canonical
        .iter()
        .all(|message| message.content != context_wire::SUMMARY_RESPONSE));

    let parent_blob = lease
        .load_agent_blob(&root_agent, CONTEXT_NAMESPACE)
        .await
        .expect("load saved context blob")
        .expect("context management saved a JSONL agent blob");
    assert!(parent_blob.revision > 0);

    lease
        .fork_messages(&root_agent, &fork_agent)
        .await
        .expect("fork saved history and context");
    let child_history = lease
        .load_messages(&fork_agent)
        .await
        .expect("load forked history");
    assert_eq!(child_history, canonical);
    let child_fork_blob = lease
        .load_agent_blob(&fork_agent, CONTEXT_NAMESPACE)
        .await
        .expect("load forked context blob")
        .expect("fork copied the saved context blob");
    assert_eq!(child_fork_blob, parent_blob);
    assert!(lease
        .load_agent_blob(&AgentId::new("unrelated-agent"), CONTEXT_NAMESPACE)
        .await
        .expect("load unrelated blob")
        .is_none());

    let target = model_target();
    let request = projection_request(&canonical, &target);
    let child_after_fork = {
        let manager = root
            .require_service::<dyn ContextManager>()
            .expect("context manager service");
        let parent_execution = SavedContextExecution::new(&root, &lease, &root_agent);
        let parent_status = manager
            .status(&parent_execution)
            .await
            .expect("observe parent context status");
        assert_eq!(parent_status.used_tokens, Some(30));
        assert_eq!(
            parent_status
                .observation
                .as_ref()
                .map(|observation| (observation.input_tokens, observation.output_tokens)),
            Some((Some(23), Some(7)))
        );

        let child_execution = SavedContextExecution::new(&root, &lease, &fork_agent);
        let child_status = manager
            .status(&child_execution)
            .await
            .expect("observe forked context status");
        assert_eq!(
            child_status.observation, None,
            "fork does not inherit the parent observation"
        );

        let parent_projection = manager
            .before_dispatch(&parent_execution, &request, &target, None)
            .await
            .expect("observe saved parent projection");
        assert_projected_summary(&parent_projection);
        let child_projection = manager
            .before_dispatch(&child_execution, &request, &target, None)
            .await
            .expect("observe forked saved projection");
        assert_projected_summary(&child_projection);

        let parent_after = lease
            .load_agent_blob(&root_agent, CONTEXT_NAMESPACE)
            .await
            .expect("reload parent context blob")
            .expect("parent context blob remains");
        assert_eq!(
            parent_after, parent_blob,
            "child fork rebinding must not rewrite the parent context"
        );
        let child_after = lease
            .load_agent_blob(&fork_agent, CONTEXT_NAMESPACE)
            .await
            .expect("reload forked context blob")
            .expect("forked context blob remains");
        assert_ne!(child_after, parent_blob);
        assert!(child_after.revision > parent_blob.revision);
        let parent_status_after = manager
            .status(&parent_execution)
            .await
            .expect("reobserve parent status");
        assert_eq!(parent_status_after.used_tokens, Some(30));
        assert_eq!(
            parent_status_after
                .observation
                .as_ref()
                .map(|observation| (observation.input_tokens, observation.output_tokens)),
            Some((Some(23), Some(7)))
        );
        let child_status_after = manager
            .status(&child_execution)
            .await
            .expect("reobserve child status");
        assert_eq!(child_status_after.observation, None);
        child_after
    };

    lease.release().await.expect("release JSONL session lease");
    let runtime = root
        .require_service::<dyn ContextRuntime>()
        .expect("context runtime service");
    assert!(
        runtime.open(&root, &session_id, &fork_agent).await.is_err(),
        "store-only forked child has no live authorized execution or inherited trace"
    );
    assert!(lease
        .append_message(&fork_agent, DialogMessage::user("stale-after-release", 0))
        .await
        .is_err());
    let stale_blob = AgentBlob {
        version: parent_blob.version,
        revision: parent_blob.revision + 1,
        payload: b"stale-after-release".to_vec(),
    };
    assert!(lease
        .save_agent_blob(
            &root_agent,
            CONTEXT_NAMESPACE,
            Some(parent_blob.revision),
            &stale_blob,
        )
        .await
        .is_err());

    let fresh_lease = bounded(
        "reacquire JSONL session lease",
        store.lease_session(&session_id),
    )
    .await
    .expect("reacquire JSONL lease after stale writes");
    assert_eq!(
        fresh_lease
            .load_messages(&root_agent)
            .await
            .expect("reload parent history"),
        canonical
    );
    assert_eq!(
        fresh_lease
            .load_messages(&fork_agent)
            .await
            .expect("reload child history"),
        canonical
    );
    assert_eq!(
        fresh_lease
            .load_agent_blob(&root_agent, CONTEXT_NAMESPACE)
            .await
            .expect("reload parent blob after stale write")
            .as_ref(),
        Some(&parent_blob)
    );
    assert_eq!(
        fresh_lease
            .load_agent_blob(&fork_agent, CONTEXT_NAMESPACE)
            .await
            .expect("reload child blob after stale write")
            .as_ref(),
        Some(&child_after_fork)
    );
    fresh_lease
        .release()
        .await
        .expect("release fresh JSONL lease");

    stop_engine(&root, engine_task).await;

    let (reopened, reopened_task) = start_engine(data_dir, provider).await;
    let reopened_root = reopened.root_scope();
    let reopened_controller = reopened_root
        .require_service::<dyn SessionController>()
        .expect("reopened session controller service");
    let issuer = reopened_root.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    let attached = reopened_controller
        .attach_session(
            OperationContext::new(issuer.issue().expect("issue reopen attach operation id")),
            &session_id,
        )
        .await
        .expect("attach reopened JSONL session");
    assert_eq!(attached.outcome.session_id, session_id);
    let reopened_store = reopened_root
        .require_service::<dyn SessionStore>()
        .expect("reopened session store service");
    let reopened_lease = bounded(
        "acquire reopened JSONL session lease",
        reopened_store.lease_session(&session_id),
    )
    .await
    .expect("acquire reopened JSONL session lease");
    assert_eq!(
        reopened_lease
            .load_messages(&root_agent)
            .await
            .expect("load reopened canonical history"),
        canonical,
        "JSONL reopen preserves canonical history"
    );
    assert_eq!(
        reopened_lease
            .load_messages(&fork_agent)
            .await
            .expect("load reopened forked history"),
        canonical
    );
    assert_eq!(
        reopened_lease
            .load_agent_blob(&root_agent, CONTEXT_NAMESPACE)
            .await
            .expect("load reopened parent context blob")
            .as_ref(),
        Some(&parent_blob)
    );
    assert_eq!(
        reopened_lease
            .load_agent_blob(&fork_agent, CONTEXT_NAMESPACE)
            .await
            .expect("load reopened child context blob")
            .as_ref(),
        Some(&child_after_fork)
    );

    let reopened_manager = reopened_root
        .require_service::<dyn ContextManager>()
        .expect("reopened context manager service");
    let reopened_parent_execution =
        SavedContextExecution::new(&reopened_root, &reopened_lease, &root_agent);
    let reopened_parent_status = reopened_manager
        .status(&reopened_parent_execution)
        .await
        .expect("observe reopened parent status");
    assert_eq!(reopened_parent_status.used_tokens, Some(30));
    assert_eq!(
        reopened_parent_status
            .observation
            .as_ref()
            .map(|observation| (observation.input_tokens, observation.output_tokens)),
        Some((Some(23), Some(7)))
    );
    let reopened_projection = reopened_manager
        .before_dispatch(&reopened_parent_execution, &request, &target, None)
        .await
        .expect("observe reopened parent projection");
    assert_projected_summary(&reopened_projection);

    let reopened_child_execution =
        SavedContextExecution::new(&reopened_root, &reopened_lease, &fork_agent);
    let reopened_child_status = reopened_manager
        .status(&reopened_child_execution)
        .await
        .expect("observe reopened child status");
    assert_eq!(reopened_child_status.observation, None);
    let reopened_child_projection = reopened_manager
        .before_dispatch(&reopened_child_execution, &request, &target, None)
        .await
        .expect("observe reopened child projection");
    assert_projected_summary(&reopened_child_projection);
    assert_eq!(
        reopened_lease
            .load_agent_blob(&root_agent, CONTEXT_NAMESPACE)
            .await
            .expect("reload reopened parent blob after child observation")
            .as_ref(),
        Some(&parent_blob)
    );
    reopened_lease
        .release()
        .await
        .expect("release reopened JSONL lease");
    assert!(
        open_authorized_trace(&reopened_root, &session_id, &root_agent)
            .await
            .is_none(),
        "reattached session must not inherit the prior dispatch trace"
    );
    stop_engine(&reopened_root, reopened_task).await;

    assert_eq!(
        wire.requests().len(),
        4,
        "JSONL reopen and public context observation issue no provider calls"
    );
    drop(wire);
}

/// `CTX-API-06`, `CTX-ACC-05`, `TOOL-API-04`, `TOOL-ACC-03`, `PROTO-API-01`, `PROTO-API-14`,
/// `LLM-API-03`, `PBOT-API-01`: a real `read` tool call on a local PNG normalizes the image once
/// through the actual `ContextManager`, persists one canonical tool-result image attachment, and
/// sends the corresponding OpenAI-compatible image block on the next root request.
#[tokio::test]
async fn read_tool_local_png_normalizes_once_to_canonical_tool_result_and_image_wire() {
    let temporary = tempfile::tempdir().expect("create isolated data directory");
    let data_dir = temporary.path();
    let image_path = data_dir.join(context_wire::TOOL_READ_PATH);
    std::fs::write(&image_path, TINY_PNG_BYTES).expect("write local PNG for the read tool");
    let session_id = SessionId::new("chatbot-context-wire-read-tool");
    let root_agent = AgentId::new(format!("{}.agent-0", session_id.0));
    let (provider, wire) = context_wire::spawn_independent();
    let (engine, engine_task) = start_engine(data_dir, provider).await;
    let root = engine.root_scope();
    let _manager = root
        .require_service::<dyn ContextManager>()
        .expect("actual context manager service");
    let mut completed = root
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("subscribe to turn completions");

    let turn = submit_turn(
        &root,
        &mut completed,
        &session_id,
        "context-wire-read-tool-turn",
        TOOL_READ_INPUT,
        Vec::new(),
    )
    .await;
    assert_eq!(turn.status, TurnCompletionStatus::Completed);
    assert_eq!(
        turn.final_content.as_deref(),
        Some(context_wire::TOOL_READ_FINAL_RESPONSE)
    );

    let requests = wire.requests();
    assert_eq!(
        requests.len(),
        2,
        "expected the tool-call root request and the final root request"
    );
    for request in &requests {
        assert_eq!(request["model"].as_str(), Some(context_wire::MODEL));
        assert_eq!(request["stream"].as_bool(), Some(true));
    }

    let first_messages = wire_messages(&requests[0]);
    assert_eq!(first_messages.len(), 2);
    assert_eq!(first_messages[0]["role"].as_str(), Some("system"));
    assert_eq!(first_messages[1]["role"].as_str(), Some("user"));
    assert_eq!(wire_text(&first_messages[1]), TOOL_READ_INPUT);
    assert!(first_messages
        .iter()
        .all(|message| wire_images(message).is_empty()));
    assert!(requests[0]["tools"]
        .as_array()
        .is_some_and(|tools| tools
            .iter()
            .any(|tool| tool["function"]["name"] == "read")));

    let second_messages = wire_messages(&requests[1]);
    let tool_call_message = second_messages
        .iter()
        .find(|message| message["role"] == "assistant" && message.get("tool_calls").is_some())
        .expect("second root request carries the assistant tool call");
    let tool_calls = tool_call_message["tool_calls"]
        .as_array()
        .expect("assistant tool_calls array");
    assert_eq!(tool_calls.len(), 1);
    assert_eq!(
        tool_calls[0]["id"].as_str(),
        Some(context_wire::TOOL_READ_CALL_ID)
    );
    assert_eq!(tool_calls[0]["function"]["name"].as_str(), Some("read"));
    let arguments: serde_json::Value = serde_json::from_str(
        tool_calls[0]["function"]["arguments"]
            .as_str()
            .expect("read tool arguments JSON text"),
    )
    .expect("parse read tool arguments");
    assert_eq!(
        arguments["path"].as_str(),
        Some(context_wire::TOOL_READ_PATH)
    );

    let tool_result_message = second_messages
        .iter()
        .find(|message| message["role"] == "tool")
        .expect("second root request carries the canonical tool result");
    assert_eq!(
        tool_result_message["tool_call_id"].as_str(),
        Some(context_wire::TOOL_READ_CALL_ID)
    );
    let tool_output = wire_text(tool_result_message);
    assert!(tool_output.starts_with("Image: "));
    assert!(tool_output.ends_with("context-wire-read.png"));
    assert!(wire_images(tool_result_message).is_empty());

    let image_message = second_messages
        .iter()
        .find(|message| !wire_images(message).is_empty())
        .expect("OpenAI-compatible wire carries the tool-result image block");
    assert_eq!(image_message["role"].as_str(), Some("user"));
    assert_eq!(
        wire_images(image_message),
        vec![format!("data:image/png;base64,{TINY_PNG_BASE64}")]
    );
    assert!(wire_text(image_message).contains(context_wire::TOOL_READ_CALL_ID));

    let store = root
        .require_service::<dyn SessionStore>()
        .expect("session store service");
    let lease = bounded(
        "acquire read-tool JSONL session lease",
        store.lease_session(&session_id),
    )
    .await
    .expect("acquire real JSONL session lease");
    let canonical = lease
        .load_messages(&root_agent)
        .await
        .expect("load canonical read-tool history");
    assert_eq!(canonical.len(), 4);
    assert_eq!(canonical[0].role, Role::User);
    assert_eq!(canonical[0].content, TOOL_READ_INPUT);
    assert!(canonical[0].extra.get(IMAGE_ATTACHMENTS_KEY).is_none());
    assert_eq!(canonical[1].role, Role::Assistant);
    assert_eq!(canonical[1].tool_calls.len(), 1);
    assert_eq!(canonical[1].tool_calls[0].id, context_wire::TOOL_READ_CALL_ID);
    assert_eq!(canonical[1].tool_calls[0].name, "read");
    assert_eq!(
        canonical[1].tool_calls[0]
            .arguments
            .get("path")
            .and_then(serde_json::Value::as_str),
        Some(context_wire::TOOL_READ_PATH)
    );
    assert_eq!(canonical[2].role, Role::Tool);
    assert_eq!(
        canonical[2].tool_call_id.as_deref(),
        Some(context_wire::TOOL_READ_CALL_ID)
    );
    assert_eq!(canonical[2].content, tool_output);
    assert_image_attachments(&canonical[2]);
    assert_eq!(canonical[3].role, Role::Assistant);
    assert_eq!(canonical[3].content, context_wire::TOOL_READ_FINAL_RESPONSE);
    assert!(canonical.iter().all(|message| message.id.is_some()));
    lease.release().await.expect("release JSONL session lease");
    stop_engine(&root, engine_task).await;

    assert_eq!(
        wire.requests().len(),
        2,
        "canonical history verification issues no provider calls"
    );
    drop(wire);
}

