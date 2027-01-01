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
    CommandContext, CommandRegistry, ContextManager, ContextProjection, ContextRequestCounts, ContextRuntime, DialogMessage,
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
        native_tool_appends: Vec::new(),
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
    let expected_schema_chars = definitions
        .iter()
        .map(|tool| {
            serde_json::to_string(tool)
                .expect("serialize tool definition")
                .chars().count() as u64
        })
        .sum::<u64>();
    let expected_text_chars = wire_text(&recovered_messages[0]).chars().count() as u64
        + recovered_messages[1..]
            .iter()
            .map(|message| wire_text(message).chars().count() as u64)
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
            text_chars: expected_text_chars,
            schema_chars: expected_schema_chars,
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

/// Native compaction uses the Responses transport while the agent retains canonical tool history.
#[tokio::test]
async fn native_compaction_preserves_tool_pair_and_hook_privacy() {
    fn assert_public(value: &serde_json::Value) {
        match value {
            serde_json::Value::Object(fields) => {
                assert!(!fields.contains_key(rcode_protocol::NATIVE_COMPACTION_KEY));
                assert!(!fields.contains_key(rcode_protocol::PROVIDER_CONTINUATION_KEY));
                for field in fields.values() {
                    assert_public(field);
                }
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    assert_public(item);
                }
            }
            serde_json::Value::String(text) => {
                assert!(!text.contains(context_wire::NATIVE_OPAQUE));
                assert!(!text.contains(context_wire::NATIVE_REASONING_OPAQUE));
            }
            _ => {}
        }
    }

    let temporary = tempfile::tempdir().expect("create native wire directory");
    std::fs::write(temporary.path().join(context_wire::TOOL_READ_PATH), "native tool result")
        .expect("write read fixture");
    let (provider, wire) = context_wire::spawn_native();
    let mut config = config(temporary.path());
    config.insert("context_management".into(), serde_json::json!({
        "triggers": ["context_overflow"], "strategy_order": ["native"]
    }));
    let (engine, task) = start_engine_with_config(provider, config).await;
    let root = engine.root_scope();
    let controller = root.require_service::<dyn SessionController>().expect("session controller");
    let before = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = Arc::clone(&before);
    root.hooks().register(&rcode_protocol::hooks::LLM_BEFORE_REQUEST, 0, move |_, payload| {
        captured.lock().unwrap().push(serde_json::to_value(&payload.request).unwrap());
        Box::pin(async { Ok(HookOutcome::Continue) })
    }).expect("register request hook");
    let after = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = Arc::clone(&after);
    root.hooks().register(&rcode_protocol::hooks::LLM_AFTER_RESPONSE, 0, move |_, payload| {
        captured.lock().unwrap().push(serde_json::to_value(&payload.response).unwrap());
        Box::pin(async { Ok(HookOutcome::Continue) })
    }).expect("register response hook");
    let mut completed = root.event_bus().subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All).unwrap();
    let mut responses = root.event_bus().subscribe_observer(&topics::LLM_RESPONSE_COMPLETED, ScopeFilter::All).unwrap();
    let mut sent = root.event_bus().subscribe_observer(&topics::LLM_REQUEST_SENT, ScopeFilter::All).unwrap();
    let session = SessionId::new("native-wire-session");
    let first = submit_turn(&root, &mut completed, &session, "native-old", OLD_INPUT, vec![]).await;
    assert_eq!(first.status, TurnCompletionStatus::Completed);
    let original = controller.load_session_messages(&session).await.expect("load original history");
    let second = submit_turn(&root, &mut completed, &session, "native-new", TOOL_READ_INPUT, vec![]).await;
    assert_eq!(second.status, TurnCompletionStatus::Completed);
    assert_eq!(second.final_content.as_deref(), Some(context_wire::ROOT_RECOVERED_RESPONSE));

    let requests = wire.requests();
    assert_eq!(requests.len(), 5);
    assert!(requests[2].get("stream").is_none(), "native compact request");
    assert_eq!(wire.paths(), vec![
        "/v1/responses", "/v1/responses", "/v1/responses/compact",
        "/v1/responses", "/v1/responses",
    ]);
    let compact_source = requests[2]["input"].as_array().expect("compact source input");
    assert_eq!(compact_source.len(), 2);
    assert_eq!(compact_source[0], serde_json::json!({"role":"user","content":OLD_INPUT}));
    assert!(compact_source[1].to_string().contains(context_wire::ROOT_FIRST_RESPONSE));
    let compacted = serde_json::json!({"type":"compaction","id":"native_compact_item",
        "encrypted_content":context_wire::NATIVE_OPAQUE});
    let recovered_input = requests[3]["input"].as_array().expect("recovered Responses input");
    assert_eq!(recovered_input, &vec![
        compacted.clone(), serde_json::json!({"role":"user","content":TOOL_READ_INPUT}),
    ]);
    let input = requests[4]["input"].as_array().expect("continued Responses input");
    assert_eq!(input.len(), 5);
    assert_eq!(&input[..2], recovered_input.as_slice());
    assert_eq!(input[2], serde_json::json!({
        "id":"native_reasoning","type":"reasoning","status":"completed","summary":[],
        "encrypted_content":context_wire::NATIVE_REASONING_OPAQUE,
    }));
    assert_eq!(input[3], serde_json::json!({
        "id":"native_item_call","type":"function_call","status":"completed",
        "call_id":context_wire::NATIVE_CALL_ID,"name":"read",
        "arguments":serde_json::json!({"path":context_wire::TOOL_READ_PATH}).to_string(),
    }));
    assert_eq!(input[4]["type"], "function_call_output");
    assert_eq!(input[4]["call_id"], context_wire::NATIVE_CALL_ID);
    assert!(input[4]["output"].as_str().unwrap().contains("native tool result"));

    let history = controller.load_session_messages(&session).await.expect("load canonical history");
    assert_eq!(history.len(), 6);
    assert_eq!(&history[..original.len()], original.as_slice());
    assert_eq!(history[2].content, TOOL_READ_INPUT);
    assert_eq!(history[3].role, Role::Assistant);
    assert_eq!(history[4].role, Role::Tool);
    assert_eq!(history[5].content, context_wire::ROOT_RECOVERED_RESPONSE);
    assert_eq!(input[4]["output"].as_str(), Some(history[4].content.as_str()));
    rcode_protocol::validate_tool_history(&history).expect("canonical tool pairing");
    assert!(history.iter().any(|message| message.tool_calls.iter().any(|call| call.id == context_wire::NATIVE_CALL_ID)));
    assert!(history.iter().any(|message| message.tool_call_id.as_deref() == Some(context_wire::NATIVE_CALL_ID)));
    assert!(!serde_json::to_string(&history).unwrap().contains(context_wire::NATIVE_OPAQUE));
    let before = before.lock().unwrap();
    let after = after.lock().unwrap();
    assert!(before.iter().any(|request| request["messages"].as_array().is_some_and(|messages|
        messages.iter().any(|message| message["tool_call_id"] == context_wire::NATIVE_CALL_ID))));
    assert!(after.iter().any(|response| response["message"]["tool_calls"].as_array().is_some_and(|calls|
        calls.iter().any(|call| call["id"] == context_wire::NATIVE_CALL_ID))));
    for value in before.iter().chain(after.iter()) {
        assert_public(value);
    }
    drop(before);
    drop(after);
    let response_events = responses.drain_observer_snapshot().expect("response observer");
    let request_events = sent.drain_observer_snapshot().expect("request observer");
    assert_eq!(responses.lagged_count(), 0);
    assert_eq!(sent.lagged_count(), 0);
    assert_eq!(response_events.len(), 3);
    assert_eq!(request_events.len(), 4);
    for (event, index) in response_events.iter().zip([1, 3, 5]) {
        assert_eq!(event.payload.message, history[index]);
    }
    let tool_response = &response_events[1].payload.message;
    assert!(tool_response.tool_calls.iter().any(|call| call.id == context_wire::NATIVE_CALL_ID));
    let continuation = tool_response.extra.get(rcode_protocol::PROVIDER_CONTINUATION_KEY)
        .expect("completed tool response retains native continuation");
    assert!(continuation.to_string().contains(context_wire::NATIVE_REASONING_OPAQUE));
    assert!(request_events.iter().all(|event| event.payload.provider == context_wire::PROVIDER_ID));
    for event in request_events {
        assert_public(&serde_json::to_value(event.payload.as_ref()).unwrap());
    }
    assert_public(&serde_json::to_value(&second).unwrap());
    stop_engine(&root, task).await;
}

/// An inactive real context manager leaves a fresh request unchanged and does not invent usage.
#[tokio::test]
async fn c23_inactive_context_manager_preserves_provider_wire_and_unknown_usage() {
    let temporary = tempfile::tempdir().expect("create parity workspace");
    let session = SessionId::new("c23-wire-parity");
    let agent = AgentId::new(format!("{}.agent-0", session.0));
    let mut captured = Vec::new();

    for with_context in [false, true] {
        let data_dir = temporary.path().join(if with_context { "managed" } else { "standalone" });
        let mut document = parity_config(&data_dir);
        document.get_mut("context_management").unwrap()["triggers"] = serde_json::json!([]);
        document.get_mut("tool_runtime").unwrap()["workspace_root"] =
            serde_json::json!(temporary.path().to_string_lossy().to_string());
        let (provider, wire) = context_wire::spawn_missing_usage();
        let (engine, task) = start_engine_with_optional_context(provider, document, with_context).await;
        let root = engine.root_scope();
        assert_eq!(root.require_service::<dyn ContextManager>().is_ok(), with_context);
        let mut completed = root.event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All).unwrap();
        let mut responses = root.event_bus()
            .subscribe(&topics::LLM_RESPONSE_COMPLETED, ScopeFilter::All).unwrap();
        let turn = submit_turn(&root, &mut completed, &session, "c23-turn",
            "c23 deterministic prompt", Vec::new()).await;
        assert_eq!(turn.status, TurnCompletionStatus::Completed);
        assert_eq!(turn.final_content.as_deref(), Some(context_wire::ROOT_FIRST_RESPONSE));
        let response = bounded("c23 response", responses.recv()).await.expect("response event");
        assert_eq!(response.payload.usage.measured, TokenMeasurements::default());
        assert_no_pending_event(&mut responses, "response-completed").await;
        let requests = wire.requests();
        let bodies = wire.bodies();
        let paths = wire.paths();
        assert_eq!(requests.len(), 1, "one real provider request");
        assert_eq!(bodies.len(), 1);
        assert_eq!(paths.len(), 1);
        assert_eq!(wire_text(wire_messages(&requests[0]).last().unwrap()), "c23 deterministic prompt");
        if with_context {
            let trace = open_authorized_trace(&root, &session, &agent)
                .await.expect("real manager observed the dispatch");
            assert!(trace.measurements.as_ref().is_none_or(TokenMeasurements::is_empty));
        }
        captured.push((paths, bodies));
        stop_engine(&root, task).await;
    }
    assert_eq!(captured[0], captured[1], "provider path and exact request body must match");
}

/// The actual provider request carries the fixed id-free skill://index hint independent of
/// catalog contents and budgets, while skill://index carries the budgeted catalog evidence and
/// missing provider usage stays unknown, both with and without context management.
#[tokio::test]
async fn skills_usage_wire_is_bounded_deterministic_and_keeps_usage_unknown() {
    use rcode_protocol::{
        keys as protocol_keys, AgentContextState, ContextMode, FileOperation, TurnId, TurnState,
        VirtualFileRegistry, VirtualFileRequest,
    };
    const HINT_MARKER: &str = "Read skill://index to find skills.";
    let temporary = tempfile::tempdir().expect("create skills wire workspace");
    let session = SessionId::new("skills-wire");
    let agent = AgentId::new(format!("{}.agent-0", session.0));
    let variants = [
        (false, 520, "alpha", "Alpha", "猫".repeat(60), "beta", "Beta", "oversized metadata ".repeat(80), "SKILLS_ALPHA_LAZY_BODY", "SKILLS_BETA_LAZY_BODY"),
        (true, 700, "gamma", "Gamma", "different catalog description".to_string(), "zeta", "Zeta", "second oversized metadata ".repeat(80), "SKILLS_GAMMA_LAZY_BODY", "SKILLS_ZETA_LAZY_BODY"),
    ];
    let mut captured = Vec::new();

    for (with_context, budget, first_id, first_name, first_desc, second_id, second_name, second_desc, first_body, second_body) in variants {
        let data_dir = temporary.path().join(if with_context { "managed" } else { "standalone" });
        let mut document = parity_config(&data_dir);
        document.get_mut("context_management").unwrap()["triggers"] = serde_json::json!([]);
        let mut items = serde_json::Map::new();
        items.insert(first_id.to_string(), serde_json::json!({
            "name": first_name,
            "description": first_desc,
            "when_to_use": "Use for Unicode",
            "body": first_body
        }));
        items.insert(second_id.to_string(), serde_json::json!({
            "name": second_name,
            "description": second_desc,
            "body": second_body
        }));
        document.insert("skills".to_string(), serde_json::json!({
            "max_description_chars": budget,
            "items": items
        }));
        let (provider, wire) = context_wire::spawn_missing_usage();
        let (engine, task) = start_engine_with_skills(provider, document, with_context, true).await;
        let root = engine.root_scope();

        let agent_state = AgentContextState {
            session_id: session.clone(),
            agent_id: agent.clone(),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        };
        let turn_state = TurnState {
            session_id: session.clone(),
            agent_id: agent.clone(),
            turn_id: TurnId::new("skills-index-read"),
            iteration: 0,
            provider: context_wire::PROVIDER_ID.to_string(),
            model: context_wire::MODEL.to_string(),
            started_at_ms: 0,
        };
        root.set_local(&protocol_keys::AGENT_CONTEXT, agent_state.clone());
        root.set_local(&protocol_keys::TURN_STATE, turn_state.clone());
        let index_provider = root
            .require_service::<VirtualFileRegistry>()
            .expect("virtual file registry")
            .get("skill")
            .expect("skill virtual file provider")
            .provider()
            .clone();
        let index_text = index_provider
            .read(&root, &VirtualFileRequest {
                agent: agent_state,
                turn: turn_state,
                intent: FileOperation::Read,
                path: "index".to_string(),
                detail_max_chars: None,
            })
            .await
            .expect("read skill://index")
            .expect("skill://index snapshot")
            .text;
        root.remove_local(&protocol_keys::AGENT_CONTEXT).expect("remove agent context local");
        root.remove_local(&protocol_keys::TURN_STATE).expect("remove turn state local");
        assert!(index_text.chars().count() <= budget);
        let index: serde_json::Value = serde_json::from_str(&index_text).expect("index JSON");
        assert!(index["items"].as_array().is_some_and(|items| items.iter().any(|item| item["id"] == first_id)),
            "index carries first catalog item: {index_text}");
        assert!(index["omitted"].as_array().is_some_and(|omitted| omitted.iter().any(|entry| entry["id"] == second_id && entry["reason"] == "budget_exceeded")),
            "index omits oversized item with budget_exceeded: {index_text}");
        assert!(!index_text.contains(first_body) && !index_text.contains(second_body));

        let mut completed = root.event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All).unwrap();
        let mut responses = root.event_bus()
            .subscribe(&topics::LLM_RESPONSE_COMPLETED, ScopeFilter::All).unwrap();
        let turn = submit_turn(&root, &mut completed, &session, "skills-turn",
            "skills deterministic prompt", Vec::new()).await;
        assert_eq!(turn.status, TurnCompletionStatus::Completed);
        let response = bounded("skills response", responses.recv()).await.expect("response event");
        assert_eq!(response.payload.usage.measured, TokenMeasurements::default());
        assert_no_pending_event(&mut responses, "skills response-completed").await;
        let requests = wire.requests();
        assert_eq!(requests.len(), 1);
        let system = wire_messages(&requests[0]).iter()
            .filter(|message| message["role"] == "system")
            .map(wire_text).collect::<Vec<_>>()
            .join("\n");
        let start = system.find(HINT_MARKER).expect("skill usage hint on provider wire");
        let rest = &system[start..];
        let end = rest.find('\n').unwrap_or(rest.len());
        let usage = &rest[..end];
        for expected in [
            "skill://index",
            "skill://skills/<id>/SKILL.md",
            "skill://skills/<id>/files/<rel>",
            "truncated",
            "do not activate skills or grant permissions",
        ] {
            assert!(usage.contains(expected), "hint must contain {expected}: {usage}");
        }
        for forbidden in [
            first_id, first_name, second_id, second_name, "猫", "oversized metadata",
            "Omitted", "BudgetExceeded", "budget_exceeded", "SKILLS_",
        ] {
            assert!(!usage.contains(forbidden), "hint must not contain {forbidden}: {usage}");
        }
        assert!(!system.contains(first_body));
        assert!(!system.contains(second_body));
        if with_context {
            let trace = open_authorized_trace(&root, &session, &agent)
                .await.expect("real manager observed the dispatch");
            assert!(trace.measurements.as_ref().is_none_or(TokenMeasurements::is_empty));
        }
        captured.push(usage.to_owned());
        stop_engine(&root, task).await;
    }
    assert_eq!(captured[0], captured[1], "fixed skill usage hint must be byte-identical across differing catalogs and budgets");
}

fn copy_test_directory(source: &std::path::Path, destination: &std::path::Path) {
    std::fs::create_dir_all(destination).expect("create snapshot directory");
    for entry in std::fs::read_dir(source).expect("read snapshot directory") {
        let entry = entry.expect("read snapshot entry");
        let target = destination.join(entry.file_name());
        if entry.file_type().expect("snapshot entry type").is_dir() {
            copy_test_directory(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy snapshot file");
        }
    }
}

fn parity_config(data_dir: &std::path::Path) -> rcode_core::ConfigDocument {
    let mut document = config(data_dir);
    document.get_mut("agent_runtime").expect("agent runtime config")["time_context"] =
        serde_json::json!("off");
    document
}

// The continuation's input and reply have fresh identities and timestamps in each run.
fn parity_message(value: &mut serde_json::Value) {
    let message = value.as_object_mut().expect("serialized message");
    if let Some(id) = message.get("id") {
        assert!(id.as_str().is_some_and(|value| !value.is_empty()), "message ID must be nonempty");
    }
    message.remove("id");
    message.remove("timestamp_ms");
    if let Some(anchor) = message.get_mut("extra")
        .and_then(|extra| extra.get_mut(rcode_protocol::TURN_DISPLAY_ANCHOR_KEY))
        .and_then(serde_json::Value::as_object_mut)
    {
        let record = anchor.get("record_id").and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty()).expect("nonempty root record ID");
        assert_eq!(anchor.get("root_record_id").and_then(serde_json::Value::as_str), Some(record));
        anchor.remove("record_id");
        anchor.remove("root_record_id");
    }
}

async fn assert_no_pending_event<T: Send + Sync + 'static>(
    receiver: &mut rcode_core::EventReceiver<T>,
    label: &str,
) {
    let mut next = std::pin::pin!(receiver.recv());
    let pending = std::future::poll_fn(|cx| {
        std::task::Poll::Ready(matches!(next.as_mut().poll(cx), std::task::Poll::Pending))
    }).await;
    assert!(pending, "unexpected additional or closed {label} event");
}

fn assert_compact_feedback(
    messages: &mut rcode_core::EventReceiver<rcode_protocol::OperationMessage>,
    activities: &mut rcode_core::EventReceiver<rcode_protocol::ActivityCompletedEvent>,
    operation_id: &rcode_protocol::OperationId,
    source: rcode_protocol::OperationSource,
    session_id: &SessionId,
    expected: &str,
) {
    let messages = messages.drain_observer_snapshot().expect("operation message snapshot");
    let activities = activities.drain_observer_snapshot().expect("activity snapshot");
    assert_eq!(messages.len(), 1, "exactly one operation message");
    assert_eq!(activities.len(), 1, "exactly one activity completion");
    let message = &messages[0].payload;
    assert_eq!(message.operation_id.as_ref(), Some(operation_id));
    assert_eq!(message.kind, rcode_protocol::operation_message_kinds::CONTEXT_COMPACT);
    assert_eq!(message.source, source);
    assert_eq!(message.status, rcode_protocol::ActivityStatus::Succeeded);
    assert_eq!(message.content, expected);
    let activity = &activities[0].payload;
    assert_eq!(&activity.operation_id, operation_id);
    assert_eq!(activity.kind, "context.compact");
    assert_eq!(activity.status, rcode_protocol::ActivityStatus::Succeeded);
    assert_eq!(activity.session_id.as_ref(), Some(session_id));
}

async fn parity_continuation(root: &Scope, session: &SessionId) -> serde_json::Value {
    let before = Arc::new(std::sync::Mutex::new(Vec::new()));
    let after = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = Arc::clone(&before);
    root.hooks().register(&rcode_protocol::hooks::LLM_BEFORE_REQUEST, 0, move |_, payload| {
        let mut request = serde_json::to_value(&payload.request).expect("serialize hook request");
        parity_message(request["messages"].as_array_mut().expect("hook messages")
            .last_mut().expect("continuation input"));
        captured.lock().unwrap().push(request);
        Box::pin(async { Ok(HookOutcome::Continue) })
    }).expect("register request hook");
    let captured = Arc::clone(&after);
    root.hooks().register(&rcode_protocol::hooks::LLM_AFTER_RESPONSE, 0, move |_, payload| {
        let mut response = serde_json::to_value(&payload.response).expect("serialize hook response");
        parity_message(&mut response["message"]);
        response.as_object_mut().unwrap().remove("request_output_duration_ns");
        captured.lock().unwrap().push(response);
        Box::pin(async { Ok(HookOutcome::Continue) })
    }).expect("register response hook");
    let mut started = root.event_bus().subscribe(&topics::SESSION_TURN_STARTED, ScopeFilter::All).unwrap();
    let mut sent = root.event_bus().subscribe(&topics::LLM_REQUEST_SENT, ScopeFilter::All).unwrap();
    let mut responses = root.event_bus().subscribe(&topics::LLM_RESPONSE_COMPLETED, ScopeFilter::All).unwrap();
    let mut completed = root.event_bus().subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All).unwrap();
    let turn = submit_turn(root, &mut completed, session, "parity-turn", "parity continuation", Vec::new()).await;
    assert_eq!(turn.status, TurnCompletionStatus::Completed);
    let started_event = bounded("turn started", started.recv()).await.expect("started event");
    let sent_event = bounded("request sent", sent.recv()).await.expect("request event");
    let response = bounded("response completed", responses.recv()).await.expect("response event");
    assert_no_pending_event(&mut started, "turn-started").await;
    assert_no_pending_event(&mut sent, "request-sent").await;
    assert_no_pending_event(&mut responses, "response-completed").await;
    assert_no_pending_event(&mut completed, "turn-completed").await;
    let message = &response.payload.message;
    let proof: rcode_protocol::AcceptedReplyProof = serde_json::from_value(
        message.extra.get(rcode_protocol::ACCEPTED_REPLY_KEY)
            .expect("response has accepted reply proof").clone()
    ).expect("decode accepted reply proof");
    assert!(proof.is_valid_for_message(message));
    assert_eq!(&proof.session_id, session);
    assert_eq!(proof.agent_id, turn.agent_id);
    let store = root.require_service::<dyn SessionStore>().expect("session store");
    let lease = bounded("lease continuation history", store.lease_session(session))
        .await.expect("lease continuation history");
    let history = lease.load_messages(&turn.agent_id).await.expect("load continuation history");
    let input = &history[history.len() - 2];
    let reply = history.last().expect("persisted response");
    assert_eq!(input.id.as_ref(), Some(&proof.input_id));
    assert_eq!(reply.id.as_ref(), Some(&proof.reply_id));
    assert_eq!(reply, message);
    lease.release().await.expect("release continuation history");
    let mut response_event = serde_json::to_value(response.payload.as_ref()).unwrap();
    parity_message(&mut response_event["message"]);
    let proof = response_event["message"]["extra"][rcode_protocol::ACCEPTED_REPLY_KEY]
        .as_object_mut().expect("serialized accepted reply proof");
    proof.remove("input_id");
    proof.remove("reply_id");
    response_event.as_object_mut().unwrap().remove("llm_call_id");
    let mut turn_event = serde_json::to_value(&turn).unwrap();
    // Turn metrics include elapsed durations and execution-generated identities.
    turn_event.as_object_mut().unwrap().remove("turn_metrics");
    turn_event.as_object_mut().unwrap().remove("operation_id");
    let mut started_event = serde_json::to_value(started_event.payload.as_ref()).unwrap();
    started_event.as_object_mut().unwrap().remove("operation_id");
    let trace = open_authorized_trace(root, session, &turn.agent_id).await.expect("continuation trace");
    assert_eq!(trace.measurements.as_ref().map(|usage| (usage.input_tokens, usage.output_tokens)),
        Some((Some(31), Some(9))));
    let before = before.lock().unwrap().clone();
    let after = after.lock().unwrap().clone();
    assert_eq!(before.len(), 1, "one request hook invocation");
    assert_eq!(after.len(), 1, "one response hook invocation");
    serde_json::json!({
        "before": before,
        "after": after,
        "started": started_event,
        "sent": sent_event.payload.as_ref(),
        "response": response_event,
        "turn": turn_event,
        "usage": trace.measurements.as_ref(),
    })
}

/// `CTX-API-03`, `CTX-API-05`, `PROTO-API-14`, `STR-API-01`: a settled tool
/// group is pruned and restored through the real command and durable context manager.
#[tokio::test]
async fn manual_prune_restore_settled_tool_group_survives_jsonl_reopen() {
    let temporary = tempfile::tempdir().expect("create isolated data directory");
    let data_dir = temporary.path();
    std::fs::write(data_dir.join(context_wire::TOOL_READ_PATH), TINY_PNG_BYTES)
        .expect("write read-tool input");
    let session_id = SessionId::new("manual-prune-restore-wire");
    let agent_id = AgentId::new(format!("{}.agent-0", session_id.0));
    let (provider, wire) = context_wire::spawn_independent();
    let (engine, task) = start_engine_with_config(provider.clone(), parity_config(data_dir)).await;
    let root = engine.root_scope();
    let mut completed = root.event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("subscribe to turn completions");
    for (id, input) in [("tool-turn", TOOL_READ_INPUT), ("recent-turn", "recent user turn")] {
        let turn = submit_turn(&root, &mut completed, &session_id, id, input, Vec::new()).await;
        assert_eq!(turn.status, TurnCompletionStatus::Completed);
    }
    let trace = open_authorized_trace(&root, &session_id, &agent_id)
        .await.expect("recent dispatch trace");
    assert_eq!(trace.measurements.as_ref().map(|usage| (usage.input_tokens, usage.output_tokens)),
        Some((Some(23), Some(7))));
    let reference = trace.decisions.iter()
        .find(|decision| decision.refs.len() == 2)
        .expect("settled tool call and result have scoped references").refs[0].clone();
    assert!(!reference.is_empty());
    let store = root.require_service::<dyn SessionStore>().expect("session store");
    let lease = store.lease_session(&session_id).await.expect("lease session");
    let canonical = lease.load_messages(&agent_id).await.expect("load canonical history");
    let metadata = lease.route_metadata().await.expect("load session metadata");
    let request = projection_request(&canonical, &model_target());
    let manager = root.require_service::<dyn ContextManager>().expect("context manager");
    let execution = SavedContextExecution::new(&root, &lease, &agent_id);
    let baseline = manager.before_dispatch(&execution, &request, &model_target(), None)
        .await.expect("baseline projection");
    assert_eq!(baseline.messages, canonical);
    lease.release().await.expect("release session");
    stop_engine(&root, task).await;
    let snapshot = tempfile::tempdir().expect("create baseline snapshot");
    copy_test_directory(data_dir, snapshot.path());
    let mut baseline_config = parity_config(data_dir);
    baseline_config.insert("session_store".to_string(), serde_json::json!({
        "backend": "jsonl", "fsync_on_append": true,
        "data_dir": snapshot.path().to_string_lossy()
    }));
    let (baseline_engine, baseline_task) = start_engine_with_config(provider.clone(), baseline_config).await;
    let baseline_root = baseline_engine.root_scope();
    let baseline_controller = baseline_root.require_service::<dyn SessionController>().expect("baseline controller");
    let baseline_issuer = baseline_root.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    baseline_controller.attach_session(
        OperationContext::new(baseline_issuer.issue().expect("baseline attach id")), &session_id
    ).await.expect("attach baseline snapshot");
    let baseline_store = baseline_root.require_service::<dyn SessionStore>().expect("baseline store");
    let baseline_lease = baseline_store.lease_session(&session_id).await.expect("lease baseline snapshot");
    assert_eq!(baseline_lease.load_messages(&agent_id).await.expect("baseline canonical"), canonical);
    baseline_lease.release().await.expect("release baseline snapshot");
    let baseline_observation = parity_continuation(&baseline_root, &session_id).await;
    stop_engine(&baseline_root, baseline_task).await;

    let (engine, task) = start_engine_with_config(provider.clone(), parity_config(data_dir)).await;
    let root = engine.root_scope();
    let controller = root.require_service::<dyn SessionController>().expect("session controller");
    let issuer = root.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    controller.attach_session(OperationContext::new(issuer.issue().expect("attach id")), &session_id)
        .await.expect("attach original session");
    let store = root.require_service::<dyn SessionStore>().expect("session store");
    let manager = root.require_service::<dyn ContextManager>().expect("context manager");
    assert_eq!(wire.requests().len(), 4, "only the baseline continuation dispatched");

    let commands = root.require_service::<CommandRegistry>().expect("command registry");
    let issuer = root.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    let command_context = CommandContext { session_id: Some(session_id.clone()), extra: Default::default() };
    let mut messages = root.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
    let mut activities = root.event_bus().subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
    let prepared = commands.prepare(&format!("/compact prune {reference}")).expect("prepare prune");
    assert_eq!(prepared.feedback(), rcode_protocol::CommandFeedback::OperationMessage);
    let prune_id = issuer.issue().expect("prune operation id");
    let prune_source = rcode_protocol::OperationSource::cli(true);
    let output = commands.execute(&root, Some(OperationContext::new(prune_id.clone()).with_source(prune_source)),
        &command_context, prepared).await.expect("prune settled group");
    assert_eq!(output.content, "Pruned selected context history");
    assert_compact_feedback(&mut messages, &mut activities, &prune_id, prune_source, &session_id, "Pruned selected context history");

    let lease = store.lease_session(&session_id).await.expect("lease after prune");
    let saved = lease.load_agent_blob(&agent_id, CONTEXT_NAMESPACE).await
        .expect("load context blob").expect("prune persisted context");
    let execution = SavedContextExecution::new(&root, &lease, &agent_id);
    let pruned = manager.before_dispatch(&execution, &request, &model_target(), None)
        .await.expect("project pruned history");
    assert!(pruned.messages.iter().any(|message| message.content.contains("[context_management:prune omitted;")));
    assert!(!pruned.messages.iter().any(|message| message.tool_call_id.as_deref() == Some(context_wire::TOOL_READ_CALL_ID)));
    assert!(!pruned.messages.iter().any(|message| message.tool_calls.iter().any(|call| call.id == context_wire::TOOL_READ_CALL_ID)));
    assert!(pruned.messages.iter().any(|message| message.content == "recent user turn"));
    assert_eq!(lease.load_messages(&agent_id).await.expect("history after prune"), canonical);
    assert_eq!(lease.route_metadata().await.expect("metadata after prune"), metadata);
    lease.release().await.expect("release after prune");
    stop_engine(&root, task).await;

    let (reopened, task) = start_engine_with_config(provider, parity_config(data_dir)).await;
    let root = reopened.root_scope();
    let controller = root.require_service::<dyn SessionController>().expect("session controller");
    let issuer = root.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    controller.attach_session(OperationContext::new(issuer.issue().expect("attach operation id")), &session_id)
        .await.expect("attach reopened session");
    let store = root.require_service::<dyn SessionStore>().expect("reopened session store");
    let lease = store.lease_session(&session_id).await.expect("lease reopened session");
    assert_eq!(lease.load_agent_blob(&agent_id, CONTEXT_NAMESPACE).await.expect("load reopened blob"), Some(saved));
    let manager = root.require_service::<dyn ContextManager>().expect("reopened context manager");
    let execution = SavedContextExecution::new(&root, &lease, &agent_id);
    assert_eq!(manager.before_dispatch(&execution, &request, &model_target(), None)
        .await.expect("project reopened history"), pruned);
    assert_eq!(lease.load_messages(&agent_id).await.expect("reopened history"), canonical);
    assert_eq!(lease.route_metadata().await.expect("reopened metadata"), metadata);
    lease.release().await.expect("release reopened session");

    let commands = root.require_service::<CommandRegistry>().expect("reopened command registry");
    let mut messages = root.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
    let mut activities = root.event_bus().subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
    let prepared = commands.prepare(&format!("/compact restore {reference}")).expect("prepare restore");
    assert_eq!(prepared.feedback(), rcode_protocol::CommandFeedback::OperationMessage);
    let restore_id = issuer.issue().expect("restore operation id");
    let restore_source = rcode_protocol::OperationSource::cli(true);
    let output = commands.execute(&root, Some(OperationContext::new(restore_id.clone()).with_source(restore_source)),
        &command_context, prepared).await.expect("restore settled group");
    assert_eq!(output.content, "Restored compacted context");
    assert_compact_feedback(&mut messages, &mut activities, &restore_id, restore_source, &session_id, "Restored compacted context");
    let lease = store.lease_session(&session_id).await.expect("lease after restore");
    let execution = SavedContextExecution::new(&root, &lease, &agent_id);
    assert_eq!(manager.before_dispatch(&execution, &request, &model_target(), None)
        .await.expect("project restored history"), baseline);
    assert_eq!(lease.load_messages(&agent_id).await.expect("history after restore"), canonical);
    assert_eq!(lease.route_metadata().await.expect("metadata after restore"), metadata);
    lease.release().await.expect("release after restore");
    let restored_observation = parity_continuation(&root, &session_id).await;
    for field in ["before", "after", "started", "sent", "response", "turn", "usage"] {
        assert_eq!(restored_observation[field], baseline_observation[field], "parity field: {field}");
    }
    let requests = wire.requests();
    assert_eq!(requests.len(), 5, "manual operations and reopen do not dispatch");
    assert_eq!(requests[4], requests[3], "restored provider request differs");
    stop_engine(&root, task).await;
}

