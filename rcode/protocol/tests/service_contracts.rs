//! Service-trait contract tests for `PROTO-API-04..07`: every shared service contract must remain
//! dyn-compatible, implementable by official/user extensions, and driven with a caller-owned
//! `&Scope`.
//!
//! CTR-INV-07: mocks are per-test in-memory values; no I/O, no runtime, no shared globals.

use async_trait::async_trait;
use futures_core::Stream;
use rcode_core::{CoreError, CoreResult, EventBus, Scope, ScopeFilter, ScopeId};
use rcode_protocol::*;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

/// Minimal waker so mock futures/streams can be driven without pulling in an async runtime.
struct NoopWake;

impl Wake for NoopWake {
    fn wake(self: Arc<Self>) {}
}

/// Polls a mock future that must complete immediately.
fn poll_ready<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(NoopWake));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    match Future::poll(future.as_mut(), &mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("mock operation must complete on the first poll"),
    }
}

fn new_scope() -> Scope {
    Scope::new_root(Map::new())
}

/// Explicit dummy policy for direct `Tool::execute` mocks; the executor supplies the real captured
/// snapshot in production, so tests only need a valid value here.
fn workspace_policy() -> WorkspacePolicy {
    WorkspacePolicy {
        ancestor_roots: Vec::new().into(),
        workspace_root: std::path::PathBuf::from("."),
        default_timeout_ms: 30_000,
        max_output_bytes: 65_536,
        allowed_commands: Vec::new(),
    }
}

fn tool_call(id: &str, name: &str) -> ToolCallRequest {
    ToolCallRequest {
        id: id.to_string(),
        name: name.to_string(),
        arguments: Map::new(),
    }
}

fn meta(session_id: &SessionId) -> SessionMeta {
    SessionMeta {
        session_id: session_id.clone(),
        title: Some("contracts".to_string()),
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: Map::new(),
    }
}

fn spec(task: &str) -> SubagentSpec {
    SubagentSpec {
        name: None,
        task: task.to_string(),
        resume_agent_id: None,
        context_mode: ContextMode::Isolated,
        role: None,
        system_prompt_override: None,
        provider_override: None,
        model_override: None,
        allowed_tools: None,
        thinking_level: None,
        max_iterations: None,
        timeout_ms: None,
        extra: Map::new(),
    }
}

// --- PROTO-API-04: Tool ---

struct CountingTool;

#[async_trait]
impl Tool for CountingTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "count".to_string(),
            description: "Counts arguments".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        args: Map<String, Value>,
    ) -> CoreResult<String> {
        Ok(args.len().to_string())
    }
}

#[test]
fn tool_executes_under_the_caller_scope() {
    let scope = new_scope();
    let tool: Arc<dyn Tool> = Arc::new(CountingTool);

    let mut args = Map::new();
    args.insert("first".to_string(), Value::from(1));
    args.insert("second".to_string(), Value::from("two"));

    assert_eq!(tool.definition().name, "count");
    assert_eq!(
        poll_ready(tool.execute(&scope, &workspace_policy(), args)).expect("tool succeeds"),
        "2"
    );
}

// --- PROTO-API-04: ToolExecutor ---

struct ScopeCheckingExecutor {
    expected_scope: ScopeId,
}

#[async_trait]
impl ToolExecutor for ScopeCheckingExecutor {
    async fn execute_batch(
        &self,
        scope: &Scope,
        batch_id: String,
        calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        let same_scope = scope.id() == self.expected_scope;
        Ok(calls
            .into_iter()
            .enumerate()
            .map(|(index, call)| ToolCallResult {
                call_id: call.id,
                name: call.name,
                output: format!("{batch_id}#{index}:same_scope={same_scope}"),
                is_error: false,
                truncated: false,
            })
            .collect())
    }
}

#[test]
fn tool_executor_receives_the_callers_scope_and_preserves_order() {
    let scope = new_scope();
    let executor: Arc<dyn ToolExecutor> = Arc::new(ScopeCheckingExecutor {
        expected_scope: scope.id(),
    });

    let results = poll_ready(executor.execute_batch(
        &scope,
        "batch-7".to_string(),
        vec![tool_call("call-a", "read_file"), tool_call("call-b", "write_file")],
    ))
    .expect("batch execution succeeds");

    assert_eq!(results.len(), 2, "one result per requested call");
    assert_eq!(results[0].call_id, "call-a");
    assert_eq!(results[1].call_id, "call-b");
    assert_eq!(results[0].output, "batch-7#0:same_scope=true");
    assert_eq!(results[1].output, "batch-7#1:same_scope=true");
}

// --- PROTO-API-05: LlmProvider ---

struct VecStream {
    items: std::vec::IntoIter<CoreResult<LlmStreamEvent>>,
}

impl Stream for VecStream {
    type Item = CoreResult<LlmStreamEvent>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.get_mut().items.next())
    }
}

struct StubProvider;

#[async_trait]
impl LlmProvider for StubProvider {
    fn id(&self) -> &str {
        "stub"
    }

    async fn complete(&self, _scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse> {
        Ok(LlmResponse {
            message: DialogMessage::assistant(
                format!("{}:{}", req.provider, req.model),
                Vec::new(),
                5,
            ),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage {
                input_tokens: 4,
                output_tokens: 2,
                measured: TokenMeasurements::default(),
            },
            request_output_duration_ns: None,
            extra: Map::new(),
        })
    }

    async fn stream(&self, _scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream> {
        let completed = LlmResponse {
            message: DialogMessage::assistant(req.model.clone(), Vec::new(), 1),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
            request_output_duration_ns: None,
            extra: Map::new(),
        };
        let events = vec![
            Ok(LlmStreamEvent::TextDelta("hel".to_string())),
            Ok(LlmStreamEvent::ThinkingDelta("weigh".to_string())),
            Ok(LlmStreamEvent::TextDelta("lo".to_string())),
            Ok(LlmStreamEvent::ThinkingDelta("ing".to_string())),
            Ok(LlmStreamEvent::Completed(completed)),
        ];
        Ok(Box::pin(VecStream {
            items: events.into_iter(),
        }))
    }
}

fn llm_request() -> LlmRequest {
    LlmRequest {
        provider: "stub".to_string(),
        model: "stub-1".to_string(),
        system_prompt: None,
        messages: Vec::new(),
        tools: Vec::new(),
        temperature: None,
        max_tokens: Some(64),
        timeout_ms: Some(1_000),
        max_retries: Some(0),
        thinking_level: None,
        extra: Map::new(),
    }
}

#[test]
fn llm_provider_complete_returns_an_assembled_response() {
    let scope = new_scope();
    let provider: Arc<dyn LlmProvider> = Arc::new(StubProvider);
    let response = poll_ready(provider.complete(&scope, &llm_request())).expect("complete succeeds");

    assert_eq!(provider.id(), "stub");
    assert_eq!(response.message.content, "stub:stub-1");
    assert_eq!(response.finish_reason, FinishReason::Stop);
    assert_eq!(
        response.usage,
        TokenUsage {
            input_tokens: 4,
            output_tokens: 2,
            measured: TokenMeasurements::default(),
        }
    );
}

#[test]
fn llm_provider_stream_yields_answer_and_thinking_deltas_then_completion() {
    let scope = new_scope();
    let provider: Arc<dyn LlmProvider> = Arc::new(StubProvider);
    let mut stream =
        poll_ready(provider.stream(&scope, &llm_request())).expect("stream opens");

    let waker = Waker::from(Arc::new(NoopWake));
    let mut context = Context::from_waker(&waker);
    let mut answer = String::new();
    let mut thinking = String::new();

    loop {
        match stream.as_mut().poll_next(&mut context) {
            Poll::Ready(Some(Ok(LlmStreamEvent::TextDelta(delta)))) => answer.push_str(&delta),
            Poll::Ready(Some(Ok(LlmStreamEvent::ThinkingDelta(delta)))) => {
                thinking.push_str(&delta)
            }
            Poll::Ready(Some(Ok(LlmStreamEvent::Completed(response)))) => {
                assert_eq!(response.message.content, "stub-1");
                break;
            }
            other => panic!("unexpected stream item: {other:?}"),
        }
    }

    assert_eq!(answer, "hello");
    assert_eq!(thinking, "weighing");
}

// --- PROTO-API-06: SessionStore ---

fn store_error(message: impl Into<String>) -> CoreError {
    CoreError::External { extension: "protocol-test".to_string(), message: message.into() }
}

type MessageMap = BTreeMap<(String, String), Vec<DialogMessage>>;

#[derive(Default)]
struct MemoryStore {
    sessions: Arc<Mutex<BTreeMap<String, SessionMeta>>>,
    messages: Arc<Mutex<MessageMap>>,
}

impl MemoryStore {
    fn has_session(&self, session_id: &SessionId) -> bool {
        self.sessions.lock().expect("session lock").contains_key(&session_id.0)
    }
}

struct MemoryLease {
    session_id: SessionId,
    messages: Arc<Mutex<MessageMap>>,
    released: AtomicBool,
}

impl MemoryLease {
    fn ensure_open(&self) -> CoreResult<()> {
        if self.released.load(Ordering::SeqCst) {
            return Err(store_error("session lease already released"));
        }
        Ok(())
    }

    fn agent_messages(&self, agent_id: &AgentId) -> Vec<DialogMessage> {
        self.messages
            .lock()
            .expect("message lock")
            .get(&(self.session_id.0.clone(), agent_id.0.clone()))
            .cloned()
            .unwrap_or_default()
    }
}

#[async_trait]
impl SessionStore for MemoryStore {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        let mut sessions = self.sessions.lock().expect("session lock");
        if sessions.contains_key(&meta.session_id.0) {
            return Err(store_error(format!("session {} already exists", meta.session_id.0)));
        }
        sessions.insert(meta.session_id.0.clone(), meta);
        Ok(())
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(self.sessions.lock().expect("session lock").values().cloned().collect())
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.sessions
            .lock()
            .expect("session lock")
            .get(&session_id.0)
            .cloned()
            .ok_or_else(|| store_error(format!("unknown session {}", session_id.0)))
    }

    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<()> {
        self.sessions.lock().expect("session lock").remove(&session_id.0);
        self.messages
            .lock()
            .expect("message lock")
            .retain(|(session, _), _| session != &session_id.0);
        Ok(())
    }

    async fn lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        if !self.has_session(session_id) {
            return Err(store_error(format!("unknown session {}", session_id.0)));
        }
        Ok(Arc::new(MemoryLease {
            session_id: session_id.clone(),
            messages: Arc::clone(&self.messages),
            released: AtomicBool::new(false),
        }))
    }
}

#[async_trait]
impl SessionLease for MemoryLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn append_message(&self, agent_id: &AgentId, message: DialogMessage) -> CoreResult<()> {
        self.ensure_open()?;
        self.messages
            .lock()
            .expect("message lock")
            .entry((self.session_id.0.clone(), agent_id.0.clone()))
            .or_default()
            .push(message);
        Ok(())
    }

    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        self.ensure_open()?;
        Ok(self.agent_messages(agent_id))
    }

    async fn fork_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()> {
        self.ensure_open()?;
        let snapshot = self.agent_messages(source_agent);
        self.messages
            .lock()
            .expect("message lock")
            .insert((self.session_id.0.clone(), target_agent.0.clone()), snapshot);
        Ok(())
    }

    async fn release(&self) -> CoreResult<()> {
        self.released.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn session_store_leases_and_forks_point_in_time_snapshots() {
    let store: Arc<dyn SessionStore> = Arc::new(MemoryStore::default());
    let session_id = SessionId::new("session-1");
    let root = AgentId::new("agent-root");
    let child = AgentId::new("agent-child");

    poll_ready(store.create_session(meta(&session_id))).expect("create session");
    assert_eq!(
        poll_ready(store.load_session(&session_id)).expect("load session").session_id,
        session_id
    );
    assert_eq!(poll_ready(store.list_sessions()).expect("list sessions").len(), 1);

    let lease = poll_ready(store.lease_session(&session_id)).expect("lease session");
    assert_eq!(lease.session_id(), &session_id);

    poll_ready(lease.append_message(&root, DialogMessage::user("hi", 1)))
        .expect("append user message");
    poll_ready(lease.append_message(
        &root,
        DialogMessage::assistant("hello", Vec::new(), 2),
    ))
    .expect("append assistant message");

    poll_ready(lease.fork_messages(&root, &child)).expect("fork snapshot");
    let forked = poll_ready(lease.load_messages(&child)).expect("load forked");
    assert_eq!(forked.len(), 2, "fork copies the point-in-time snapshot");
    assert_eq!(forked[0].content, "hi");
    assert_eq!(forked[1].content, "hello");

    poll_ready(lease.append_message(&root, DialogMessage::user("later", 3)))
        .expect("append after fork");
    assert_eq!(
        poll_ready(lease.load_messages(&child)).expect("load forked").len(),
        2,
        "later parent writes must not leak into the fork"
    );

    let missing_source = AgentId::new("agent-missing");
    let empty_target = AgentId::new("agent-empty");
    poll_ready(lease.fork_messages(&missing_source, &empty_target))
        .expect("fork from missing source");
    assert!(
        poll_ready(lease.load_messages(&empty_target)).expect("load empty target").is_empty(),
        "a missing source agent yields an empty target snapshot"
    );

    poll_ready(lease.release()).expect("release lease");
    poll_ready(lease.release()).expect("release is idempotent");
    assert!(
        matches!(
            poll_ready(lease.load_messages(&root)),
            Err(CoreError::External { .. })
        ),
        "operations through a released lease fail with the store identity error"
    );

    let missing = SessionId::new("session-missing");
    assert!(matches!(
        poll_ready(store.load_session(&missing)),
        Err(CoreError::External { .. })
    ));
    assert!(matches!(
        poll_ready(store.lease_session(&missing)),
        Err(CoreError::External { .. })
    ));

    poll_ready(store.delete_session(&session_id)).expect("delete session");
    assert!(poll_ready(store.list_sessions()).expect("list sessions").is_empty());
    assert!(
        poll_ready(store.load_session(&session_id)).is_err(),
        "deleted sessions are no longer loadable"
    );
}

#[test]
fn session_lease_child_conversation_methods_default_to_unsupported() {
    let store: Arc<dyn SessionStore> = Arc::new(MemoryStore::default());
    let session_id = SessionId::new("session-1");
    poll_ready(store.create_session(meta(&session_id))).expect("create session");
    let lease = poll_ready(store.lease_session(&session_id)).expect("lease session");
    let child = ChildConversation {
        child_agent_id: AgentId::new("agent-child"),
        parent_agent_id: AgentId::new("agent-parent"),
        role: Some("writer".to_string()),
        context_mode: ContextMode::ForkedSnapshot,
    };

    assert!(
        !poll_ready(lease.register_child_conversation(&child))
            .expect("default child registration result"),
        "the default method reports unsupported registration"
    );
    assert_eq!(
        poll_ready(lease.load_child_conversation(&child.child_agent_id))
            .expect("default child registration lookup"),
        None,
        "the default method reports no supported or registered child"
    );
    poll_ready(lease.release()).expect("release lease");
}

#[test]
fn session_store_metadata_update_is_unsupported_by_default() {
    let store: Arc<dyn SessionStore> = Arc::new(MemoryStore::default());
    let session_id = SessionId::new("session-1");
    let error = poll_ready(store.update_session_metadata(&session_id, BTreeMap::new()))
        .expect_err("default session-store metadata update is unsupported");

    assert!(matches!(
        error,
        CoreError::External { extension, message }
            if extension == "rcode-protocol"
                && message == "update_session_metadata is not supported by this session store"
    ));
}

// --- PROTO-API-06: SessionController ---

#[derive(Default)]
struct RecordingController {
    created: Mutex<u32>,
    attached: Mutex<Vec<String>>,
    closed: Mutex<Vec<(String, String)>>,
    cancelled: Mutex<Vec<(String, Option<String>)>>,
}

#[async_trait]
impl SessionController for RecordingController {
    async fn create_session(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        *self.created.lock().expect("created lock") += 1;
        Ok(SessionMeta {
            session_id: SessionId::new("session-created"),
            title,
            created_at_ms: 1,
            tags,
            metadata,
            extra: Map::new(),
        })
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(Vec::new())
    }

    async fn attach_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.attached
            .lock()
            .expect("attached lock")
            .push(session_id.0.clone());
        Ok(meta(session_id))
    }

    async fn close_session(&self, session_id: &SessionId, reason: String) -> CoreResult<()> {
        self.closed
            .lock()
            .expect("closed lock")
            .push((session_id.0.clone(), reason));
        Ok(())
    }

    async fn cancel_turn(
        &self,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> CoreResult<bool> {
        self.cancelled
            .lock()
            .expect("cancel lock")
            .push((session_id.0.clone(), turn_id.map(|turn| turn.0.clone())));
        Ok(true)
    }
}

#[test]
fn session_controller_creates_closes_and_cancels_turns() {
    let recording = Arc::new(RecordingController::default());
    let controller: Arc<dyn SessionController> = recording.clone();

    let mut metadata = BTreeMap::new();
    metadata.insert("origin".to_string(), "unit-test".to_string());
    let created = poll_ready(controller.create_session(
        Some("demo".to_string()),
        vec!["tag".to_string()],
        metadata,
    ))
    .expect("create session");
    assert_eq!(created.session_id, SessionId::new("session-created"));
    assert_eq!(created.title.as_deref(), Some("demo"));
    assert_eq!(*recording.created.lock().expect("created lock"), 1);
    assert!(poll_ready(controller.list_active_sessions()).expect("list").is_empty());

    poll_ready(controller.close_session(&created.session_id, "done".to_string()))
        .expect("close session");
    assert_eq!(
        recording.closed.lock().expect("closed lock").as_slice(),
        &[("session-created".to_string(), "done".to_string())]
    );

    let turn_id = TurnId::new("turn-1");
    assert!(
        poll_ready(controller.cancel_turn(&created.session_id, Some(&turn_id)))
            .expect("cancel specific turn")
    );
    assert!(
        poll_ready(controller.cancel_turn(&created.session_id, None)).expect("cancel active turn")
    );
    assert_eq!(
        recording.cancelled.lock().expect("cancel lock").as_slice(),
        &[
            ("session-created".to_string(), Some("turn-1".to_string())),
            ("session-created".to_string(), None)
        ]
    );
    assert!(
        poll_ready(controller.load_session_messages(&created.session_id))
            .expect("default load_session_messages")
            .is_empty()
    );
}

#[test]
fn session_controller_attaches_stored_sessions_without_creating() {
    let recording = Arc::new(RecordingController::default());
    let controller: Arc<dyn SessionController> = recording.clone();
    let stored = SessionId::new("session-stored");

    let attached = poll_ready(controller.attach_session(&stored)).expect("attach stored session");
    assert_eq!(attached.session_id, stored);
    assert_eq!(
        recording.attached.lock().expect("attached lock").as_slice(),
        &["session-stored".to_string()]
    );
    assert_eq!(
        *recording.created.lock().expect("created lock"),
        0,
        "attach must not create a new session"
    );
}


#[test]
fn session_controller_stored_listing_and_live_status_are_unsupported_by_default() {
    let controller: Arc<dyn SessionController> = Arc::new(RecordingController::default());
    assert!(
        poll_ready(controller.list_active_sessions())
            .expect("empty active-session listing")
            .is_empty(),
        "an empty active listing does not mean stored-session discovery is supported"
    );

    let stored_error = poll_ready(controller.list_stored_sessions())
        .expect_err("default stored-session listing is unsupported");
    assert!(matches!(
        stored_error,
        CoreError::External { extension, message }
            if extension == "session_controller"
                && message == "list_stored_sessions is unsupported"
    ));

    let session_id = SessionId::new("session-not-live");
    let status_error =
        poll_ready(controller.read_live_session_status(&session_id, false))
            .expect_err("default live-session status is unsupported, not not-live");
    assert!(matches!(
        status_error,
        CoreError::External { extension, message }
            if extension == "session_controller"
                && message == "read_live_session_status is unsupported"
    ));
}

#[test]
fn session_controller_metadata_update_is_unsupported_by_default() {
    let controller: Arc<dyn SessionController> = Arc::new(RecordingController::default());
    let session_id = SessionId::new("session-1");
    let error = poll_ready(controller.update_session_metadata(&session_id, BTreeMap::new()))
        .expect_err("default session-controller metadata update is unsupported");

    assert!(matches!(
        error,
        CoreError::External { extension, message }
            if extension == "rcode-protocol"
                && message == "update_session_metadata is not supported by this session controller"
    ));
}

#[test]
fn session_controller_default_receipt_delegates_and_returns_none() {
    let controller: Arc<dyn SessionController> = Arc::new(RecordingController::default());

    let (created, receipt) = poll_ready(controller.create_session_with_receipt(
        Some("receipt".to_string()),
        Vec::new(),
        BTreeMap::new(),
    ))
    .expect("default receipt delegates to create_session");

    assert_eq!(created.session_id, SessionId::new("session-created"));
    assert_eq!(created.title.as_deref(), Some("receipt"));
    assert_eq!(receipt, None, "the default companion attests no publication");
}

struct PublishingController {
    bus: EventBus,
    scope: Scope,
}

impl PublishingController {
    async fn publish_session_created(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<(SessionMeta, u64)> {
        let created = SessionMeta {
            session_id: SessionId::new("session-published"),
            title,
            created_at_ms: 1,
            tags,
            metadata,
            extra: Map::new(),
        };
        let event_id = self
            .bus
            .publish(
                &topics::SESSION_CREATED,
                &self.scope,
                "protocol-test",
                None,
                SessionCreatedEvent { meta: created.clone(), scope_id: self.scope.id() },
            )
            .await?;
        Ok((created, event_id))
    }
}

#[async_trait]
impl SessionController for PublishingController {
    async fn create_session(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        let (created, _) = self.publish_session_created(title, tags, metadata).await?;
        Ok(created)
    }

    async fn create_session_with_receipt(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<(SessionMeta, Option<u64>)> {
        let (created, event_id) = self.publish_session_created(title, tags, metadata).await?;
        Ok((created, Some(event_id)))
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(Vec::new())
    }

    async fn attach_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        Ok(meta(session_id))
    }

    async fn close_session(&self, _session_id: &SessionId, _reason: String) -> CoreResult<()> {
        Ok(())
    }

    async fn cancel_turn(
        &self,
        _session_id: &SessionId,
        _turn_id: Option<&TurnId>,
    ) -> CoreResult<bool> {
        Ok(false)
    }
}

#[test]
fn session_controller_receipt_is_the_published_event_id() {
    let bus = EventBus::new();
    let scope = Scope::new_root(Map::new());
    let mut receiver = bus
        .subscribe(&topics::SESSION_CREATED, ScopeFilter::All)
        .expect("subscribe to session.created");
    let controller: Arc<dyn SessionController> =
        Arc::new(PublishingController { bus: bus.clone(), scope });

    let (created, receipt) = poll_ready(controller.create_session_with_receipt(
        Some("receipt".to_string()),
        vec!["test".to_string()],
        BTreeMap::new(),
    ))
    .expect("create session with receipt");

    let receipt = receipt.expect("the controller attests its publication");
    let envelope = poll_ready(receiver.recv()).expect("session.created was published");
    assert_eq!(
        envelope.id, receipt,
        "the receipt must be the exact EventBus::publish ID"
    );
    assert_eq!(envelope.payload.meta, created);
}

// --- PROTO-API-06: SubagentSpawner ---

struct StubSpawner;

#[async_trait]
impl SubagentSpawner for StubSpawner {
    async fn run_subagent(
        &self,
        _parent_scope: &Scope,
        _captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        Ok(SubagentResult {
            child_agent_id: AgentId::new("child-single"),
            status: TurnCompletionStatus::Completed,
            output: spec.task,
            total_usage: TokenUsage::default(),
        })
    }

    async fn run_subagents_parallel(
        &self,
        _parent_scope: &Scope,
        _captured_policy: Option<&WorkspacePolicy>,
        specs: Vec<SubagentSpec>,
    ) -> CoreResult<Vec<SubagentResult>> {
        Ok(specs
            .into_iter()
            .enumerate()
            .map(|(index, spec)| SubagentResult {
                child_agent_id: AgentId::new(format!("child-{index}")),
                status: TurnCompletionStatus::Completed,
                output: spec.task,
                total_usage: TokenUsage::default(),
            })
            .collect())
    }
}

#[test]
fn subagent_spawner_runs_single_and_parallel_specs() {
    let scope = new_scope();
    let spawner: Arc<dyn SubagentSpawner> = Arc::new(StubSpawner);
    assert!(spawner.available_roles().is_empty());

    let single = poll_ready(spawner.run_subagent(&scope, None, spec("write docs")))
        .expect("single run");
    assert_eq!(single.child_agent_id, AgentId::new("child-single"));
    assert_eq!(single.output, "write docs");

    let parallel = poll_ready(spawner.run_subagents_parallel(
        &scope,
        None,
        vec![spec("first"), spec("second"), spec("third")],
    ))
    .expect("parallel run");
    let outputs: Vec<&str> = parallel.iter().map(|result| result.output.as_str()).collect();
    assert_eq!(outputs, vec!["first", "second", "third"], "input order preserved");
    assert_eq!(parallel[2].child_agent_id, AgentId::new("child-2"));
}

// --- PROTO-API-07: MetricsReader ---

struct StubMetrics;

impl MetricsReader for StubMetrics {
    fn global_snapshot(&self) -> AgentMetrics {
        AgentMetrics {
            total_turns: 3,
            total_tool_calls: 7,
            ..AgentMetrics::default()
        }
    }

    fn session_snapshot(&self, session_id: &SessionId) -> Option<AgentMetrics> {
        (session_id.0 == "session-1").then(|| AgentMetrics {
            total_turns: 1,
            ..AgentMetrics::default()
        })
    }
}

#[test]
fn metrics_reader_exposes_global_and_per_session_snapshots() {
    let reader: Arc<dyn MetricsReader> = Arc::new(StubMetrics);

    let global = reader.global_snapshot();
    assert_eq!(global.total_turns, 3);
    assert_eq!(global.total_tool_calls, 7);

    let session = reader
        .session_snapshot(&SessionId::new("session-1"))
        .expect("known session snapshot");
    assert_eq!(session.total_turns, 1);
    assert!(
        reader
            .session_snapshot(&SessionId::new("unknown"))
            .is_none()
    );
}

// --- PROTO-API-09: StatusBarRegistry ---

struct StubStatusBarItemProvider {
    key: &'static str,
    value: Option<&'static str>,
}

impl StatusBarItemProvider for StubStatusBarItemProvider {
    fn key(&self) -> &'static str {
        self.key
    }

    fn value(&self, _scope: &Scope, session_id: Option<&SessionId>) -> Option<String> {
        assert_eq!(session_id.map(|id| id.0.as_str()), Some("session-1"));
        self.value.map(|value| value.to_string())
    }
}

struct RegisterDuringValueStatusBarItemProvider {
    registered: AtomicBool,
}

impl StatusBarItemProvider for RegisterDuringValueStatusBarItemProvider {
    fn key(&self) -> &'static str {
        "registrar"
    }

    fn value(&self, scope: &Scope, _session_id: Option<&SessionId>) -> Option<String> {
        if !self.registered.swap(true, Ordering::SeqCst) {
            scope
                .require_service::<StatusBarRegistry>()
                .expect("status registry is registered in the scope")
                .register(Arc::new(StubStatusBarItemProvider {
                    key: "added",
                    value: Some("visible"),
                }))
                .expect("provider can register during value lookup");
        }
        Some("registered".to_string())
    }
}

#[test]
fn status_bar_registry_registers_and_resolves_items() {
    let scope = new_scope();
    let session_id = SessionId::new("session-1");
    let registry = StatusBarRegistry::new();
    let default_registry = StatusBarRegistry::default();

    assert!(registry.items(&scope, Some(&session_id)).is_empty());
    assert!(default_registry.items(&scope, None).is_empty());

    for (key, value) in [
        ("zeta", Some("")),
        ("middle", None),
        ("alpha", Some("ready")),
    ] {
        registry
            .register(Arc::new(StubStatusBarItemProvider { key, value }))
            .expect("unique status bar item key must register");
    }

    assert!(matches!(
        registry.register(Arc::new(StubStatusBarItemProvider {
            key: "alpha",
            value: Some("duplicate"),
        })),
        Err(CoreError::External { extension, .. }) if extension == "rcode-protocol"
    ));

    let items = registry.items(&scope, Some(&session_id));
    assert_eq!(
        items.keys().map(|key| key.as_str()).collect::<Vec<_>>(),
        vec!["alpha", "zeta"]
    );
    assert_eq!(items.get("alpha").map(String::as_str), Some("ready"));
    assert_eq!(items.get("zeta").map(String::as_str), Some(""));
    assert!(!items.contains_key("middle"));
}

#[test]
fn status_bar_registry_provider_can_register_another_item_during_lookup() {
    let scope = new_scope();
    let session_id = SessionId::new("session-1");
    let registry = Arc::new(StatusBarRegistry::new());
    scope
        .register_service::<StatusBarRegistry>(Arc::clone(&registry))
        .expect("status registry registers as a scope service");
    registry
        .register(Arc::new(RegisterDuringValueStatusBarItemProvider {
            registered: AtomicBool::new(false),
        }))
        .expect("unique registration provider key");

    let query_scope = scope.clone();
    let query_registry = Arc::clone(&registry);
    let query_session_id = session_id.clone();
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    let query = std::thread::spawn(move || {
        let items = query_registry.items(&query_scope, Some(&query_session_id));
        send.send(items).expect("test receiver remains connected");
    });

    let first_items = receive
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("provider registration during lookup completes");
    query.join().expect("status query thread completes");
    assert_eq!(
        first_items.get("registrar").map(String::as_str),
        Some("registered")
    );
    assert!(!first_items.contains_key("added"));

    let subsequent_items = registry.items(&scope, Some(&session_id));
    assert_eq!(
        subsequent_items.get("added").map(String::as_str),
        Some("visible")
    );
}

#[test]
fn turn_metrics_service_methods_default_to_unsupported() {
    let session_id = SessionId::new("session-metrics");
    let store: Arc<dyn SessionStore> = Arc::new(MemoryStore::default());
    poll_ready(store.create_session(meta(&session_id))).expect("create session");
    let lease = poll_ready(store.lease_session(&session_id)).expect("lease session");
    let record = TurnMetricsRecord {
        record_id: "record-1".to_string(),
        parent_record_id: None,
        agent_id: AgentId::new("agent-root"),
        turn_id: TurnId::new("turn-1"),
        status: TurnCompletionStatus::Completed,
        completed_at_ms: 10,
        duration_ms: 1,
        totals: TurnMetricsTotals::default(),
    };

    assert!(
        !poll_ready(lease.record_turn_metrics(&record))
            .expect("unsupported record returns false")
    );
    assert_eq!(
        poll_ready(lease.summarize_turn_metrics())
            .expect("unsupported lease summary returns none"),
        None
    );
    assert_eq!(
        poll_ready(lease.load_turn_metrics_page(None, TURN_METRICS_PAGE_DEFAULT_LIMIT))
            .expect("unsupported lease page returns none"),
        None
    );

    let controller: Arc<dyn SessionController> = Arc::new(RecordingController::default());
    assert_eq!(
        poll_ready(controller.load_turn_metrics_summary(&session_id))
            .expect("unsupported controller summary returns none"),
        None
    );
    assert_eq!(
        poll_ready(controller.load_turn_metrics_page(
            &session_id,
            None,
            TURN_METRICS_PAGE_DEFAULT_LIMIT
        ))
        .expect("unsupported controller page returns none"),
        None
    );
    assert_eq!(
        poll_ready(lease.list_child_conversations())
            .expect("unsupported child listing returns none"),
        None
    );
    let record_ids = vec!["record-1".to_string()];
    assert_eq!(
        poll_ready(lease.load_turn_metrics_by_record_ids(&record_ids))
            .expect("unsupported exact metric lookup returns none"),
        None
    );

    assert_eq!(
        poll_ready(controller.load_turn_metrics_by_record_ids(&session_id, &record_ids))
            .expect("unsupported controller exact metric lookup returns none"),
        None
    );
    assert_eq!(
        poll_ready(controller.load_session_replay(&session_id, 2_000))
            .expect("unsupported session replay returns none"),
        None
    );
}

#[test]
fn status_templates_use_defaults_only_for_missing_fields() {
    let defaults = &["{session}", "config v{config_version}"];
    assert_eq!(DEFAULT_TOP_STATUS_TEMPLATE, &["{session}"][..]);
    assert_eq!(
        DEFAULT_BOTTOM_STATUS_TEMPLATE,
        &["{turn_status}", "{background_busy}", "{model}", "config v{config_version}"][..]
    );
    assert_eq!(
        status_template_from_raw(None, defaults).expect("missing template uses defaults"),
        vec!["{session}".to_string(), "config v{config_version}".to_string()]
    );
    assert_eq!(
        status_template_from_raw(Some(&json!([])), defaults)
            .expect("an explicit empty template remains empty"),
        Vec::<String>::new()
    );
    assert_eq!(
        status_template_from_raw(Some(&json!(["", "{model}"])), defaults)
            .expect("string arrays are accepted"),
        vec!["".to_string(), "{model}".to_string()]
    );

    for raw in [json!("private value"), json!(["valid", 42]), json!(null)] {
        let error = status_template_from_raw(Some(&raw), defaults)
            .expect_err("invalid template shapes return the stable error");
        assert_eq!(error, StatusTemplateError::ExpectedStringArray);
        assert_eq!(format!("{error:?}"), "ExpectedStringArray");
    }
}
