//! Service-trait contract tests for `PROTO-API-04..07,12`: every shared service contract must remain
//! dyn-compatible, implementable by official/user extensions, and driven with a caller-owned
//! `&Scope`.
//!
//! CTR-INV-07: mocks are per-test in-memory values; no I/O, no runtime, no shared globals.

use async_trait::async_trait;
use futures_core::Stream;
use rcode_core::{CoreError, CoreResult, Scope, ScopeId};
use rcode_protocol::*;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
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
        base_directory: None,
        workspace_root: std::path::PathBuf::from("."),
        default_timeout_ms: 30_000,
        max_output_chars: 65_536,
        shell: ShellPolicy::default(),
        files: FilePolicy::default(),
        virtual_files: Default::default(),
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
        directory: None,
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: Map::new(),
    }
}

fn spec(task: &str) -> SubagentSpec {
    SubagentSpec {
        name: format!("{task} child"),
        task: task.to_string(),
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

fn recovery_fixture(session_id: &SessionId, agent_id: &AgentId) -> AgentRecovery {
    AgentRecovery {
        version: AGENT_RECOVERY_VERSION,
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        launch_kind: AgentLaunchKind::Builtin,
        parent_agent_id: Some(AgentId::new("agent-parent")),
        depth: 1,
        context_mode: ContextMode::Isolated,
        role: None,
        settings: AgentRecoverySettings {
            system_prompt: Some("be concise".to_string()),
            models: AgentModelSettings {
                candidates: vec![ModelSpec {
                    provider: "openai".to_string(),
                    model: "gpt-4o".to_string(),
                    thinking_level: None,
                }],
            },
            temperature: None,
            max_tokens: None,
            request_timeout_ms: 120_000,
            streaming_timeout_ms: Some(120_000),
            max_retries: 2,
            tool_batch_timeout_ms: 120_000,
        },
        explicit_model_snapshot: None,
        ceiling: AgentRecoveryCeiling {
            allowed_tools: Some(vec!["read_file".to_string()]),
            max_iterations: 4,
            timeout_ms: Some(30_000),
            workspace_policy: None,
        },
        mailbox: AgentMailboxSnapshot {
            capacity: 4,
            unread: Vec::new(),
        },
        shared_artifacts: AgentArtifactSnapshot {
            revision: 1,
            entries: Vec::new(),
        },
        latest_request_anchor: None,
        history_binding: AgentHistoryBinding {
            message_count: 0,
            digest: "0".repeat(64),
        },
        phase: AgentRecoveryPhase::Idle,
        retry: AgentRetryState {
            remaining_budget: 1,
            remaining_iterations: 4,
            eligible: false,
            block_reason: None,
            provenance: None,
        },
        retry_links: Vec::new(),
        terminal_outcome: None,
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

#[test]
fn tool_presentation_defaults_are_generic_and_presented_execution_delegates() {
    let scope = new_scope();
    let tool: Arc<dyn Tool> = Arc::new(CountingTool);
    let call = tool_call("call-1", "count");
    assert_eq!(tool.presentation(&call), ToolPresentationHints::default());

    let presentation = ToolPresentation::running(
        SessionId::new("session-1"),
        AgentId::new("agent-1"),
        TurnId::new("turn-1"),
        "exec-1".to_string(),
        None,
        true,
        &call,
    );
    let handle = ToolPresentationHandle::new(presentation);
    let mut args = Map::new();
    args.insert("only".to_string(), Value::from(1));
    assert_eq!(
        poll_ready(tool.execute_presented(
            &scope,
            &workspace_policy(),
            args,
            handle.clone(),
        ))
        .expect("default presented execution delegates"),
        "1"
    );
    assert_eq!(
        handle.snapshot().status,
        ToolPresentationStatus::Running,
        "a default tool execution does not finish its handle"
    );
}

#[test]
fn tool_definition_scoped_defaults_to_unscoped_definition() {
    let scope = new_scope();
    let tool: Arc<dyn Tool> = Arc::new(CountingTool);

    assert_eq!(
        tool.definition_scoped(&scope),
        tool.definition(),
        "default scoped definition delegates to the unscoped definition"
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
                images: Vec::new(),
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

#[test]
fn tool_executor_presented_batch_defaults_to_unpresented_execution() {
    let scope = new_scope();
    let executor: Arc<dyn ToolExecutor> = Arc::new(ScopeCheckingExecutor {
        expected_scope: scope.id(),
    });
    let calls = vec![tool_call("call-a", "read_file"), tool_call("call-b", "write_file")];
    let presentations: Vec<ToolPresentationHandle> = calls
        .iter()
        .enumerate()
        .map(|(index, call)| {
            ToolPresentationHandle::new(ToolPresentation::running(
                SessionId::new("session-1"),
                AgentId::new("agent-1"),
                TurnId::new("turn-1"),
                format!("exec-{index}"),
                None,
                true,
                call,
            ))
        })
        .collect();

    let results = poll_ready(executor.execute_batch_presented(
        &scope,
        "batch-8".to_string(),
        calls,
        presentations.clone(),
    ))
    .expect("presented batch default delegates");

    assert_eq!(results.len(), 2);
    assert_eq!(results[0].output, "batch-8#0:same_scope=true");
    assert_eq!(results[1].output, "batch-8#1:same_scope=true");
    assert!(presentations
        .iter()
        .all(|handle| handle.snapshot().status == ToolPresentationStatus::Running));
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
        streaming_timeout_ms: Some(2_000),
        max_retries: Some(0),
        thinking_level: None,
        extra: Map::new(),
        native_tool_appends: Vec::new(),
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

#[test]
fn llm_provider_model_discovery_is_unsupported_by_default() {
    let scope = new_scope();
    let provider: Arc<dyn LlmProvider> = Arc::new(StubProvider);

    assert!(
        poll_ready(provider.list_models(&scope))
            .expect("default model discovery succeeds")
            .is_none()
    );
}

struct NamedProvider {
    id: String,
}

#[async_trait]
impl LlmProvider for NamedProvider {
    fn id(&self) -> &str {
        &self.id
    }

    async fn complete(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::External {
            extension: "protocol-test".to_string(),
            message: "unused provider method".to_string(),
        })
    }

    async fn stream(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::External {
            extension: "protocol-test".to_string(),
            message: "unused provider method".to_string(),
        })
    }
}

fn catalog_row(provider_id: &str) -> ProviderModelCatalog {
    ProviderModelCatalog {
        provider_id: provider_id.to_string(),
        status: ModelCatalogStatus::Available,
        generation: Some(1),
        models: vec![ProviderModelInfo {
            id: format!("{provider_id}-model"),
            display_name: None,
            context_window: None,
            max_output_tokens: None,
            thinking_levels: None,
            vision: None,
            tool_calling: None,
        }],
        refreshed_at_ms: Some(10),
    }
}

struct StaticModelCatalogProducer {
    snapshot: ModelCatalogSnapshot,
    refresh_requests: Mutex<Vec<Option<String>>>,
}

#[async_trait]
impl ModelCatalogProducer for StaticModelCatalogProducer {
    fn snapshot(&self) -> ModelCatalogSnapshot {
        self.snapshot.clone()
    }

    async fn refresh(
        &self,
        _scope: &Scope,
        provider_id: Option<&str>,
    ) -> CoreResult<ModelCatalogSnapshot> {
        self.refresh_requests
            .lock()
            .expect("refresh request lock is available")
            .push(provider_id.map(str::to_string));
        Ok(self.snapshot())
    }
}

struct ReplacingModelCatalogProducer {
    owner: ProviderOwner,
    registry: Arc<ProviderRegistry>,
    snapshot: ModelCatalogSnapshot,
}

#[async_trait]
impl ModelCatalogProducer for ReplacingModelCatalogProducer {
    fn snapshot(&self) -> ModelCatalogSnapshot {
        self.snapshot.clone()
    }

    async fn refresh(
        &self,
        _scope: &Scope,
        _provider_id: Option<&str>,
    ) -> CoreResult<ModelCatalogSnapshot> {
        self.owner.replace_all(self.registry.generation(), vec![Arc::new(NamedProvider {
            id: "replaceable".to_string(),
        })])?;
        Ok(self.snapshot())
    }
}

#[test]
fn provider_registry_catalog_without_producer_reports_enabled_plugins_as_unsupported() {
    let root = new_scope();
    let registry = ProviderRegistry::new(&root);
    let owners: Vec<_> = ["z-plugin", "a-plugin"].into_iter().map(|id| {
        registry.claim_owner(id, ProviderDeclaration::fixed(vec![id.to_string()]))
            .expect("provider owner claims")
    }).collect();
    registry.publish_initial().expect("declarations publish");
    let mut enabled = Vec::new();
    for (id, owner) in ["z-plugin", "a-plugin"].into_iter().zip(&owners) {
        let provider: Arc<dyn LlmProvider> = Arc::new(NamedProvider { id: id.to_string() });
        owner.replace_all(registry.generation(), vec![Arc::clone(&provider)]).expect("provider enables");
        enabled.push((id.to_string(), provider));
    }

    let snapshot = registry.model_catalog_snapshot();
    assert_eq!(
        snapshot
            .providers
            .iter()
            .map(|provider| provider.provider_id.as_str())
            .collect::<Vec<_>>(),
        vec!["a-plugin", "z-plugin"]
    );
    assert!(snapshot.providers.iter().all(|provider| {
        provider.status == ModelCatalogStatus::Unsupported
            && provider.generation.is_none()
            && provider.models.is_empty()
            && provider.refreshed_at_ms.is_none()
    }));
    assert_eq!(
        poll_ready(registry.refresh_model_catalog(&root, Some("a-plugin")))
            .expect("uncomposed refresh returns its unsupported snapshot"),
        ModelCatalogSnapshot {
            providers: vec![snapshot.providers[0].clone()],
        }
    );

    let registered = registry.enabled_providers();
    assert_eq!(registered[0].0, "a-plugin");
    assert!(Arc::ptr_eq(&registered[0].1, &enabled[1].1));
    assert_eq!(registered[1].0, "z-plugin");
    assert!(Arc::ptr_eq(&registered[1].1, &enabled[0].1));
}

#[test]
fn provider_registry_with_current_provider_guards_exact_instance() {
    let root = new_scope();
    let registry = ProviderRegistry::new(&root);
    let owner = registry
        .claim_owner("guarded", ProviderDeclaration::fixed(vec!["guarded".to_string()]))
        .expect("provider owner claims");
    registry.publish_initial().expect("declarations publish");
    let provider: Arc<dyn LlmProvider> = Arc::new(NamedProvider {
        id: "guarded".to_string(),
    });
    owner
        .replace_all(registry.generation(), vec![Arc::clone(&provider)])
        .expect("reserved provider enables");
    let replacement: Arc<dyn LlmProvider> = Arc::new(NamedProvider {
        id: "guarded".to_string(),
    });
    let mut called = false;
    assert_eq!(
        registry.with_current_provider("guarded", &provider, || {
            called = true;
            7
        }),
        Some(7)
    );
    assert!(called);
    called = false;
    assert_eq!(
        registry.with_current_provider("guarded", &replacement, || {
            called = true;
            8
        }),
        None
    );
    assert!(!called);
    owner.replace_all(registry.generation(), Vec::new()).expect("provider disables");
    assert_eq!(
        registry.with_current_provider("guarded", &provider, || 9),
        None
    );
}

#[test]
fn provider_owner_rejects_invalid_replacements_without_mutation() {
    let root = new_scope();
    let registry = ProviderRegistry::new(&root);
    let owner = registry
        .claim_owner("owner", ProviderDeclaration::fixed(vec!["owned".to_string()]))
        .expect("owner claims");
    let _other_owner = registry
        .claim_owner("other", ProviderDeclaration::fixed(vec!["foreign".to_string()]))
        .expect("other owner claims");
    registry.publish_initial().expect("declarations publish");
    let generation = registry.generation();
    let original: Arc<dyn LlmProvider> = Arc::new(NamedProvider { id: "owned".to_string() });
    let foreign: Arc<dyn LlmProvider> = Arc::new(NamedProvider { id: "foreign".to_string() });
    owner.replace_all(generation, vec![Arc::clone(&original)]).expect("provider enables");

    assert!(owner.replace_all(generation.wrapping_add(1), Vec::new()).is_err());
    assert!(owner.replace_all(generation, vec![foreign]).is_err());
    assert!(owner.replace_all(generation, vec![Arc::clone(&original), Arc::clone(&original)]).is_err());
    assert!(Arc::ptr_eq(&registry.get("owned").expect("original remains enabled"), &original));
}



#[test]
fn provider_registry_catalog_watch_signals_changes_after_unlocking() {
    let root = new_scope();
    let registry = Arc::new(ProviderRegistry::new(&root));
    let calls = Arc::new(AtomicUsize::new(0));
    let reentrant_reads = Arc::new(AtomicUsize::new(0));
    let callback_registry = Arc::clone(&registry);
    let callback_calls = Arc::clone(&calls);
    let callback_reads = Arc::clone(&reentrant_reads);
    let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        callback_calls.fetch_add(1, Ordering::SeqCst);
        let _ = callback_registry.list();
        callback_reads.fetch_add(1, Ordering::SeqCst);
    });

    let plugin_owner = registry
        .claim_owner("watched", ProviderDeclaration::fixed(vec!["watched".to_string()]))
        .expect("provider owner claims");
    let configured_owner = registry
        .claim_owner("configured", ProviderDeclaration::fixed(vec!["configured".to_string()]))
        .expect("configured provider owner is claimed");
    registry.publish_initial().expect("declarations publish");
    registry.watch_model_catalog(&wake);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let original: Arc<dyn LlmProvider> = Arc::new(NamedProvider {
        id: "watched".to_string(),
    });
    plugin_owner
        .replace_all(registry.generation(), vec![Arc::clone(&original)])
        .expect("reserved provider enables");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let _ = registry.list();
    let _ = registry.get("watched");
    let _ = registry.model_catalog_snapshot();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    plugin_owner
        .replace_all(registry.generation(), vec![Arc::clone(&original)])
        .expect("same provider instance remains enabled");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    plugin_owner
        .replace_all(registry.generation(), vec![Arc::new(NamedProvider {
            id: "watched".to_string(),
        })])
        .expect("provider instance replaces");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    plugin_owner.replace_all(registry.generation(), Vec::new()).expect("provider disables");
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    plugin_owner.replace_all(registry.generation(), Vec::new()).expect("disabled provider remains disabled");
    assert_eq!(calls.load(Ordering::SeqCst), 3);

    let configured: Arc<dyn LlmProvider> = Arc::new(NamedProvider {
        id: "configured".to_string(),
    });
    configured_owner
        .replace_all(registry.generation(), vec![Arc::clone(&configured)])
        .expect("configured provider set changes");
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    configured_owner
        .replace_all(registry.generation(), vec![Arc::clone(&configured)])
        .expect("same configured instance remains installed");
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    configured_owner
        .replace_all(registry.generation(), Vec::new())
        .expect("configured provider set clears");
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    configured_owner
        .replace_all(registry.generation(), Vec::new())
        .expect("empty configured provider set remains empty");
    assert_eq!(calls.load(Ordering::SeqCst), 5);

    let producer: Arc<dyn ModelCatalogProducer> =
        Arc::new(StaticModelCatalogProducer {
            snapshot: ModelCatalogSnapshot::default(),
            refresh_requests: Mutex::new(Vec::new()),
        });
    configured_owner
        .install_catalog(Arc::downgrade(&producer))
        .expect("catalog producer installs");
    assert_eq!(calls.load(Ordering::SeqCst), 6);
    drop(producer);
    registry.notify_model_catalog_changed();
    assert_eq!(calls.load(Ordering::SeqCst), 7);
    assert_eq!(reentrant_reads.load(Ordering::SeqCst), 7);
}

#[test]
fn provider_registry_catalog_watch_does_not_retain_callbacks() {
    let registry = ProviderRegistry::new(&new_scope());
    let calls = Arc::new(AtomicUsize::new(0));
    let callback_calls = Arc::clone(&calls);
    let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        callback_calls.fetch_add(1, Ordering::SeqCst);
    });
    registry.watch_model_catalog(&wake);
    drop(wake);

    registry.notify_model_catalog_changed();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn provider_registry_catalog_delegates_and_filters_disabled_plugins() {
    let root = new_scope();
    let registry = ProviderRegistry::new(&root);
    let visible_owner = registry
        .claim_owner("visible", ProviderDeclaration::fixed(vec!["visible".to_string()]))
        .expect("visible owner claims");
    let other_owner = registry
        .claim_owner("other", ProviderDeclaration::fixed(vec!["other".to_string()]))
        .expect("other owner claims");
    let configured_owner = registry
        .claim_owner("catalog", ProviderDeclaration::fixed(Vec::new()))
        .expect("catalog owner claims");
    registry.publish_initial().expect("declarations publish");
    let visible_provider: Arc<dyn LlmProvider> = Arc::new(NamedProvider {
        id: "visible".to_string(),
    });
    visible_owner
        .replace_all(registry.generation(), vec![Arc::clone(&visible_provider)])
        .expect("visible provider enables");
    let other_provider: Arc<dyn LlmProvider> = Arc::new(NamedProvider {
        id: "other".to_string(),
    });
    other_owner
        .replace_all(registry.generation(), vec![Arc::clone(&other_provider)])
        .expect("other provider enables");

    let implementation = Arc::new(StaticModelCatalogProducer {
        snapshot: ModelCatalogSnapshot {
            providers: vec![
                catalog_row("disabled"),
                catalog_row("other"),
                catalog_row("visible"),
            ],
        },
        refresh_requests: Mutex::new(Vec::new()),
    });
    let producer: Arc<dyn ModelCatalogProducer> = implementation.clone();
    configured_owner
        .install_catalog(Arc::downgrade(&producer))
        .expect("catalog producer installs");

    let snapshot = registry.model_catalog_snapshot();
    assert_eq!(
        snapshot.providers,
        vec![catalog_row("other"), catalog_row("visible")]
    );
    assert_eq!(
        poll_ready(registry.refresh_model_catalog(&root, Some("visible")))
            .expect("refresh delegates to the producer")
            .providers,
        vec![catalog_row("visible")]
    );
    assert_eq!(
        *implementation
            .refresh_requests
            .lock()
            .expect("refresh request lock is available"),
        vec![Some("visible".to_string())]
    );
}


#[test]
fn provider_registry_discards_refresh_results_for_replaced_instances() {
    let root = new_scope();
    let registry = Arc::new(ProviderRegistry::new(&root));
    let plugin_owner = registry
        .claim_owner("replaceable", ProviderDeclaration::fixed(vec!["replaceable".to_string()]))
        .expect("provider owner claims");
    let other_owner = registry
        .claim_owner("other", ProviderDeclaration::fixed(vec!["other".to_string()]))
        .expect("other owner claims");
    let configured_owner = registry
        .claim_owner("catalog", ProviderDeclaration::fixed(Vec::new()))
        .expect("catalog owner claims");
    registry.publish_initial().expect("declarations publish");
    let original: Arc<dyn LlmProvider> = Arc::new(NamedProvider {
        id: "replaceable".to_string(),
    });
    plugin_owner
        .replace_all(registry.generation(), vec![Arc::clone(&original)])
        .expect("reserved provider enables");
    other_owner
        .replace_all(registry.generation(), vec![Arc::new(NamedProvider {
            id: "other".to_string(),
        })])
        .expect("other provider enables");

    let producer: Arc<dyn ModelCatalogProducer> = Arc::new(ReplacingModelCatalogProducer {
        owner: plugin_owner,
        registry: Arc::clone(&registry),
        snapshot: ModelCatalogSnapshot {
            providers: vec![catalog_row("replaceable"), catalog_row("other")],
        },
    });
    configured_owner
        .install_catalog(Arc::downgrade(&producer))
        .expect("catalog producer installs");

    let result = poll_ready(registry.refresh_model_catalog(&root, Some("replaceable")))
        .expect("refresh delegates to the producer");
    assert!(result.providers.is_empty());
    let current = registry.get("replaceable").expect("replacement remains enabled");
    assert!(!Arc::ptr_eq(&current, &original));
}

#[test]
fn provider_model_catalog_dtos_reject_unknown_fields_and_round_trip() {
    let snapshot = ModelCatalogSnapshot {
        providers: vec![catalog_row("stub")],
    };
    let encoded = serde_json::to_value(&snapshot).expect("catalog serializes");
    assert_eq!(
        serde_json::from_value::<ModelCatalogSnapshot>(encoded.clone())
            .expect("catalog deserializes"),
        snapshot
    );
    let mut unknown_field = encoded;
    unknown_field["unexpected"] = json!(true);
    assert!(serde_json::from_value::<ModelCatalogSnapshot>(unknown_field).is_err());
}

#[test]
fn provider_model_catalog_state_name_projects_safe_statuses() {
    let mut catalog = catalog_row("private-provider-id");
    assert_eq!(catalog.state_name(), "ready");
    catalog.models.clear();
    assert_eq!(catalog.state_name(), "empty");

    for (status, expected) in [
        (ModelCatalogStatus::Loading, "loading"),
        (ModelCatalogStatus::Unsupported, "unsupported"),
        (ModelCatalogStatus::Failed, "failed"),
        (ModelCatalogStatus::Stale, "stale"),
        (ModelCatalogStatus::ManualOnly, "manual_only"),
    ] {
        catalog.status = status;
        assert_eq!(catalog.state_name(), expected);
    }
}

#[test]
fn model_catalog_refresh_summary_aggregates_statuses_without_provider_details() {
    let mut failed = catalog_row("private-failed-provider");
    failed.status = ModelCatalogStatus::Failed;
    failed.models.clear();
    let mut stale = catalog_row("private-stale-provider");
    stale.status = ModelCatalogStatus::Stale;
    stale.models.clear();
    let mixed = ModelCatalogSnapshot {
        providers: vec![catalog_row("private-ready-provider"), failed, stale],
    };
    let (status, summary) = mixed.refresh_summary();
    assert_eq!(status, ActivityStatus::Partial);
    assert_eq!(
        summary,
        "Model catalog refresh: 1 succeeded, 1 failed, 1 stale, 0 unsupported, \
         0 manual-only, 0 loading; model rows: 1."
    );
    assert!(!summary.contains("private-"));

    let failed_only = ModelCatalogSnapshot {
        providers: vec![{
            let mut failed = catalog_row("private-failed-provider");
            failed.status = ModelCatalogStatus::Failed;
            failed.models.clear();
            failed
        }],
    };
    assert_eq!(failed_only.refresh_summary().0, ActivityStatus::Failed);
    let available_only = ModelCatalogSnapshot {
        providers: vec![catalog_row("private-ready-provider")],
    };
    assert_eq!(available_only.refresh_summary().0, ActivityStatus::Succeeded);
    let stale_only = ModelCatalogSnapshot {
        providers: vec![{
            let mut stale = catalog_row("private-stale-provider");
            stale.status = ModelCatalogStatus::Stale;
            stale.models.clear();
            stale
        }],
    };
    assert_eq!(stale_only.refresh_summary().0, ActivityStatus::Failed);

    let unsupported = ModelCatalogSnapshot {
        providers: vec![{
            let mut provider = catalog_row("private-unsupported-provider");
            provider.status = ModelCatalogStatus::Unsupported;
            provider.models.clear();
            provider
        }],
    };
    let manual_only = ModelCatalogSnapshot {
        providers: vec![{
            let mut provider = catalog_row("private-manual-provider");
            provider.status = ModelCatalogStatus::ManualOnly;
            provider.models.clear();
            provider
        }],
    };
    let no_targets = ModelCatalogSnapshot::default();
    assert_eq!(unsupported.refresh_summary().0, ActivityStatus::NoOp);
    assert_eq!(manual_only.refresh_summary().0, ActivityStatus::NoOp);
    assert_eq!(no_targets.refresh_summary().0, ActivityStatus::NoOp);
    assert_ne!(
        unsupported.refresh_summary().1,
        manual_only.refresh_summary().1
    );
    assert_ne!(
        manual_only.refresh_summary().1,
        no_targets.refresh_summary().1
    );
}

// --- PROTO-API-06: SessionStore ---

fn store_error(message: impl Into<String>) -> CoreError {
    CoreError::External { extension: "protocol-test".to_string(), message: message.into() }
}

fn apply_model_patch_to_metadata(
    metadata: &mut BTreeMap<String, String>,
    patch: SessionModelPatch,
) -> CoreResult<bool> {
    let requires_validation = matches!(&patch.primary, ModelFieldPatch::SetIfAbsent(_))
        || matches!(&patch.fallbacks, ModelFieldPatch::SetIfAbsent(_));
    if requires_validation && SessionModelConfig::from_metadata(metadata).is_err() {
        return Err(store_error("stored session contains invalid model metadata"));
    }
    if matches!(&patch.fallbacks, ModelFieldPatch::PrependReset(_)) {
        return Err(store_error("PrependReset must be resolved before store entry"));
    }
    if matches!(&patch.fallbacks, ModelFieldPatch::SetResolved(_))
        && !matches!(&patch.primary, ModelFieldPatch::Preserve)
    {
        return Err(store_error("SetResolved requires a preserved primary model"));
    }
    let mut changed = false;
    match patch.primary {
        ModelFieldPatch::Preserve => {}
        ModelFieldPatch::Clear => {
            changed |= metadata.remove(session_metadata_keys::MODEL).is_some();
        }
        ModelFieldPatch::Set(model) => {
            let matches = metadata
                .get(session_metadata_keys::MODEL)
                .map_or(false, |raw| {
                    ModelSpec::parse(raw).map_or(false, |current| current == model)
                });
            if !matches {
                metadata.insert(session_metadata_keys::MODEL.to_string(), model.to_string());
                changed = true;
            }
        }
        ModelFieldPatch::SetIfAbsent(model) => {
            if !metadata.contains_key(session_metadata_keys::MODEL) {
                metadata.insert(session_metadata_keys::MODEL.to_string(), model.to_string());
                changed = true;
            }
        }
        ModelFieldPatch::Prepend(_)
        | ModelFieldPatch::PrependReset(_)
        | ModelFieldPatch::SetResolved(_) => {
            return Err(store_error(
                "resolved fallback patches are invalid for the primary model",
            ));
        }
    }
    match patch.fallbacks {
        ModelFieldPatch::Preserve => {}
        ModelFieldPatch::Clear => {
            changed |= metadata
                .remove(session_metadata_keys::MODEL_FALLBACKS)
                .is_some();
        }
        ModelFieldPatch::Set(fallbacks) => {
            let matches = metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map_or(false, |raw| {
                    ModelSpec::parse_list(raw).map_or(false, |current| current == fallbacks)
                });
            if !matches {
                metadata.insert(
                    session_metadata_keys::MODEL_FALLBACKS.to_string(),
                    ModelSpec::format_list(&fallbacks),
                );
                changed = true;
            }
        }
        ModelFieldPatch::SetIfAbsent(fallbacks) => {
            if !metadata.contains_key(session_metadata_keys::MODEL_FALLBACKS) {
                metadata.insert(
                    session_metadata_keys::MODEL_FALLBACKS.to_string(),
                    ModelSpec::format_list(&fallbacks),
                );
                changed = true;
            }
        }
        ModelFieldPatch::Prepend(targets) => {
            let primary = metadata
                .get(session_metadata_keys::MODEL)
                .and_then(|raw| ModelSpec::parse(raw).ok());
            let mut candidates = targets;
            if let Some(raw) = metadata.get(session_metadata_keys::MODEL_FALLBACKS) {
                let existing = ModelSpec::parse_list(raw)
                    .map_err(|_| store_error("stored session contains invalid fallback metadata"))?;
                candidates.extend(existing);
            }
            let mut deduped = Vec::with_capacity(candidates.len());
            for spec in candidates {
                if primary.as_ref() != Some(&spec) && !deduped.contains(&spec) {
                    deduped.push(spec);
                }
            }
            let matches = metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map_or(deduped.is_empty(), |raw| {
                    ModelSpec::parse_list(raw).map_or(false, |current| current == deduped)
                });
            if !matches {
                metadata.insert(
                    session_metadata_keys::MODEL_FALLBACKS.to_string(),
                    ModelSpec::format_list(&deduped),
                );
                changed = true;
            }
        }
        ModelFieldPatch::PrependReset(_) => {
            return Err(store_error("PrependReset must be resolved before store entry"));
        }
        ModelFieldPatch::SetResolved(targets) => {
            let primary = metadata
                .get(session_metadata_keys::MODEL)
                .and_then(|raw| ModelSpec::parse(raw).ok());
            let mut deduped = Vec::with_capacity(targets.len());
            for spec in targets {
                if primary.as_ref() != Some(&spec) && !deduped.contains(&spec) {
                    deduped.push(spec);
                }
            }
            let matches = metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map_or(false, |raw| {
                    ModelSpec::parse_list(raw).map_or(false, |current| current == deduped)
                });
            if !matches {
                metadata.insert(
                    session_metadata_keys::MODEL_FALLBACKS.to_string(),
                    ModelSpec::format_list(&deduped),
                );
                changed = true;
            }
        }
    }
    Ok(changed)
}

fn apply_metadata_patch(
    metadata: &mut BTreeMap<String, String>,
    patch: BTreeMap<String, Option<String>>,
) {
    for (key, value) in patch {
        match value {
            Some(value) => {
                metadata.insert(key, value);
            }
            None => {
                metadata.remove(&key);
            }
        }
    }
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

    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        let mut sessions = self.sessions.lock().expect("session lock");
        let stored = sessions
            .get_mut(&session_id.0)
            .ok_or_else(|| store_error(format!("unknown session {}", session_id.0)))?;
        let changed = apply_model_patch_to_metadata(&mut stored.metadata, patch)?;
        Ok(StoreModelPatchOutcome { meta: stored.clone(), changed })
    }

    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<StoreDeleteOutcome> {
        let deleted = self.sessions.lock().expect("session lock").remove(&session_id.0).is_some();
        self.messages
            .lock()
            .expect("message lock")
            .retain(|(session, _), _| session != &session_id.0);
        Ok(if deleted { StoreDeleteOutcome::Deleted } else { StoreDeleteOutcome::NotFound })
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

    let primary = ModelSpec {
        provider: "openai".to_string(),
        model: "gpt-4o".to_string(),
        thinking_level: None,
    };
    let fallback = ModelSpec {
        provider: "anthropic".to_string(),
        model: "claude-sonnet-4".to_string(),
        thinking_level: None,
    };
    let patched = poll_ready(store.patch_session_model(
        &session_id,
        SessionModelPatch {
            primary: ModelFieldPatch::Set(primary.clone()),
            fallbacks: ModelFieldPatch::Set(vec![fallback.clone()]),
        },
    ))
    .expect("patch session models");
    assert!(patched.changed);
    let config = SessionModelConfig::from_metadata(&patched.meta.metadata)
        .expect("patched model metadata must parse");
    assert_eq!(config.primary, Some(primary.clone()));
    assert_eq!(config.fallbacks, vec![fallback.clone()]);

    let preserved = poll_ready(store.patch_session_model(
        &session_id,
        SessionModelPatch {
            primary: ModelFieldPatch::Preserve,
            fallbacks: ModelFieldPatch::Preserve,
        },
    ))
    .expect("preserve session models");
    assert!(!preserved.changed);
    assert_eq!(preserved.meta, patched.meta);

    let cleared = poll_ready(store.patch_session_model(
        &session_id,
        SessionModelPatch {
            primary: ModelFieldPatch::Clear,
            fallbacks: ModelFieldPatch::Clear,
        },
    ))
    .expect("clear session models");
    assert!(cleared.changed);
    let config = SessionModelConfig::from_metadata(&cleared.meta.metadata)
        .expect("cleared model metadata must parse");
    assert_eq!(config.primary, None);
    assert!(config.fallbacks.is_empty());
    assert!(!cleared.meta.metadata.contains_key(session_metadata_keys::MODEL));
    assert!(!cleared
        .meta
        .metadata
        .contains_key(session_metadata_keys::MODEL_FALLBACKS));

    let initialized = poll_ready(store.patch_session_model(
        &session_id,
        SessionModelPatch {
            primary: ModelFieldPatch::SetIfAbsent(primary.clone()),
            fallbacks: ModelFieldPatch::SetIfAbsent(Vec::new()),
        },
    ))
    .expect("fill absent model fields");
    assert!(initialized.changed);
    assert_eq!(
        initialized.meta.metadata.get(session_metadata_keys::MODEL),
        Some(&primary.to_string())
    );
    assert_eq!(
        initialized
            .meta
            .metadata
            .get(session_metadata_keys::MODEL_FALLBACKS)
            .map(String::as_str),
        Some(""),
        "an empty fallback list is stored as a present empty string"
    );

    let reinitialized = poll_ready(store.patch_session_model(
        &session_id,
        SessionModelPatch {
            primary: ModelFieldPatch::SetIfAbsent(fallback.clone()),
            fallbacks: ModelFieldPatch::SetIfAbsent(vec![fallback.clone()]),
        },
    ))
    .expect("set-if-absent keeps present values");
    assert!(!reinitialized.changed);
    assert_eq!(reinitialized.meta, initialized.meta);

    let cleared_fallbacks = poll_ready(store.patch_session_model(
        &session_id,
        SessionModelPatch {
            primary: ModelFieldPatch::Preserve,
            fallbacks: ModelFieldPatch::Clear,
        },
    ))
    .expect("clear fallback key");
    assert!(cleared_fallbacks.changed);
    assert!(!cleared_fallbacks
        .meta
        .metadata
        .contains_key(session_metadata_keys::MODEL_FALLBACKS));

    assert_eq!(
        poll_ready(store.delete_session(&session_id)).expect("delete session"),
        StoreDeleteOutcome::Deleted
    );
    assert_eq!(
        poll_ready(store.delete_session(&session_id)).expect("delete absent session"),
        StoreDeleteOutcome::NotFound
    );
    assert!(
        poll_ready(store.list_sessions())
            .expect("list sessions after deletion")
            .is_empty()
    );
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
        title: None,
        context_mode: ContextMode::ForkedSnapshot,
        created_at: None,
        resumed_at: None,
    };

    assert!(
        !poll_ready(lease.register_child_conversation(&child))
            .expect("default child registration result"),
        "the default method reports unsupported registration"
    );
    let parent_agent_id = child.parent_agent_id.clone();
    let active_call_ids: Arc<[String]> = Arc::from(vec!["call-1".to_string()]);
    assert!(
        !poll_ready(lease.register_named_child_conversation(
            &child,
            Some((&parent_agent_id, Some(active_call_ids)))
        ))
        .expect("default named child registration result"),
        "the default named registration reports unsupported without effects"
    );
    assert!(
        !poll_ready(lease.register_named_child_conversation(&child, None))
            .expect("default anonymous named registration result"),
        "the default named registration is always unsupported"
    );
    assert_eq!(
        poll_ready(lease.load_child_conversation(&child.child_agent_id))
            .expect("default named registration must not create a child"),
        None
    );
    assert!(
        !poll_ready(lease.record_child_resume(&child.child_agent_id, 42))
            .expect("default child resume-time update result"),
        "the default resume-time update reports unsupported"
    );
    assert_eq!(
        poll_ready(lease.load_child_conversation(&child.child_agent_id))
            .expect("default child registration lookup"),
        None,
        "the default resume-time update must not create or authorize a child"
    );
    assert_eq!(
        poll_ready(lease.load_agent_recovery(&child.child_agent_id))
            .expect("default recovery load"),
        None,
        "absent and unsupported recovery both load as none"
    );
    let recovery = recovery_fixture(&session_id, &child.child_agent_id);
    assert!(
        !poll_ready(lease.store_agent_recovery(&child.child_agent_id, &recovery))
            .expect("default recovery store result"),
        "the default recovery store reports unsupported"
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

#[test]
fn ws01_session_store_move_defaults_are_exact_unsupported_without_effects() {
    // `MemoryStore` is a legacy implementor that omits `move_session`/`relocate_workspace`.
    let store: Arc<dyn SessionStore> = Arc::new(MemoryStore::default());
    let session_id = SessionId::new("session-1");
    let original = meta(&session_id);
    poll_ready(store.create_session(original.clone())).expect("create session");
    let before = poll_ready(store.list_sessions()).expect("list before move");

    let move_error = poll_ready(store.move_session(
        &session_id,
        std::path::Path::new("/canonical/destination"),
    ))
    .expect_err("default session move is unsupported");
    assert!(matches!(
        move_error,
        CoreError::External { extension, message }
            if extension == "rcode-protocol"
                && message == "move_session is not supported by this session store"
    ));

    let relocate_error = poll_ready(store.relocate_workspace(
        std::path::Path::new("/canonical/source"),
        std::path::Path::new("/canonical/destination"),
    ))
    .expect_err("default workspace relocation is unsupported");
    assert!(matches!(
        relocate_error,
        CoreError::External { extension, message }
            if extension == "rcode-protocol"
                && message == "relocate_workspace is not supported by this session store"
    ));

    assert_eq!(
        poll_ready(store.list_sessions()).expect("list after move"),
        before,
        "unsupported defaults must not change stored metadata"
    );
    assert_eq!(
        poll_ready(store.load_session(&session_id)).expect("load after move"),
        original,
        "unsupported defaults must not change session metadata"
    );
    let lease = poll_ready(store.lease_session(&session_id)).expect("lease still available");
    assert!(poll_ready(lease.load_messages(&AgentId::new("agent-root")))
        .expect("load messages")
        .is_empty());
    poll_ready(lease.release()).expect("release lease");
}

struct TestSettingsInitializer {
    calls: AtomicUsize,
}

impl SessionSettingsInitializer for TestSettingsInitializer {
    fn initialize(&self, meta: &mut SessionMeta) -> CoreResult<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let settings = meta
            .extra
            .entry(session_metadata_keys::SESSION_SETTINGS.to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        let settings = settings
            .as_object_mut()
            .ok_or_else(|| store_error("session settings must be an object"))?;
        settings
            .entry("tool.edit_mode".to_string())
            .or_insert_with(|| json!("ask"));
        if !meta.metadata.contains_key(session_metadata_keys::MODEL) {
            let primary = ModelSpec::parse("openai/o3:high").expect("parse model spec");
            meta.metadata
                .insert(session_metadata_keys::MODEL.to_string(), primary.to_string());
        }
        Ok(())
    }
}

#[test]
fn session_settings_initializer_is_dyn_compatible_and_mutates_candidate() {
    let initializer = TestSettingsInitializer {
        calls: AtomicUsize::new(0),
    };
    let mut candidate = meta(&SessionId::new("session-1"));
    candidate
        .metadata
        .insert("origin".to_string(), "kept".to_string());
    let dynamic: &dyn SessionSettingsInitializer = &initializer;

    dynamic.initialize(&mut candidate).expect("initializer succeeds");

    assert_eq!(initializer.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        candidate
            .metadata
            .get(session_metadata_keys::MODEL)
            .map(String::as_str),
        Some("openai/o3:high")
    );
    assert_eq!(
        candidate.metadata.get("origin").map(String::as_str),
        Some("kept")
    );
    assert_eq!(
        candidate
            .extra
            .get(session_metadata_keys::SESSION_SETTINGS),
        Some(&json!({"tool.edit_mode": "ask"}))
    );
}

#[test]
fn session_store_initialize_settings_is_unsupported_by_default() {
    let store: Arc<dyn SessionStore> = Arc::new(MemoryStore::default());
    let session_id = SessionId::new("session-1");
    let initializer = TestSettingsInitializer {
        calls: AtomicUsize::new(0),
    };
    let error = poll_ready(store.initialize_session_settings(&session_id, &initializer))
        .expect_err("default session-store settings initialization is unsupported");

    assert!(matches!(
        error,
        CoreError::External { extension, message }
            if extension == "rcode-protocol"
                && message == "initialize_session_settings is not supported by this session store"
    ));
    assert_eq!(
        initializer.calls.load(Ordering::SeqCst),
        0,
        "the default implementation must not invoke the initializer"
    );
}

// --- PROTO-API-06: SessionController ---

#[derive(Default)]
struct RecordingController {
    created: Mutex<u32>,
    created_roles: Mutex<Vec<Option<String>>>,
    attached: Mutex<Vec<String>>,
    closed: Mutex<Vec<(String, String)>>,
    cancelled: Mutex<Vec<(String, Option<String>)>>,
    metrics_by_record_ids: Mutex<Option<Vec<TurnMetricsView>>>,
    metrics_record_id_requests: Mutex<Vec<Vec<String>>>,
}

fn root_operation(issuer: &OperationIdIssuer) -> (OperationContext, OperationId) {
    let operation_id = issuer.issue().expect("operation ID must be issued");
    (OperationContext::new(operation_id.clone()), operation_id)
}

fn operation_result<T>(operation: OperationContext, outcome: T) -> OperationResult<T> {
    OperationResult {
        operation_id: operation.operation_id().clone(),
        outcome,
    }
}

#[async_trait]
impl SessionController for RecordingController {
    async fn create_session(
        &self,
        operation: OperationContext,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
        directory: Option<std::path::PathBuf>,
        role: Option<String>,
    ) -> CoreResult<OperationResult<SessionCreateResult>> {
        *self.created.lock().expect("created lock") += 1;
        self.created_roles.lock().expect("created roles lock").push(role);
        Ok(operation_result(
            operation,
            SessionCreateResult {
                meta: SessionMeta {
                    session_id: SessionId::new("session-created"),
                    title,
                    directory,
                    created_at_ms: 1,
                    tags,
                    metadata,
                    extra: Map::new(),
                },
                workspace_trust_summary: "none".to_string(),
            },
        ))
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(Vec::new())
    }

    async fn attach_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        self.attached
            .lock()
            .expect("attached lock")
            .push(session_id.0.clone());
        Ok(operation_result(operation, meta(session_id)))
    }

    async fn close_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        reason: String,
    ) -> CoreResult<OperationResult<SessionCloseOutcome>> {
        self.closed
            .lock()
            .expect("closed lock")
            .push((session_id.0.clone(), reason));
        Ok(operation_result(operation, SessionCloseOutcome { closed: true }))
    }

    async fn delete_session_confirmed(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
        Ok(operation_result(
            operation,
            SessionDeleteOutcome {
                session_id: session_id.clone(),
                status: SessionDeleteStatus::Deleted,
                was_live: false,
            },
        ))
    }

    async fn update_session_metadata(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let mut updated = meta(session_id);
        apply_metadata_patch(&mut updated.metadata, metadata);
        Ok(operation_result(operation, updated))
    }

    async fn patch_session_model(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
        let mut updated_meta = meta(session_id);
        let changed =
            apply_model_patch_to_metadata(&mut updated_meta.metadata, patch)?;
        Ok(operation_result(
            operation,
            StoreModelPatchOutcome { meta: updated_meta, changed },
        ))
    }

    async fn cancel_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> CoreResult<OperationResult<TurnCancelOutcome>> {
        self.cancelled
            .lock()
            .expect("cancel lock")
            .push((session_id.0.clone(), turn_id.map(|turn| turn.0.clone())));
        Ok(operation_result(operation, TurnCancelOutcome { accepted: true }))
    }

    async fn load_turn_metrics_by_record_ids(
        &self,
        _session_id: &SessionId,
        record_ids: &[String],
    ) -> CoreResult<Option<Vec<TurnMetricsView>>> {
        self.metrics_record_id_requests
            .lock()
            .expect("metrics request lock")
            .push(record_ids.to_vec());
        Ok(self
            .metrics_by_record_ids
            .lock()
            .expect("metrics result lock")
            .clone())
    }

    async fn submit_turn_and_wait(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        _input: String,
        _images: Vec<ImageInput>,
        _source_frontend: String,
        _admission: Option<Arc<dyn TurnAdmissionObserver>>,
    ) -> CoreResult<OperationResult<TurnSubmitResult>> {
        let operation_id = operation.operation_id().clone();
        Ok(OperationResult {
            operation_id: operation_id.clone(),
            outcome: TurnSubmitResult {
                turn: TurnCompletedEvent {
                    session_id: session_id.clone(),
                    agent_id: AgentId::new("agent-root"),
                    turn_id,
                    operation_id: Some(operation_id),
                    status: TurnCompletionStatus::Completed,
                    final_content: Some("completed".to_string()),
                    error: None,
                    total_usage: TokenUsage::default(),
                    turn_metrics: None,
                },
                workspace_trust_summary: None,
            },
        })
    }
}

#[test]
fn session_controller_creates_closes_and_cancels_turns() {
    let recording = Arc::new(RecordingController::default());
    let controller: Arc<dyn SessionController> = recording.clone();
    let issuer = OperationIdIssuer::new();

    let mut metadata = BTreeMap::new();
    metadata.insert("origin".to_string(), "unit-test".to_string());
    let (operation, operation_id) = root_operation(&issuer);
    let created = poll_ready(controller.create_session(
        operation,
        Some("demo".to_string()),
        vec!["tag".to_string()],
        metadata,
        None,
        Some("writer".to_string()),
    ))
    .expect("create session");
    assert_eq!(created.operation_id, operation_id);
    assert_eq!(created.outcome.workspace_trust_summary, "none");
    let created = created.outcome.meta;
    assert_eq!(created.session_id, SessionId::new("session-created"));
    assert_eq!(created.title.as_deref(), Some("demo"));
    assert_eq!(*recording.created.lock().expect("created lock"), 1);
    assert_eq!(
        recording
            .created_roles
            .lock()
            .expect("created roles lock")
            .as_slice(),
        &[Some("writer".to_string())]
    );
    assert!(
        controller.available_main_roles().is_empty(),
        "the default main-role catalog is empty"
    );
    assert!(poll_ready(controller.list_active_sessions()).expect("list").is_empty());

    let (operation, operation_id) = root_operation(&issuer);
    let closed = poll_ready(controller.close_session(
        operation,
        &created.session_id,
        "done".to_string(),
    ))
    .expect("close session");
    assert_eq!(closed.operation_id, operation_id);
    assert!(closed.outcome.closed);
    assert_eq!(
        recording.closed.lock().expect("closed lock").as_slice(),
        &[("session-created".to_string(), "done".to_string())]
    );

    let turn_id = TurnId::new("turn-1");
    let (operation, operation_id) = root_operation(&issuer);
    let cancelled = poll_ready(controller.cancel_turn(
        operation,
        &created.session_id,
        Some(&turn_id),
    ))
    .expect("cancel specific turn");
    assert_eq!(cancelled.operation_id, operation_id);
    assert!(cancelled.outcome.accepted);
    let (operation, operation_id) = root_operation(&issuer);
    let cancelled = poll_ready(controller.cancel_turn(operation, &created.session_id, None))
        .expect("cancel active turn");
    assert_eq!(cancelled.operation_id, operation_id);
    assert!(cancelled.outcome.accepted);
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
    let (operation, operation_id) = root_operation(&OperationIdIssuer::new());

    let attached = poll_ready(controller.attach_session(operation, &stored))
        .expect("attach stored session");
    assert_eq!(attached.operation_id, operation_id);
    assert_eq!(attached.outcome.session_id, stored);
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
fn session_controller_direct_results_keep_typed_outcomes_and_operation_ids() {
    let controller: Arc<dyn SessionController> = Arc::new(RecordingController::default());
    let issuer = OperationIdIssuer::new();
    let session_id = SessionId::new("session-1");

    let metadata = BTreeMap::from([(
        "origin".to_string(),
        Some("unit-test".to_string()),
    )]);
    let (operation, operation_id) = root_operation(&issuer);
    let updated = poll_ready(controller.update_session_metadata(
        operation,
        &session_id,
        metadata.clone(),
    ))
    .expect("update metadata");
    assert_eq!(updated.operation_id, operation_id);
    assert_eq!(
        updated.outcome.metadata,
        BTreeMap::from([("origin".to_string(), "unit-test".to_string())])
    );

    let primary = ModelSpec {
        provider: "openai".to_string(),
        model: "gpt-4o".to_string(),
        thinking_level: None,
    };
    let (operation, operation_id) = root_operation(&issuer);
    let patched = poll_ready(controller.patch_session_model(
        operation,
        &session_id,
        SessionModelPatch {
            primary: ModelFieldPatch::Set(primary.clone()),
            fallbacks: ModelFieldPatch::Preserve,
        },
    ))
    .expect("patch primary model");
    assert_eq!(patched.operation_id, operation_id);
    assert!(patched.outcome.changed);
    assert_eq!(
        SessionModelConfig::from_metadata(&patched.outcome.meta.metadata)
            .expect("patched model metadata")
            .primary,
        Some(primary)
    );

    let (operation, operation_id) = root_operation(&issuer);
    let deleted = poll_ready(controller.delete_session_confirmed(operation, &session_id))
        .expect("delete session");
    assert_eq!(deleted.operation_id, operation_id);
    assert_eq!(deleted.outcome.session_id, session_id);
    assert_eq!(deleted.outcome.status, SessionDeleteStatus::Deleted);
    assert!(!deleted.outcome.was_live);

    let (operation, operation_id) = root_operation(&issuer);
    let turn_id = TurnId::new("turn-1");
    let completed = poll_ready(controller.submit_turn_and_wait(
        operation,
        &session_id,
        turn_id,
        "input".to_string(),
        Vec::new(),
        "frontend-test".to_string(),
        None,
    ))
    .expect("submit turn");
    assert_eq!(completed.operation_id, operation_id);
    assert_eq!(completed.outcome.turn.operation_id, Some(operation_id));
    assert_eq!(completed.outcome.workspace_trust_summary, None);
}

#[test]
fn session_create_and_turn_submit_results_carry_direct_only_summaries() {
    let session_meta = meta(&SessionId::new("session-trust"));
    assert!(!serde_json::to_value(&session_meta)
        .expect("serialize SessionMeta")
        .as_object()
        .expect("SessionMeta map")
        .contains_key("workspace_trust_summary"));

    let created = SessionCreateResult {
        meta: session_meta.clone(),
        workspace_trust_summary: "none".to_string(),
    };
    let created_value = serde_json::to_value(&created).expect("serialize SessionCreateResult");
    assert_eq!(created_value.get("meta"), Some(&serde_json::to_value(&session_meta).expect("serialize meta")));
    assert_eq!(created_value.get("workspace_trust_summary"), Some(&json!("none")));
    assert_eq!(
        serde_json::from_value::<SessionCreateResult>(created_value).expect("deserialize SessionCreateResult"),
        created
    );

    let turn = TurnCompletedEvent {
        session_id: session_meta.session_id.clone(),
        agent_id: AgentId::new("agent-root"),
        turn_id: TurnId::new("turn-trust"),
        status: TurnCompletionStatus::Completed,
        final_content: Some("done".to_string()),
        error: None,
        total_usage: TokenUsage::default(),
        turn_metrics: None,
        operation_id: None,
    };
    assert!(!serde_json::to_value(&turn)
        .expect("serialize TurnCompletedEvent")
        .as_object()
        .expect("TurnCompletedEvent map")
        .contains_key("workspace_trust_summary"));

    let auto_created = TurnSubmitResult {
        turn: turn.clone(),
        workspace_trust_summary: Some("trusted".to_string()),
    };
    let auto_value = serde_json::to_value(&auto_created).expect("serialize auto-created TurnSubmitResult");
    assert_eq!(auto_value.get("workspace_trust_summary"), Some(&json!("trusted")));
    assert_eq!(auto_value.get("turn"), Some(&serde_json::to_value(&turn).expect("serialize turn")));
    assert_eq!(
        serde_json::from_value::<TurnSubmitResult>(auto_value).expect("deserialize TurnSubmitResult"),
        auto_created
    );

    let existing = TurnSubmitResult {
        turn,
        workspace_trust_summary: None,
    };
    let existing_value = serde_json::to_value(&existing).expect("serialize existing TurnSubmitResult");
    assert!(existing_value
        .as_object()
        .expect("TurnSubmitResult map")
        .get("workspace_trust_summary")
        .is_none());
    assert_eq!(
        serde_json::from_value::<TurnSubmitResult>(existing_value).expect("deserialize TurnSubmitResult"),
        existing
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
    assert_eq!(
        controller.live_status_paths(&session_id),
        None,
        "default synchronous live-status paths capture is absent"
    );

    let (operation, _) = root_operation(&OperationIdIssuer::new());
    let retry_error = poll_ready(controller.retry_turn(
        operation,
        &session_id,
        TurnId::new("turn-retry"),
        "frontend-test".to_string(),
    ))
    .expect_err("default retry_turn is unsupported");
    assert!(matches!(
        retry_error,
        CoreError::External { extension, message }
            if extension == "session_controller" && message == "retry_turn is unsupported"
    ));
}

#[test]
fn session_controller_metadata_update_returns_the_correlated_result() {
    let controller: Arc<dyn SessionController> = Arc::new(RecordingController::default());
    let session_id = SessionId::new("session-1");
    let metadata = BTreeMap::from([(
        "origin".to_string(),
        Some("unit-test".to_string()),
    )]);
    let (operation, operation_id) = root_operation(&OperationIdIssuer::new());

    let updated = poll_ready(controller.update_session_metadata(operation, &session_id, metadata.clone()))
        .expect("metadata update");

    assert_eq!(updated.operation_id, operation_id);
    assert_eq!(
        updated.outcome.metadata,
        BTreeMap::from([("origin".to_string(), "unit-test".to_string())])
    );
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

    let call = tool_call("call-spawn", "spawn_subagent");
    let handle = ToolPresentationHandle::new(ToolPresentation::running(
        SessionId::new("session-1"),
        AgentId::new("agent-1"),
        TurnId::new("turn-1"),
        "exec-spawn".to_string(),
        None,
        true,
        &call,
    ));
    let presented = poll_ready(spawner.run_subagent_presented(
        &scope,
        None,
        spec("presented docs"),
        handle.clone(),
    ))
    .expect("presented single run delegates");
    assert_eq!(presented.child_agent_id, AgentId::new("child-single"));
    assert_eq!(presented.output, "presented docs");

    for launched in [
        poll_ready(spawner.run_builtin_subagent(&scope, None, spec("builtin docs")))
            .expect("builtin spawn default delegates"),
        poll_ready(spawner.run_custom_subagent(&scope, None, spec("custom docs")))
            .expect("custom spawn default delegates"),
    ] {
        assert_eq!(launched.child_agent_id, AgentId::new("child-single"));
    }
    let presented_builtin = poll_ready(spawner.run_builtin_subagent_presented(
        &scope,
        None,
        spec("presented builtin"),
        handle.clone(),
    ))
    .expect("presented builtin default delegates");
    assert_eq!(presented_builtin.output, "presented builtin");
    let presented_custom = poll_ready(spawner.run_custom_subagent_presented(
        &scope,
        None,
        spec("presented custom"),
        handle,
    ))
    .expect("presented custom default delegates");
    assert_eq!(presented_custom.output, "presented custom");

    let resume = SubagentResume {
        agent_id: AgentId::new("child-single"),
        task: Some("continue".to_string()),
        allow_builtin: true,
        allow_custom: false,
    };
    let resume_error = poll_ready(spawner.resume_subagent(&scope, None, resume.clone()))
        .expect_err("default resume is unsupported");
    assert!(matches!(
        resume_error,
        CoreError::External { extension, .. } if extension == "rcode-protocol"
    ));
    let presented_resume_error = poll_ready(spawner.resume_subagent_presented(
        &scope,
        None,
        resume,
        ToolPresentationHandle::new(ToolPresentation::running(
            SessionId::new("session-1"),
            AgentId::new("agent-1"),
            TurnId::new("turn-1"),
            "exec-resume".to_string(),
            None,
            true,
            &tool_call("call-resume", "resume_subagent"),
        )),
    ))
    .expect_err("presented resume default delegates to unsupported");
    assert!(matches!(
        presented_resume_error,
        CoreError::External { extension, .. } if extension == "rcode-protocol"
    ));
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

fn status_declaration(key: &'static str, demand: StatusValueDemand) -> StatusVariableDeclaration {
    StatusVariableDeclaration {
        key,
        description: "test status item",
        kind: StatusValueKind::Text,
        demand,
    }
}

struct StubStatusBarItemProvider {
    declaration: StatusVariableDeclaration,
    value: Option<&'static str>,
}

impl StatusBarItemProvider for StubStatusBarItemProvider {
    fn declaration(&self) -> StatusVariableDeclaration {
        self.declaration
    }

    fn value(&self, input: &StatusDisplayInput<'_>) -> Option<String> {
        assert_eq!(
            input.session_id.map(|id| id.0.as_str()),
            Some("session-1")
        );
        self.value.map(|value| value.to_string())
    }
}

struct RegisterDuringValueStatusBarItemProvider {
    registry: Weak<StatusBarRegistry>,
    registered: AtomicBool,
}

impl StatusBarItemProvider for RegisterDuringValueStatusBarItemProvider {
    fn declaration(&self) -> StatusVariableDeclaration {
        status_declaration("registrar", StatusValueDemand::default())
    }

    fn value(&self, input: &StatusDisplayInput<'_>) -> Option<String> {
        assert_eq!(
            input.session_id.map(|id| id.0.as_str()),
            Some("session-1")
        );
        if !self.registered.swap(true, Ordering::SeqCst) {
            self.registry
                .upgrade()
                .expect("status registry remains alive")
                .register(Arc::new(StubStatusBarItemProvider {
                    declaration: status_declaration("added", StatusValueDemand::default()),
                    value: Some("visible"),
                }))
                .expect("provider can register during value lookup");
        }
        Some("registered".to_string())
    }
}

#[test]
fn status_bar_registry_declares_selects_and_projects_registered_items() {
    let session_id = SessionId::new("session-1");
    let input = StatusDisplayInput {
        session_id: Some(&session_id),
        ..StatusDisplayInput::default()
    };
    let registry = StatusBarRegistry::new();
    let default_registry = StatusBarRegistry::default();

    assert!(registry.declarations().is_empty());
    assert!(default_registry.declarations().is_empty());
    assert!(registry.select(["{alpha}"]).declarations().is_empty());
    assert!(registry.select(["{alpha}"]).values(&input).is_empty());

    for (key, value, demand) in [
        (
            "zeta",
            Some(""),
            StatusValueDemand {
                paths: true,
                ..StatusValueDemand::default()
            },
        ),
        ("middle", None, StatusValueDemand::default()),
        (
            "alpha",
            Some("ready"),
            StatusValueDemand {
                turn_metrics_summary: true,
                ..StatusValueDemand::default()
            },
        ),
    ] {
        registry
            .register(Arc::new(StubStatusBarItemProvider {
                declaration: status_declaration(key, demand),
                value,
            }))
            .expect("unique status bar item key must register");
    }

    assert!(matches!(
        registry.register(Arc::new(StubStatusBarItemProvider {
            declaration: status_declaration("alpha", StatusValueDemand::default()),
            value: Some("duplicate"),
        })),
        Err(CoreError::External { extension, .. }) if extension == "rcode-protocol"
    ));

    let declarations = registry.declarations();
    assert_eq!(
        declarations
            .iter()
            .map(|declaration| declaration.key)
            .collect::<Vec<_>>(),
        vec!["alpha", "middle", "zeta"]
    );

    let selection = registry.select([
        "{zeta|compact}",
        "{alpha|percent}",
        "{middle}",
        "{unknown|hidden}",
        "literal {bold}",
    ]);
    assert_eq!(
        selection
            .declarations()
            .iter()
            .map(|declaration| declaration.key)
            .collect::<Vec<_>>(),
        vec!["alpha", "middle", "zeta"]
    );
    assert_eq!(
        selection.demand(),
        StatusValueDemand {
            turn_metrics_summary: true,
            paths: true,
            ..StatusValueDemand::default()
        }
    );
    let values = selection.values(&input);
    assert_eq!(
        values.keys().map(String::as_str).collect::<Vec<_>>(),
        vec!["alpha", "zeta"]
    );
    assert_eq!(values.get("alpha").map(String::as_str), Some("ready"));
    assert_eq!(values.get("zeta").map(String::as_str), Some(""));
    assert!(!values.contains_key("middle"));
}

#[test]
fn status_bar_registry_provider_can_register_another_item_during_value_lookup() {
    let session_id = SessionId::new("session-1");
    let registry = Arc::new(StatusBarRegistry::new());
    registry
        .register(Arc::new(RegisterDuringValueStatusBarItemProvider {
            registry: Arc::downgrade(&registry),
            registered: AtomicBool::new(false),
        }))
        .expect("unique registration provider key");

    let selection = registry.select(["{registrar}"]);
    let query_session_id = session_id.clone();
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    let query = std::thread::spawn(move || {
        let input = StatusDisplayInput {
            session_id: Some(&query_session_id),
            ..StatusDisplayInput::default()
        };
        let values = selection.values(&input);
        send.send(values).expect("test receiver remains connected");
    });

    let first_values = receive
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("provider registration during value lookup completes");
    query.join().expect("status query thread completes");
    assert_eq!(
        first_values.get("registrar").map(String::as_str),
        Some("registered")
    );
    assert!(!first_values.contains_key("added"));

    let subsequent = registry.select(["{registrar}", "{added}"]);
    let subsequent_values = subsequent.values(&StatusDisplayInput {
        session_id: Some(&session_id),
        ..StatusDisplayInput::default()
    });
    assert_eq!(
        subsequent_values.get("added").map(String::as_str),
        Some("visible")
    );
    assert_eq!(
        subsequent_values.get("registrar").map(String::as_str),
        Some("registered")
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
        response_ledger: false,
        intervals: Vec::new(),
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
        poll_ready(controller.load_turn_status(&session_id, "record-1", None))
            .expect("unsupported controller status lookup returns none"),
        None
    );
    assert_eq!(
        poll_ready(controller.load_turn_status(&session_id, "record-1", Some(0)))
            .expect("unsupported controller selected status lookup returns none"),
        None
    );
    assert_eq!(
        poll_ready(controller.load_session_replay(&session_id, 2_000))
            .expect("unsupported session replay returns none"),
        None
    );
    assert_eq!(
        poll_ready(controller.list_subagents(&session_id))
            .expect("unsupported child listing returns none"),
        None
    );
    assert_eq!(
        poll_ready(controller.inspect_subagent(
            &session_id,
            &AgentId::new("agent-child")
        ))
        .expect("unsupported child inspection returns none"),
        None
    );
    assert_eq!(
        poll_ready(controller.list_tool_presentations(
            &session_id,
            None,
            TOOL_PRESENTATION_PAGE_DEFAULT_LIMIT
        ))
        .expect("unsupported tool presentation list returns none"),
        None
    );
    assert_eq!(
        poll_ready(controller.view_tool_presentation(
            &session_id,
            "exec-1",
            0,
            TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT
        ))
        .expect("unsupported tool presentation view returns none"),
        None
    );
}

#[test]
fn turn_status_default_projects_only_one_exact_journal_row() {
    let session_id = SessionId::new("session-status");
    let record = TurnMetricsRecord {
        record_id: "record-1".to_string(),
        parent_record_id: Some("parent-1".to_string()),
        agent_id: AgentId::new("agent-root"),
        turn_id: TurnId::new("turn-1"),
        status: TurnCompletionStatus::Failed,
        completed_at_ms: 99,
        duration_ms: 999,
        totals: TurnMetricsTotals::default(),
        response_ledger: false,
        intervals: vec![
            TurnInterval {
                record_id: "record-1".to_string(),
                index: 0,
                tool_execution_id: Some("exec-1".to_string()),
                duration_ms: 10,
                completed_at_ms: 20,
                totals: TurnMetricsTotals::default(),
            },
            TurnInterval {
                record_id: "record-1".to_string(),
                index: 1,
                tool_execution_id: None,
                duration_ms: 30,
                completed_at_ms: 50,
                totals: TurnMetricsTotals::default(),
            },
        ],
    };
    assert!(record.validate_intervals().is_ok());
    let view = TurnMetricsView::from(record);

    let supported = Arc::new(RecordingController::default());
    *supported
        .metrics_by_record_ids
        .lock()
        .expect("metrics result lock") = Some(vec![view.clone()]);
    let controller: Arc<dyn SessionController> = supported.clone();

    let latest = poll_ready(controller.load_turn_status(&session_id, "record-1", None))
        .expect("supported controller status lookup succeeds")
        .expect("exact row projects the latest interval");
    assert_eq!(latest, view.select_interval(None).expect("latest selection"));
    assert_eq!(latest.record.duration_ms, 30);
    assert_eq!(latest.record.completed_at_ms, 50);
    assert!(latest.record.intervals.is_empty());

    let first = poll_ready(controller.load_turn_status(&session_id, "record-1", Some(0)))
        .expect("supported controller selected lookup succeeds")
        .expect("exact row projects the selected interval");
    assert_eq!(first, view.select_interval(Some(0)).expect("first selection"));
    assert_eq!(first.record.duration_ms, 10);
    assert_eq!(first.record.completed_at_ms, 20);

    assert_eq!(
        poll_ready(controller.load_turn_status(&session_id, "record-1", Some(2)))
            .expect("missing selected interval is absent"),
        None
    );
    assert_eq!(
        supported
            .metrics_record_id_requests
            .lock()
            .expect("metrics request lock")
            .last()
            .expect("status lookup requested exact record ID")
            .as_slice(),
        &["record-1".to_string()]
    );

    let unsupported = Arc::new(RecordingController::default());
    let unsupported_controller: Arc<dyn SessionController> = unsupported.clone();
    assert_eq!(
        poll_ready(unsupported_controller.load_turn_status(&session_id, "record-1", None))
            .expect("unsupported status lookup returns none"),
        None
    );
    assert_eq!(
        unsupported
            .metrics_record_id_requests
            .lock()
            .expect("metrics request lock")
            .as_slice(),
        &[vec!["record-1".to_string()]]
    );

    let legacy_record = {
        let mut record = view.record.clone();
        record.intervals = Vec::new();
        record.duration_ms = 77;
        record
    };
    let legacy = TurnMetricsView::from(legacy_record);

    for configured in [
        Some(vec![]),
        Some(vec![view.clone(), view.clone()]),
        Some(vec![{
            let mut other = view.clone();
            other.record.record_id = "record-2".to_string();
            other
        }]),
        Some(vec![legacy.clone()]),
    ] {
        let recording = Arc::new(RecordingController::default());
        *recording
            .metrics_by_record_ids
            .lock()
            .expect("metrics result lock") = configured.clone();
        let controller: Arc<dyn SessionController> = recording;
        let defaulted = poll_ready(controller.load_turn_status(&session_id, "record-1", None))
            .expect("status lookup succeeds");
        if configured
            .as_ref()
            .is_some_and(|views| views.len() == 1 && views[0].record.record_id == "record-1")
        {
            assert_eq!(defaulted, Some(legacy.clone()));
        } else {
            assert_eq!(
                defaulted, None,
                "zero, duplicate, or mismatched rows do not project"
            );
        }
        assert_eq!(
            poll_ready(controller.load_turn_status(&session_id, "record-1", Some(0)))
                .expect("selected status lookup succeeds"),
            None
        );
    }
}

#[test]
fn turn_status_response_ledger_rejects_new_empty_fallback_and_keeps_selected_response() {
    let session_id = SessionId::new("session-ledger-status");
    let totals = |completed_responses, input, output| TurnMetricsTotals {
        completed_responses,
        input_tokens: TurnMetricCount {
            known_sum: input,
            reported_responses: completed_responses,
            overflowed: false,
        },
        output_tokens: TurnMetricCount {
            known_sum: output,
            reported_responses: completed_responses,
            overflowed: false,
        },
        ..TurnMetricsTotals::default()
    };
    let record = TurnMetricsRecord {
        record_id: "record-1".to_string(),
        parent_record_id: None,
        agent_id: AgentId::new("agent-root"),
        turn_id: TurnId::new("turn-1"),
        status: TurnCompletionStatus::Failed,
        completed_at_ms: 99,
        duration_ms: 999,
        totals: totals(2, 3, 2),
        response_ledger: true,
        intervals: vec![
            TurnInterval {
                record_id: "record-1".to_string(),
                index: 0,
                tool_execution_id: Some("exec-1".to_string()),
                duration_ms: 10,
                completed_at_ms: 20,
                totals: totals(1, 1, 1),
            },
            TurnInterval {
                record_id: "record-1".to_string(),
                index: 1,
                tool_execution_id: None,
                duration_ms: 30,
                completed_at_ms: 50,
                totals: totals(1, 2, 1),
            },
        ],
    };
    assert!(record.validate_intervals().is_ok());
    let view = TurnMetricsView::from(record);
    let supported = Arc::new(RecordingController::default());
    *supported
        .metrics_by_record_ids
        .lock()
        .expect("metrics result lock") = Some(vec![view.clone()]);
    let controller: Arc<dyn SessionController> = supported.clone();

    let latest = poll_ready(controller.load_turn_status(&session_id, "record-1", None))
        .expect("status lookup succeeds")
        .expect("latest response interval");
    assert_eq!(latest.record.status, TurnCompletionStatus::Completed);
    assert!(latest.record.response_ledger);
    assert_eq!(latest.record.duration_ms, 30);
    assert_eq!(latest.record.completed_at_ms, 50);
    assert_eq!(latest.record.totals, totals(1, 2, 1));
    assert_eq!(latest.total_tokens, Some(3));
    assert!(latest.record.intervals.is_empty());

    let first = poll_ready(controller.load_turn_status(&session_id, "record-1", Some(0)))
        .expect("selected status lookup succeeds")
        .expect("first response interval");
    assert_eq!(first.record.status, TurnCompletionStatus::Completed);
    assert_eq!(first.record.totals, totals(1, 1, 1));
    assert_eq!(first.total_tokens, Some(2));

    assert_eq!(
        poll_ready(controller.load_turn_status(&session_id, "record-1", Some(2)))
            .expect("missing selected interval is absent"),
        None
    );

    let mut empty_record = view.record.clone();
    empty_record.intervals.clear();
    let empty_new = TurnMetricsView::from(empty_record);
    *supported
        .metrics_by_record_ids
        .lock()
        .expect("metrics result lock") = Some(vec![empty_new]);
    assert_eq!(
        poll_ready(controller.load_turn_status(&session_id, "record-1", None))
            .expect("new empty ledger lookup succeeds"),
        None,
        "a response-ledger row with no intervals never falls back to execution totals"
    );
    assert_eq!(
        poll_ready(controller.load_turn_status(&session_id, "record-1", Some(0)))
            .expect("new empty ledger index lookup succeeds"),
        None
    );
}

#[test]
fn status_templates_use_defaults_only_for_missing_fields() {
    let defaults = &["{session}", "config v{config_version}"];
    assert_eq!(DEFAULT_TOP_STATUS_TEMPLATE, &["{session}"][..]);
    assert_eq!(
        DEFAULT_BOTTOM_STATUS_TEMPLATE,
        &[
            "{turn_status}",
            "{background_busy_count|hide_zero} background busy",
            "{model}",
            "config v{config_version}",
            "cache rate {cache_rate|percent}"
        ][..]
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

#[test]
fn session_controller_injection_methods_default_to_unsupported() {
    let controller: Arc<dyn SessionController> = Arc::new(RecordingController::default());
    let session_id = SessionId::new("session-inject");
    let target = InjectionTarget {
        session_id: session_id.clone(),
        agent_id: AgentId::new("agent-root"),
        execution_id: "execution-1".to_string(),
    };
    let request = InjectionRequest {
        role: InjectionRole::User,
        content: "next".to_string(),
        timeout_ms: None,
    };

    for error in [
        poll_ready(controller.list_injection_targets(&session_id))
            .expect_err("default injection target listing is unsupported"),
        poll_ready(controller.list_injections(&target))
            .expect_err("default injection listing is unsupported"),
    ] {
        assert!(matches!(
            error,
            CoreError::External { extension, message }
                if extension == "session_controller"
                    && (message == "list_injection_targets is unsupported"
                        || message == "list_injections is unsupported")
        ));
    }

    let issuer = OperationIdIssuer::new();
    let (operation, _) = root_operation(&issuer);
    let enqueue_error = poll_ready(controller.enqueue_injection(
        operation,
        &target,
        request.clone(),
    ))
    .expect_err("default single enqueue is unsupported");
    assert!(matches!(
        enqueue_error,
        CoreError::External { extension, message }
            if extension == "session_controller"
                && message == "enqueue_injection is unsupported"
    ));

    let (operation, _) = root_operation(&issuer);
    let batch_error = poll_ready(controller.enqueue_injections(
        operation,
        &target,
        vec![request],
    ))
    .expect_err("default batch enqueue is unsupported");
    assert!(matches!(
        batch_error,
        CoreError::External { extension, message }
            if extension == "session_controller"
                && message == "enqueue_injections is unsupported"
    ));

    let (operation, _) = root_operation(&issuer);
    let pop_error = poll_ready(controller.pop_injection(
        operation,
        &target,
        InjectionRole::User,
    ))
    .expect_err("default pop is unsupported");
    assert!(matches!(
        pop_error,
        CoreError::External { extension, message }
            if extension == "session_controller"
                && message == "pop_injection is unsupported"
    ));

    let (operation, _) = root_operation(&issuer);
    let remove_error = poll_ready(controller.remove_injection(
        operation,
        &target,
        "injection-1",
    ))
    .expect_err("default remove is unsupported");
    assert!(matches!(
        remove_error,
        CoreError::External { extension, message }
            if extension == "session_controller"
                && message == "remove_injection is unsupported"
    ));
}

struct PositionalSystemProvider;

#[async_trait]
impl LlmProvider for PositionalSystemProvider {
    fn id(&self) -> &str {
        "positional-system"
    }

    fn positional_system_injection(&self) -> bool {
        true
    }

    async fn complete(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::External {
            extension: "protocol-test".to_string(),
            message: "unused provider method".to_string(),
        })
    }

    async fn stream(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::External {
            extension: "protocol-test".to_string(),
            message: "unused provider method".to_string(),
        })
    }
}

#[test]
fn llm_provider_positional_system_injection_capability_defaults_false() {
    let legacy: Arc<dyn LlmProvider> = Arc::new(StubProvider);
    assert!(!legacy.positional_system_injection());
    let positional: Arc<dyn LlmProvider> = Arc::new(PositionalSystemProvider);
    assert!(positional.positional_system_injection());
}

fn private_result(id: &str, text: &str) -> PrivateToolResult {
    PrivateToolResult {
        id: id.to_string(),
        agent_id: AgentId::new("session-private.agent-0"),
        execution_id: Some("exec-1".to_string()),
        tool: "shell".to_string(),
        text: text.to_string(),
        complete: true,
    }
}

#[test]
fn private_tool_result_contract_validates_limits_and_round_trips() {
    assert_eq!(PRIVATE_RESULT_MAX_BYTES, 8 * 1024 * 1024);
    assert_eq!(PRIVATE_RESULTS_MAX_BYTES, 64 * 1024 * 1024);

    let valid = private_result("amber-coral-finch", "output");
    valid.validate().expect("valid private tool result");
    let encoded = serde_json::to_value(&valid).expect("serialize private result");
    let decoded: PrivateToolResult =
        serde_json::from_value(encoded).expect("deserialize private result");
    assert_eq!(decoded, valid);

    for id in [
        "",
        "amber-coral",
        "amber-coral-finch-extra",
        "Amber-Coral-Finch",
        "amber_coral_finch",
        "amber-coral-",
        "-amber-coral",
        "amber--coral",
        "amber-coral-finch/x",
        "amber-coral-finch ",
    ] {
        let mut result = valid.clone();
        result.id = id.to_string();
        assert!(result.validate().is_err(), "id {id:?} must be rejected");
    }

    let mut empty_agent = valid.clone();
    empty_agent.agent_id = AgentId::new("");
    assert!(empty_agent.validate().is_err());

    let mut empty_tool = valid.clone();
    empty_tool.tool.clear();
    assert!(empty_tool.validate().is_err());

    let mut empty_execution = valid.clone();
    empty_execution.execution_id = Some(String::new());
    assert!(empty_execution.validate().is_err());

    let mut empty_text = valid.clone();
    empty_text.text.clear();
    assert!(empty_text.validate().is_err());
}

struct ProtocolPrivateResultAccess;

#[async_trait]
impl PrivateResultAccess for ProtocolPrivateResultAccess {
    async fn capture(
        &self,
        _scope: &Scope,
        _tool: &str,
        _text: String,
        _complete: bool,
    ) -> CoreResult<String> {
        Ok("amber-coral-finch".to_string())
    }

    async fn recall(&self, _scope: &Scope, id: &str) -> CoreResult<PrivateToolResult> {
        Ok(private_result(id, "output"))
    }
}

#[test]
fn private_result_access_is_dyn_compatible_and_session_lease_defaults_are_unsupported() {
    let access: Arc<dyn PrivateResultAccess> = Arc::new(ProtocolPrivateResultAccess);
    let scope = new_scope();
    let id = poll_ready(access.capture(&scope, "shell", "output".to_string(), true))
        .expect("capture through trait object");
    assert_eq!(
        poll_ready(access.recall(&scope, &id))
            .expect("recall through trait object")
            .id,
        "amber-coral-finch"
    );

    let store: Arc<dyn SessionStore> = Arc::new(MemoryStore::default());
    let session_id = SessionId::new("session-private-results");
    poll_ready(store.create_session(meta(&session_id))).expect("create session");
    let lease = poll_ready(store.lease_session(&session_id)).expect("lease session");
    let result = private_result("amber-coral-finch", "output");
    let put_error = poll_ready(lease.put_private_result(&result))
        .expect_err("unsupported private result put");
    assert!(matches!(
        put_error,
        CoreError::External { extension, .. } if extension == "session_store"
    ));
    let get_error = poll_ready(lease.get_private_result("amber-coral-finch"))
        .expect_err("unsupported private result get");
    assert!(matches!(
        get_error,
        CoreError::External { extension, .. } if extension == "session_store"
    ));
}
