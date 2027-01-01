//! `AGT-ACC-43`, PROTO-API-04/05: real runtime turn planning regressions for scoped native
//! tool selection transitions, accepted-version provenance, and safe vs retained ledgers across
//! compaction/rollover projections.

mod common;

use async_trait::async_trait;
use common::{
    as_executor, ok_results, text_response, tool_call, tool_response, within, FakeExecutor,
    FakeProvider, Harness, NamedTool, Respond,
};
use rcode_agent_runtime::{AgentRuntimeConfig, TimeContextMode};
use rcode_core::{CoreError, CoreResult, HookOutcome, Scope};
use rcode_protocol::{
    active_tool_history_start, hooks, keys, topics, ContextExecution, ContextManager,
    ContextProjection, ContextStatus, DeferredToolDeclaration, DeferredToolOwnerToken,
    DeferredToolMode, DeferredToolPresentationPolicy, DeferredToolSet, DialogMessage,
    ImageAttachment, ImageInput, LlmEventStream, LlmProvider, LlmRequest, LlmResponse,
    ModelSpec, NativeCompaction, NativeContinuationCapability, NativeContinuationDialect,
    NativeToolAppendCapability, NativeToolSelections, ProjectedNativeToolSet,
    ProviderContinuation, Role, SessionId, Tool, ToolCallRequest, ToolDefinition, ToolRegistry,
    WorkspacePolicy, NATIVE_COMPACTION_KEY, PROVIDER_CONTINUATION_KEY, VOLATILE_TAIL_KEY,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

fn config() -> AgentRuntimeConfig {
    AgentRuntimeConfig {
        default_provider: "fake".to_string(),
        default_model: "model-a".to_string(),
        stream_responses: false,
        max_retries: 0,
        time_context: TimeContextMode::Off,
        ..AgentRuntimeConfig::default()
    }
}

fn is_volatile(message: &DialogMessage) -> bool {
    message
        .extra
        .get(VOLATILE_TAIL_KEY)
        .and_then(serde_json::Value::as_bool)
        == Some(true)
}

fn canonical_messages(request: &LlmRequest) -> Vec<&DialogMessage> {
    request
        .messages
        .iter()
        .filter(|message| !is_volatile(message))
        .collect()
}

fn canonical_message_count(messages: &[DialogMessage]) -> usize {
    let mut end = messages.len();
    while end > 0 && is_volatile(&messages[end - 1]) {
        end -= 1;
    }
    end
}

fn last_canonical_is_user(request: &LlmRequest, content: &str) -> bool {
    canonical_messages(request)
        .last()
        .is_some_and(|message| message.role == Role::User && message.content == content)
}

fn tail_contains(request: &LlmRequest, needle: &str) -> bool {
    request
        .messages
        .iter()
        .filter(|message| is_volatile(message))
        .any(|message| message.content.contains(needle))
}

fn hex_digest(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut encoded = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        write!(&mut encoded, "{byte:02x}").expect("write SHA-256 hex");
    }
    encoded
}

fn plain_prefix_digest(request: &LlmRequest, prefix_len: usize) -> CoreResult<String> {
    let bytes = rcode_protocol::native_continuation_prefix_bytes(request, prefix_len)
        .map_err(|error| CoreError::Config(format!("native prefix serialization failed: {error:?}")))?;
    Ok(hex_digest(&bytes))
}

fn response_prefix_digest(request: &LlmRequest) -> CoreResult<String> {
    let count = canonical_message_count(&request.messages);
    let mut probe = request.clone();
    probe.messages.truncate(count);
    let bytes = rcode_protocol::native_continuation_replay_prefix_bytes(&probe, count)
        .map_err(|error| CoreError::Config(format!("native replay prefix serialization failed: {error:?}")))?;
    Ok(hex_digest(&bytes))
}

fn attach_continuation(
    response: &mut LlmResponse,
    request: &LlmRequest,
    capability: &NativeContinuationCapability,
) -> CoreResult<()> {
    let continuation = ProviderContinuation {
        version: 1,
        provider: request.provider.clone(),
        model: request.model.clone(),
        dialect: capability.dialect,
        scope: capability.scope.clone(),
        payload: serde_json::json!({ "opaque": ["wire", 1] }),
        prefix: response_prefix_digest(request)?,
    };
    response.message.extra.insert(
        PROVIDER_CONTINUATION_KEY.to_string(),
        serde_json::to_value(continuation)
            .map_err(|error| CoreError::Config(format!("continuation serialization failed: {error}")))?,
    );
    Ok(())
}

fn deferred_definition(name: &str, description: &str) -> ToolDefinition {
    ToolDefinition {
        name: name.to_string(),
        description: description.to_string(),
        parameters: Vec::new(),
        raw_json_schema: None,
    }
}

struct DeferredStubTool {
    definition: ToolDefinition,
}

#[async_trait]
impl Tool for DeferredStubTool {
    fn definition(&self) -> ToolDefinition {
        self.definition.clone()
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _args: serde_json::Map<String, serde_json::Value>,
    ) -> CoreResult<String> {
        Ok("ok".to_string())
    }
}

fn make_declaration(definition: ToolDefinition) -> DeferredToolDeclaration {
    let tool: Arc<dyn Tool> = Arc::new(DeferredStubTool {
        definition: definition.clone(),
    });
    DeferredToolDeclaration::new(tool, definition).expect("construct deferred declaration")
}

fn install_deferred(
    root: &Scope,
    tools: &Arc<ToolRegistry>,
    deferred: &DeferredToolSet,
    token_slot: &Arc<Mutex<Option<DeferredToolOwnerToken>>>,
    definitions: Vec<ToolDefinition>,
) {
    root.set_local(&keys::TOOL_DEFERRED, deferred.clone());
    let owner = deferred.create_owner();
    let declarations = definitions.into_iter().map(make_declaration).collect();
    let token = deferred
        .replace_owner(tools, &owner, declarations)
        .expect("publish deferred declarations");
    *token_slot.lock().unwrap() = Some(token);
}

struct FixedPolicy(DeferredToolMode);

impl DeferredToolPresentationPolicy for FixedPolicy {
    fn tool_mode(&self, _deferred_name: &str) -> DeferredToolMode {
        self.0
    }

    fn always_show_schema(&self) -> bool {
        false
    }
}

struct PlanningProvider {
    inner: Arc<FakeProvider>,
    continuation: Option<NativeContinuationCapability>,
    append: Option<NativeToolAppendCapability>,
    reject_compaction_with_ledger: bool,
}

#[async_trait]
impl LlmProvider for PlanningProvider {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn native_continuation(&self) -> Option<NativeContinuationCapability> {
        self.continuation.clone()
    }

    fn native_tool_append_capability(
        &self,
        _model: &str,
    ) -> Option<NativeToolAppendCapability> {
        self.append.clone()
    }

    fn preflight_native_tool_appends(&self, request: &LlmRequest) -> bool {
        if request.native_tool_appends.is_empty() {
            return true;
        }
        if self.reject_compaction_with_ledger
            && request.extra.contains_key(NATIVE_COMPACTION_KEY)
        {
            return false;
        }
        let Some(cap) = self.append.as_ref() else {
            return false;
        };
        let Some(advertised) = self.continuation.as_ref() else {
            return false;
        };
        cap.dialect == advertised.dialect
    }

    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse> {
        self.inner.complete(scope, req).await
    }

    async fn stream(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream> {
        self.inner.stream(scope, req).await
    }
}

fn openai_capability() -> NativeContinuationCapability {
    NativeContinuationCapability {
        dialect: NativeContinuationDialect::OpenaiResponses,
        scope: "planning-scope".to_string(),
    }
}

fn append_capability(supports_replace: bool, supports_remove: bool) -> NativeToolAppendCapability {
    NativeToolAppendCapability {
        dialect: NativeContinuationDialect::OpenaiResponses,
        endpoint: "https://example.test/v1/responses".to_string(),
        supports_replace,
        supports_remove,
    }
}

#[derive(Clone)]
enum ProjectionAction {
    SummaryShorten,
    NativeClearLedger { boundary: Option<usize> },
}

struct TestProjectionManager {
    capability: Option<NativeContinuationCapability>,
    trigger: &'static str,
    action: ProjectionAction,
}

#[async_trait]
impl ContextManager for TestProjectionManager {
    fn normalize_images(&self, _images: &[ImageInput]) -> CoreResult<Vec<ImageAttachment>> {
        Ok(Vec::new())
    }

    async fn status(&self, _execution: &dyn ContextExecution) -> CoreResult<ContextStatus> {
        Ok(ContextStatus::default())
    }

    async fn before_dispatch(
        &self,
        _execution: &dyn ContextExecution,
        request: &LlmRequest,
        _target: &ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<ContextProjection> {
        let triggered = request.messages.iter().any(|message| {
            message.role == Role::User && message.content == self.trigger
        });
        if !triggered {
            return Ok(ContextProjection {
                messages: request.messages.clone(),
                native: None,
            });
        }
        match &self.action {
            ProjectionAction::SummaryShorten => {
                let last = request.messages.last().cloned();
                Ok(ContextProjection {
                    messages: last.into_iter().collect(),
                    native: None,
                })
            }
            ProjectionAction::NativeClearLedger { boundary } => {
                let capability = self.capability.as_ref().ok_or_else(|| {
                    CoreError::Config("projection test manager lacks a native capability".into())
                })?;
                let boundary =
                    (*boundary).unwrap_or_else(|| active_tool_history_start(&request.messages));
                let mut probe = request.clone();
                probe.native_tool_appends.clear();
                probe.extra.remove(NATIVE_COMPACTION_KEY);
                let native = NativeCompaction {
                    version: 1,
                    provider: request.provider.clone(),
                    model: request.model.clone(),
                    dialect: capability.dialect,
                    scope: capability.scope.clone(),
                    source_prefix: plain_prefix_digest(&probe, boundary)?,
                    payload: serde_json::json!({ "stored": true }),
                };
                Ok(ContextProjection {
                    messages: request.messages.clone(),
                    native: Some(native),
                })
            }
        }
    }

    async fn after_response(
        &self,
        _execution: &dyn ContextExecution,
        _target: &ModelSpec,
        _effective_window: Option<u64>,
        _response: &LlmResponse,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn on_overflow(
        &self,
        _execution: &dyn ContextExecution,
        _request: &LlmRequest,
        _target: &ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<Option<ContextProjection>> {
        Ok(None)
    }
}

struct SwitchablePolicy {
    modes: Arc<Mutex<BTreeMap<String, DeferredToolMode>>>,
}

impl DeferredToolPresentationPolicy for SwitchablePolicy {
    fn tool_mode(&self, deferred_name: &str) -> DeferredToolMode {
        self.modes
            .lock()
            .unwrap()
            .get(deferred_name)
            .copied()
            .unwrap_or(DeferredToolMode::Auto)
    }

    fn always_show_schema(&self) -> bool {
        false
    }
}

struct OverflowDropFirstManager {
    overflow_calls: Mutex<usize>,
}

#[async_trait]
impl ContextManager for OverflowDropFirstManager {
    fn normalize_images(&self, _images: &[ImageInput]) -> CoreResult<Vec<ImageAttachment>> {
        Ok(Vec::new())
    }

    async fn status(&self, _execution: &dyn ContextExecution) -> CoreResult<ContextStatus> {
        Ok(ContextStatus::default())
    }

    async fn before_dispatch(
        &self,
        _execution: &dyn ContextExecution,
        request: &LlmRequest,
        _target: &ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<ContextProjection> {
        Ok(ContextProjection {
            messages: request.messages.clone(),
            native: None,
        })
    }

    async fn after_response(
        &self,
        _execution: &dyn ContextExecution,
        _target: &ModelSpec,
        _effective_window: Option<u64>,
        _response: &LlmResponse,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn on_overflow(
        &self,
        _execution: &dyn ContextExecution,
        request: &LlmRequest,
        _target: &ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<Option<ContextProjection>> {
        *self.overflow_calls.lock().unwrap() += 1;
        let messages = if request.messages.len() > 1 {
            request.messages[1..].to_vec()
        } else {
            request.messages.clone()
        };
        Ok(Some(ContextProjection {
            messages,
            native: None,
        }))
    }
}

async fn create_session_for(harness: &Harness) -> rcode_protocol::SessionMeta {
    harness
        .controller
        .create_session(
            common::operation_context(),
            Some("native-planning".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("create session")
        .outcome.meta
}

async fn run_turn(harness: &Harness, session: &SessionId, turn: &str, input: &str) {
    let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
    harness.submit(session, turn, input).await;
    let _ = Harness::next_completion(&mut completed, &rcode_protocol::TurnId::new(turn)).await;
}

async fn run_turn_completion(
    harness: &Harness,
    session: &SessionId,
    turn: &str,
    input: &str,
) -> rcode_protocol::TurnCompletedEvent {
    let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
    harness.submit(session, turn, input).await;
    Harness::next_completion(&mut completed, &rcode_protocol::TurnId::new(turn)).await
}

fn inherited_epoch(scope: &Scope) -> Option<rcode_protocol::ToolCacheEpoch> {
    scope
        .get_inherited(&keys::TOOL_CACHE_EPOCH)
        .expect("tool cache epoch lookup")
}

fn inherited_projected(scope: &Scope) -> Option<ProjectedNativeToolSet> {
    scope
        .get_inherited(&keys::TOOL_PROJECTED_NATIVE)
        .expect("projected native lookup")
}

fn select_beta_from_scope(scope: &Scope) {
    let Ok(Some(deferred)) = scope.get_inherited::<DeferredToolSet>(&keys::TOOL_DEFERRED) else {
        return;
    };
    let Ok(Some(selections)) =
        scope.get_inherited::<NativeToolSelections>(&keys::NATIVE_TOOL_SELECTIONS)
    else {
        return;
    };
    if let Some(declaration) = deferred.get("beta") {
        let _ = selections.select(&declaration, None);
    }
}

fn register_select_hook(
    harness: &Harness,
    captured: Arc<Mutex<Option<Scope>>>,
    trigger: &'static str,
) {
    harness
        .root
        .hooks()
        .register(
            &hooks::LLM_BEFORE_REQUEST,
            0,
            move |scope, payload| {
                *captured.lock().unwrap() = Some(scope.clone());
                if last_canonical_is_user(&payload.request, trigger) {
                    select_beta_from_scope(scope);
                }
                Box::pin(async { Ok(HookOutcome::Continue) })
            },
        )
        .expect("register selection hook");
}

fn register_replace_hook(
    harness: &Harness,
    captured: Arc<Mutex<Option<Scope>>>,
    deferred: DeferredToolSet,
    tools: Arc<ToolRegistry>,
    token_slot: Arc<Mutex<Option<DeferredToolOwnerToken>>>,
    definition: ToolDefinition,
    trigger: &'static str,
) {
    let replaced = Arc::new(Mutex::new(false));
    harness
        .root
        .hooks()
        .register(
            &hooks::LLM_BEFORE_REQUEST,
            0,
            move |scope, payload| {
                *captured.lock().unwrap() = Some(scope.clone());
                if last_canonical_is_user(&payload.request, trigger) {
                    let mut already = replaced.lock().unwrap();
                    if !*already {
                        let declaration = make_declaration(definition.clone());
                        let mut slot = token_slot.lock().unwrap();
                        if let Some(token) = slot.as_ref() {
                            if let Ok(new_token) = deferred.replace_owner(
                                &tools,
                                token,
                                vec![declaration.clone()],
                            ) {
                                *slot = Some(new_token);
                                if let Ok(Some(selections)) = scope
                                    .get_inherited::<NativeToolSelections>(
                                        &keys::NATIVE_TOOL_SELECTIONS,
                                    )
                                {
                                    let _ = selections.select(&declaration, None);
                                }
                                *already = true;
                            }
                        }
                    }
                }
                Box::pin(async { Ok(HookOutcome::Continue) })
            },
        )
        .expect("register replacement hook");
}

fn ledger_executor(
    deferred: DeferredToolSet,
) -> Arc<FakeExecutor> {
    let deferred_for_executor = deferred;
    FakeExecutor::new(Arc::new(
        move |scope: Scope, _batch_id: String, calls: Vec<ToolCallRequest>| {
            if calls.iter().any(|call| call.name.as_str() == "alpha") {
                if let Ok(Some(selections)) = scope
                    .get_inherited::<NativeToolSelections>(&keys::NATIVE_TOOL_SELECTIONS)
                {
                    if let Some(declaration) = deferred_for_executor.get("beta") {
                        let _ = selections.select(&declaration, None);
                    }
                }
            }
            Box::pin(async move { Ok(ok_results(&calls)) })
        },
    ))
}

fn ledger_responder() -> Respond {
    Arc::new(move |_scope: Scope, request: LlmRequest, _index: usize| {
        Box::pin(async move {
            if last_canonical_is_user(&request, "ledger") {
                Ok(tool_response(
                    "work",
                    vec![tool_call("call-1", "alpha", &[])],
                ))
            } else {
                Ok(text_response("done"))
            }
        })
    })
}

#[tokio::test]
async fn successor_epoch_advances_changed_native_selection_on_bound_epoch() {
    within(async {
        let capability = openai_capability();
        let capability_for_responder = capability.clone();
        let responder: Respond = Arc::new(move |_scope: Scope, request: LlmRequest, _index: usize| {
            let capability = capability_for_responder.clone();
            Box::pin(async move {
                let mut response = text_response("done");
                if last_canonical_is_user(&request, "select")
                    || last_canonical_is_user(&request, "first")
                {
                    attach_continuation(&mut response, &request, &capability)?;
                }
                Ok(response)
            })
        });
        let inner = FakeProvider::new("fake", responder);
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let deferred = DeferredToolSet::new();
        let deferred_setup = deferred.clone();
        let token_slot: Arc<Mutex<Option<DeferredToolOwnerToken>>> = Arc::new(Mutex::new(None));
        let token_setup = Arc::clone(&token_slot);
        let captured: Arc<Mutex<Option<Scope>>> = Arc::new(Mutex::new(None));
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            install_deferred(
                root,
                tools,
                &deferred_setup,
                &token_setup,
                vec![deferred_definition("beta", "beta tool")],
            );
            let policy: Arc<dyn DeferredToolPresentationPolicy> =
                Arc::new(FixedPolicy(DeferredToolMode::Native));
            root.register_service::<dyn DeferredToolPresentationPolicy>(policy)
                .expect("register native policy");
            providers.declare_provider(Arc::new(PlanningProvider {
                inner: inner_setup,
                continuation: Some(capability_setup),
                append: None,
                reject_compaction_with_ledger: false,
            }) as Arc<dyn LlmProvider>);
        })
        .await;
        register_select_hook(&harness, Arc::clone(&captured), "select");
        let session = create_session_for(&harness).await;
        run_turn(&harness, &session.session_id, "first", "first").await;
        assert_eq!(inner.call_count(), 1);
        assert_eq!(
            inner.request(0).tools.iter().map(|tool| tool.name.as_str()).collect::<Vec<_>>(),
            vec!["alpha"]
        );

        run_turn(&harness, &session.session_id, "select", "select").await;
        assert_eq!(inner.call_count(), 2);
        let second = inner.request(1);
        let names: Vec<&str> = second.tools.iter().map(|tool| tool.name.as_str()).collect();
        assert!(
            names.contains(&"beta"),
            "changed native selection must advance to a successor epoch: {names:?}"
        );
        assert!(
            inner.request(0).tools.len() == 1,
            "turn 1 must not already contain the deferred tool"
        );
        let scope = captured.lock().unwrap().clone().expect("hook scope");
        let projected = inherited_projected(&scope).expect("projected native set");
        let version = deferred.get("beta").expect("beta declaration").version();
        assert_eq!(
            projected.get("beta").map(|selection| selection.version()),
            Some(version),
            "accepted successor epoch binds the changed selection provenance"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn supported_same_lineage_append_is_preferred_over_successor_epoch() {
    within(async {
        let capability = openai_capability();
        let responder: Respond = Arc::new(move |_scope: Scope, request: LlmRequest, _index: usize| {
            Box::pin(async move {
                if last_canonical_is_user(&request, "select") {
                    Ok(text_response("selected"))
                } else {
                    Ok(text_response("first"))
                }
            })
        });
        let inner = FakeProvider::new("fake", responder);
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let append = append_capability(true, true);
        let append_setup = append.clone();
        let deferred = DeferredToolSet::new();
        let deferred_setup = deferred.clone();
        let token_slot: Arc<Mutex<Option<DeferredToolOwnerToken>>> = Arc::new(Mutex::new(None));
        let token_setup = Arc::clone(&token_slot);
        let captured: Arc<Mutex<Option<Scope>>> = Arc::new(Mutex::new(None));
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            install_deferred(
                root,
                tools,
                &deferred_setup,
                &token_setup,
                vec![deferred_definition("beta", "beta tool")],
            );
            let policy: Arc<dyn DeferredToolPresentationPolicy> =
                Arc::new(FixedPolicy(DeferredToolMode::Native));
            root.register_service::<dyn DeferredToolPresentationPolicy>(policy)
                .expect("register native policy");
            providers.declare_provider(Arc::new(PlanningProvider {
                inner: inner_setup,
                continuation: Some(capability_setup),
                append: Some(append_setup),
                reject_compaction_with_ledger: false,
            }) as Arc<dyn LlmProvider>);
        })
        .await;
        register_select_hook(&harness, Arc::clone(&captured), "select");
        let session = create_session_for(&harness).await;
        run_turn(&harness, &session.session_id, "first", "first").await;
        let first_scope = captured.lock().unwrap().clone().expect("hook scope");
        let first_epoch = inherited_epoch(&first_scope).expect("turn 1 epoch");

        run_turn(&harness, &session.session_id, "select", "select").await;
        let second = inner.request(1);
        assert_eq!(
            second.tools, inner.request(0).tools,
            "supported same-lineage append must keep wire tools byte-identical"
        );
        assert_eq!(second.native_tool_appends.len(), 1);
        assert!(second
            .native_tool_appends
            .iter()
            .flat_map(|entry| entry.add.iter())
            .any(|definition| definition.name == "beta"));
        let second_scope = captured.lock().unwrap().clone().expect("hook scope");
        let second_epoch = inherited_epoch(&second_scope).expect("turn 2 epoch");
        assert_eq!(second_epoch.epoch_id(), first_epoch.epoch_id());
        let projected = inherited_projected(&second_scope).expect("projected native set");
        let version = deferred.get("beta").expect("beta declaration").version();
        assert_eq!(
            projected.get("beta").map(|selection| selection.version()),
            Some(version)
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn successor_epoch_probe_cannot_bypass_active_native_continuation() {
    within(async {
        let capability = openai_capability();
        let capability_for_responder = capability.clone();
        let responder: Respond = Arc::new(move |_scope: Scope, request: LlmRequest, _index: usize| {
            let capability = capability_for_responder.clone();
            Box::pin(async move {
                if last_canonical_is_user(&request, "active") {
                    let mut response = tool_response(
                        "work",
                        vec![tool_call("call-1", "alpha", &[])],
                    );
                    attach_continuation(&mut response, &request, &capability)?;
                    Ok(response)
                } else {
                    Ok(text_response("done"))
                }
            })
        });
        let inner = FakeProvider::new("fake", responder);
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let deferred = DeferredToolSet::new();
        let deferred_setup = deferred.clone();
        let token_slot: Arc<Mutex<Option<DeferredToolOwnerToken>>> = Arc::new(Mutex::new(None));
        let token_setup = Arc::clone(&token_slot);
        let captured: Arc<Mutex<Option<Scope>>> = Arc::new(Mutex::new(None));
        let executor = ledger_executor(deferred.clone());
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            install_deferred(
                root,
                tools,
                &deferred_setup,
                &token_setup,
                vec![deferred_definition("beta", "beta tool")],
            );
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor_setup))
                .expect("register executor");
            providers.declare_provider(Arc::new(PlanningProvider {
                inner: inner_setup,
                continuation: Some(capability_setup),
                append: None,
                reject_compaction_with_ledger: false,
            }) as Arc<dyn LlmProvider>);
        })
        .await;
        let captured_hook = Arc::clone(&captured);
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                move |scope, _payload| {
                    *captured_hook.lock().unwrap() = Some(scope.clone());
                    Box::pin(async { Ok(HookOutcome::Continue) })
                },
            )
            .expect("register scope observer");
        let session = create_session_for(&harness).await;
        let completion = run_turn_completion(&harness, &session.session_id, "active", "active").await;
        assert_eq!(completion.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(inner.call_count(), 2);
        let second = inner.request(1);
        assert_eq!(
            second.tools, inner.request(0).tools,
            "an unsafe successor must not change wire tools under an active continuation"
        );
        assert!(second.native_tool_appends.is_empty());
        let scope = captured.lock().unwrap().clone().expect("hook scope");
        let projected = inherited_projected(&scope).expect("projected native set");
        assert!(
            projected.get("beta").is_none(),
            "unprobed successor must not admit the new selection into P"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn append_ledger_replacement_requires_exact_accepted_version_provenance() {
    within(async {
        let capability = openai_capability();
        let responder = ledger_responder();
        let inner = FakeProvider::new("fake", responder);
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let append = append_capability(true, true);
        let append_setup = append.clone();
        let deferred = DeferredToolSet::new();
        let deferred_setup = deferred.clone();
        let token_slot: Arc<Mutex<Option<DeferredToolOwnerToken>>> = Arc::new(Mutex::new(None));
        let token_setup = Arc::clone(&token_slot);
        let captured: Arc<Mutex<Option<Scope>>> = Arc::new(Mutex::new(None));
        let executor = ledger_executor(deferred.clone());
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            install_deferred(
                root,
                tools,
                &deferred_setup,
                &token_setup,
                vec![deferred_definition("beta", "beta tool")],
            );
            let policy: Arc<dyn DeferredToolPresentationPolicy> =
                Arc::new(FixedPolicy(DeferredToolMode::Native));
            root.register_service::<dyn DeferredToolPresentationPolicy>(policy)
                .expect("register native policy");
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor_setup))
                .expect("register executor");
            providers.declare_provider(Arc::new(PlanningProvider {
                inner: inner_setup,
                continuation: Some(capability_setup),
                append: Some(append_setup),
                reject_compaction_with_ledger: false,
            }) as Arc<dyn LlmProvider>);
        })
        .await;
        let old_version = deferred.get("beta").expect("beta declaration").version();
        register_replace_hook(
            &harness,
            Arc::clone(&captured),
            deferred,
            Arc::clone(&harness.tools),
            Arc::clone(&token_slot),
            deferred_definition("beta", "beta tool"),
            "replace",
        );
        let session = create_session_for(&harness).await;
        run_turn(&harness, &session.session_id, "ledger", "ledger").await;
        assert_eq!(inner.call_count(), 2);
        assert_eq!(inner.request(1).native_tool_appends.len(), 1);

        run_turn(&harness, &session.session_id, "replace", "replace").await;
        assert_eq!(inner.call_count(), 3);
        let replacement_request = inner.request(2);
        assert_eq!(
            replacement_request.native_tool_appends.len(),
            2,
            "equal-schema replacement requires a supported replacement ledger transition"
        );
        let scope = captured.lock().unwrap().clone().expect("hook scope");
        let projected = inherited_projected(&scope).expect("projected native set");
        let new_version = harness
            .root
            .get_inherited::<DeferredToolSet>(&keys::TOOL_DEFERRED)
            .ok()
            .flatten()
            .and_then(|set| set.get("beta"))
            .map(|declaration| declaration.version())
            .expect("replacement declaration");
        assert_ne!(new_version, old_version);
        assert_eq!(
            projected.get("beta").map(|selection| selection.version()),
            Some(new_version),
            "P must record the newly accepted declaration version"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn append_replacement_without_replace_capability_keeps_stale_version_out_of_p_and_bridges() {
    within(async {
        let capability = openai_capability();
        let responder = ledger_responder();
        let inner = FakeProvider::new("fake", responder);
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let append = append_capability(false, false);
        let append_setup = append.clone();
        let deferred = DeferredToolSet::new();
        let deferred_setup = deferred.clone();
        let token_slot: Arc<Mutex<Option<DeferredToolOwnerToken>>> = Arc::new(Mutex::new(None));
        let token_setup = Arc::clone(&token_slot);
        let captured: Arc<Mutex<Option<Scope>>> = Arc::new(Mutex::new(None));
        let executor = ledger_executor(deferred.clone());
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            let bridge_reservation = tools
                .reserve(rcode_protocol::DYNAMIC_TOOL_BRIDGE_NAME)
                .expect("reserve dynamic_tool bridge");
            let bridge_tool: Arc<dyn Tool> = Arc::new(DeferredStubTool {
                definition: deferred_definition(rcode_protocol::DYNAMIC_TOOL_BRIDGE_NAME, "bridge"),
            });
            tools
                .register_reserved(
                    &bridge_reservation,
                    bridge_tool,
                    rcode_protocol::ToolVisibility::Visible,
                )
                .expect("register dynamic_tool bridge");
            install_deferred(
                root,
                tools,
                &deferred_setup,
                &token_setup,
                vec![deferred_definition("beta", "beta tool")],
            );
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor_setup))
                .expect("register executor");
            providers.declare_provider(Arc::new(PlanningProvider {
                inner: inner_setup,
                continuation: Some(capability_setup),
                append: Some(append_setup),
                reject_compaction_with_ledger: false,
            }) as Arc<dyn LlmProvider>);
        })
        .await;
        register_replace_hook(
            &harness,
            Arc::clone(&captured),
            deferred,
            Arc::clone(&harness.tools),
            Arc::clone(&token_slot),
            deferred_definition("beta", "beta tool"),
            "replace",
        );
        let session = create_session_for(&harness).await;
        run_turn(&harness, &session.session_id, "ledger", "ledger").await;
        run_turn(&harness, &session.session_id, "replace", "replace").await;
        let replacement_request = inner.request(2);
        assert_eq!(
            replacement_request.native_tool_appends.len(),
            1,
            "unsupported equal-schema replacement must not append a new ledger entry"
        );
        let scope = captured.lock().unwrap().clone().expect("hook scope");
        let projected = inherited_projected(&scope).expect("projected native set");
        assert!(
            projected.get("beta").is_none(),
            "a new declaration version must not inherit old placement by definition equality"
        );
        assert!(
            tail_contains(
                &replacement_request,
                "Selected tool 'beta' is available through dynamic_tool"
            ),
            "Auto fallback remains available for the unprojected selection: {:?}",
            replacement_request.messages.last().map(|message| message.content.clone())
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn summary_compaction_resets_retained_ledger_when_no_envelope_depends() {
    within(async {
        let capability = openai_capability();
        let responder = ledger_responder();
        let inner = FakeProvider::new("fake", responder);
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let append = append_capability(true, true);
        let append_setup = append.clone();
        let deferred = DeferredToolSet::new();
        let deferred_setup = deferred.clone();
        let token_slot: Arc<Mutex<Option<DeferredToolOwnerToken>>> = Arc::new(Mutex::new(None));
        let token_setup = Arc::clone(&token_slot);
        let captured: Arc<Mutex<Option<Scope>>> = Arc::new(Mutex::new(None));
        let executor = ledger_executor(deferred.clone());
        let executor_setup = Arc::clone(&executor);
        let manager = Arc::new(TestProjectionManager {
            capability: Some(capability.clone()),
            trigger: "compact-summary",
            action: ProjectionAction::SummaryShorten,
        });
        let manager_setup = Arc::clone(&manager);
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            install_deferred(
                root,
                tools,
                &deferred_setup,
                &token_setup,
                vec![deferred_definition("beta", "beta tool")],
            );
            let policy: Arc<dyn DeferredToolPresentationPolicy> =
                Arc::new(FixedPolicy(DeferredToolMode::Native));
            root.register_service::<dyn DeferredToolPresentationPolicy>(policy)
                .expect("register native policy");
            root.register_service::<dyn ContextManager>(manager_setup)
                .expect("register context manager");
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor_setup))
                .expect("register executor");
            providers.declare_provider(Arc::new(PlanningProvider {
                inner: inner_setup,
                continuation: Some(capability_setup),
                append: Some(append_setup),
                reject_compaction_with_ledger: false,
            }) as Arc<dyn LlmProvider>);
        })
        .await;
        let captured_hook = Arc::clone(&captured);
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                move |scope, _payload| {
                    *captured_hook.lock().unwrap() = Some(scope.clone());
                    Box::pin(async { Ok(HookOutcome::Continue) })
                },
            )
            .expect("register scope observer");
        let session = create_session_for(&harness).await;
        run_turn(&harness, &session.session_id, "ledger", "ledger").await;
        assert_eq!(inner.call_count(), 2);
        assert_eq!(inner.request(1).native_tool_appends.len(), 1);

        run_turn(&harness, &session.session_id, "compact-summary", "compact-summary").await;
        assert_eq!(inner.call_count(), 3);
        let compacted = inner.request(2);
        assert!(
            compacted.native_tool_appends.is_empty(),
            "safe cold lineage reset must drop the old ledger instead of restoring invalid boundaries"
        );
        assert!(canonical_message_count(&compacted.messages) < 5);
        let scope = captured.lock().unwrap().clone().expect("hook scope");
        let projected = inherited_projected(&scope).expect("projected native set");
        assert!(
            projected.get("beta").is_some(),
            "the still-selected native tool is projected in the fresh epoch after reset"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn native_compaction_resets_ledger_when_projection_proves_no_envelope_depends() {
    within(async {
        let capability = openai_capability();
        let responder = ledger_responder();
        let inner = FakeProvider::new("fake", responder);
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let append = append_capability(true, true);
        let append_setup = append.clone();
        let deferred = DeferredToolSet::new();
        let deferred_setup = deferred.clone();
        let token_slot: Arc<Mutex<Option<DeferredToolOwnerToken>>> = Arc::new(Mutex::new(None));
        let token_setup = Arc::clone(&token_slot);
        let executor = ledger_executor(deferred.clone());
        let executor_setup = Arc::clone(&executor);
        let manager = Arc::new(TestProjectionManager {
            capability: Some(capability.clone()),
            trigger: "compact-native",
            action: ProjectionAction::NativeClearLedger { boundary: None },
        });
        let manager_setup = Arc::clone(&manager);
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            install_deferred(
                root,
                tools,
                &deferred_setup,
                &token_setup,
                vec![deferred_definition("beta", "beta tool")],
            );
            let policy: Arc<dyn DeferredToolPresentationPolicy> =
                Arc::new(FixedPolicy(DeferredToolMode::Native));
            root.register_service::<dyn DeferredToolPresentationPolicy>(policy)
                .expect("register native policy");
            root.register_service::<dyn ContextManager>(manager_setup)
                .expect("register context manager");
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor_setup))
                .expect("register executor");
            providers.declare_provider(Arc::new(PlanningProvider {
                inner: inner_setup,
                continuation: Some(capability_setup),
                append: Some(append_setup),
                reject_compaction_with_ledger: true,
            }) as Arc<dyn LlmProvider>);
        })
        .await;
        let session = create_session_for(&harness).await;
        run_turn(&harness, &session.session_id, "ledger", "ledger").await;
        assert_eq!(inner.call_count(), 2);
        assert_eq!(inner.request(1).native_tool_appends.len(), 1);

        let completion = run_turn_completion(
            &harness,
            &session.session_id,
            "compact-native",
            "compact-native",
        )
        .await;
        assert_eq!(completion.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(inner.call_count(), 3);
        let compacted = inner.request(2);
        assert!(compacted.extra.contains_key(NATIVE_COMPACTION_KEY));
        assert!(
            compacted.native_tool_appends.is_empty(),
            "verified cold reset permits native compaction without a conflicting ledger"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn native_compaction_with_dependent_retained_envelope_declines_projection_and_preserves_dispatch() {
    within(async {
        let capability = openai_capability();
        let capability_for_responder = capability.clone();
        let responder: Respond = Arc::new(move |_scope: Scope, request: LlmRequest, _index: usize| {
            let capability = capability_for_responder.clone();
            Box::pin(async move {
                if last_canonical_is_user(&request, "ledger") {
                    Ok(tool_response(
                        "work",
                        vec![tool_call("call-1", "alpha", &[])],
                    ))
                } else if last_canonical_message_role_is_tool(&request) {
                    let mut response = text_response("done");
                    attach_continuation(&mut response, &request, &capability)?;
                    Ok(response)
                } else {
                    Ok(text_response("unexpected"))
                }
            })
        });
        let inner = FakeProvider::new("fake", responder);
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let append = append_capability(true, true);
        let append_setup = append.clone();
        let deferred = DeferredToolSet::new();
        let deferred_setup = deferred.clone();
        let token_slot: Arc<Mutex<Option<DeferredToolOwnerToken>>> = Arc::new(Mutex::new(None));
        let token_setup = Arc::clone(&token_slot);
        let executor = ledger_executor(deferred.clone());
        let executor_setup = Arc::clone(&executor);
        let manager = Arc::new(TestProjectionManager {
            capability: Some(capability.clone()),
            trigger: "compact-native",
            // Boundary 1 is before the retained ledger boundary, so the native layer itself is
            // ledger-independent; only the retained continuation envelope depends on the ledger.
            action: ProjectionAction::NativeClearLedger { boundary: Some(1) },
        });
        let manager_setup = Arc::clone(&manager);
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            install_deferred(
                root,
                tools,
                &deferred_setup,
                &token_setup,
                vec![deferred_definition("beta", "beta tool")],
            );
            let policy: Arc<dyn DeferredToolPresentationPolicy> =
                Arc::new(FixedPolicy(DeferredToolMode::Native));
            root.register_service::<dyn DeferredToolPresentationPolicy>(policy)
                .expect("register native policy");
            root.register_service::<dyn ContextManager>(manager_setup)
                .expect("register context manager");
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor_setup))
                .expect("register executor");
            providers.declare_provider(Arc::new(PlanningProvider {
                inner: inner_setup,
                continuation: Some(capability_setup),
                append: Some(append_setup),
                reject_compaction_with_ledger: true,
            }) as Arc<dyn LlmProvider>);
        })
        .await;
        let session = create_session_for(&harness).await;
        run_turn(&harness, &session.session_id, "ledger", "ledger").await;
        assert_eq!(inner.call_count(), 2);
        assert_eq!(inner.request(1).native_tool_appends.len(), 1);

        let completion = run_turn_completion(
            &harness,
            &session.session_id,
            "compact-native",
            "compact-native",
        )
        .await;
        assert_eq!(completion.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(inner.call_count(), 3);
        let second = inner.request(2);
        assert_eq!(
            second.native_tool_appends.len(),
            1,
            "declined projection must keep the previous trusted ledger plan"
        );
        assert!(!second.extra.contains_key(NATIVE_COMPACTION_KEY));
        assert_eq!(canonical_message_count(&second.messages), 5);

        // The declined projection must not advance the projection witness; the same unsafe
        // request on a later turn is declined again instead of applied.
        let repeated = run_turn_completion(
            &harness,
            &session.session_id,
            "after-decline",
            "after-decline",
        )
        .await;
        assert_eq!(repeated.status, rcode_protocol::TurnCompletionStatus::Completed);
        assert_eq!(inner.call_count(), 4);
        let third = inner.request(3);
        assert_eq!(third.native_tool_appends.len(), 1);
        assert!(!third.extra.contains_key(NATIVE_COMPACTION_KEY));
        assert_eq!(canonical_message_count(&third.messages), 7);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn epoch_pinned_equal_schema_replacement_requires_verified_successor_provenance() {
    within(async {
        let capability = openai_capability();
        let responder: Respond = Arc::new(move |_scope: Scope, request: LlmRequest, _index: usize| {
            Box::pin(async move {
                if last_canonical_is_user(&request, "replace") {
                    Ok(text_response("replaced"))
                } else {
                    Ok(text_response("first"))
                }
            })
        });
        let inner = FakeProvider::new("fake", responder);
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let deferred = DeferredToolSet::new();
        let deferred_setup = deferred.clone();
        let deferred_for_hook = deferred.clone();
        let token_slot: Arc<Mutex<Option<DeferredToolOwnerToken>>> = Arc::new(Mutex::new(None));
        let token_setup = Arc::clone(&token_slot);
        let captured: Arc<Mutex<Option<Scope>>> = Arc::new(Mutex::new(None));
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            install_deferred(
                root,
                tools,
                &deferred_setup,
                &token_setup,
                vec![deferred_definition("beta", "beta tool")],
            );
            let policy: Arc<dyn DeferredToolPresentationPolicy> =
                Arc::new(FixedPolicy(DeferredToolMode::Native));
            root.register_service::<dyn DeferredToolPresentationPolicy>(policy)
                .expect("register native policy");
            providers.declare_provider(Arc::new(PlanningProvider {
                inner: inner_setup,
                continuation: Some(capability_setup),
                append: None,
                reject_compaction_with_ledger: false,
            }) as Arc<dyn LlmProvider>);
        })
        .await;
        let old_version = deferred.get("beta").expect("beta declaration").version();
        let captured_hook = Arc::clone(&captured);
        let token_hook = Arc::clone(&token_slot);
        let tools_hook = Arc::clone(&harness.tools);
        let replaced = Arc::new(Mutex::new(false));
        let replaced_hook = Arc::clone(&replaced);
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                move |scope, payload| {
                    *captured_hook.lock().unwrap() = Some(scope.clone());
                    if last_canonical_is_user(&payload.request, "first") {
                        select_beta_from_scope(scope);
                    }
                    if last_canonical_is_user(&payload.request, "replace") {
                        let mut guard = replaced_hook.lock().unwrap();
                        if !*guard {
                            let declaration =
                                make_declaration(deferred_definition("beta", "beta tool"));
                            let mut slot = token_hook.lock().unwrap();
                            if let Some(token) = slot.as_ref() {
                                if let Ok(new_token) = deferred_for_hook.replace_owner(
                                    &tools_hook,
                                    token,
                                    vec![declaration.clone()],
                                ) {
                                    *slot = Some(new_token);
                                    if let Ok(Some(selections)) = scope
                                        .get_inherited::<NativeToolSelections>(
                                            &keys::NATIVE_TOOL_SELECTIONS,
                                        )
                                    {
                                        let _ = selections.select(&declaration, None);
                                    }
                                    *guard = true;
                                }
                            }
                        }
                    }
                    Box::pin(async { Ok(HookOutcome::Continue) })
                },
            )
            .expect("register selection and replacement hook");
        let session = create_session_for(&harness).await;
        run_turn(&harness, &session.session_id, "first", "first").await;
        let first_scope = captured.lock().unwrap().clone().expect("hook scope");
        let first_epoch = inherited_epoch(&first_scope).expect("turn 1 epoch");
        let first_projected = inherited_projected(&first_scope).expect("turn 1 projected set");
        assert_eq!(
            first_projected
                .get("beta")
                .map(|selection| selection.version()),
            Some(old_version)
        );

        run_turn(&harness, &session.session_id, "replace", "replace").await;
        let replacement_request = inner.request(1);
        assert_eq!(
            replacement_request.tools, inner.request(0).tools,
            "equal-schema replacement keeps wire tools byte-identical"
        );
        let second_scope = captured.lock().unwrap().clone().expect("hook scope");
        let second_epoch = inherited_epoch(&second_scope).expect("turn 2 epoch");
        assert_ne!(
            second_epoch.epoch_id(),
            first_epoch.epoch_id(),
            "new declaration version requires a verified successor epoch"
        );
        let new_version = deferred
            .get("beta")
            .expect("replacement declaration")
            .version();
        assert_ne!(new_version, old_version);
        let second_projected = inherited_projected(&second_scope).expect("turn 2 projected set");
        assert_eq!(
            second_projected
                .get("beta")
                .map(|selection| selection.version()),
            Some(new_version),
            "accepted successor epoch must record the new declaration version"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn dynamic_mode_round_trip_recovers_epoch_pinned_native_selection() {
    within(async {
        let capability = openai_capability();
        let responder: Respond = Arc::new(move |_scope: Scope, request: LlmRequest, _index: usize| {
            Box::pin(async move {
                if last_canonical_is_user(&request, "dynamic") {
                    Ok(text_response("dynamic done"))
                } else if last_canonical_is_user(&request, "native") {
                    Ok(text_response("native done"))
                } else {
                    Ok(text_response("first done"))
                }
            })
        });
        let inner = FakeProvider::new("fake", responder);
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let deferred = DeferredToolSet::new();
        let deferred_setup = deferred.clone();
        let token_slot: Arc<Mutex<Option<DeferredToolOwnerToken>>> = Arc::new(Mutex::new(None));
        let token_setup = Arc::clone(&token_slot);
        let captured: Arc<Mutex<Option<Scope>>> = Arc::new(Mutex::new(None));
        let modes: Arc<Mutex<BTreeMap<String, DeferredToolMode>>> = Arc::new(Mutex::new(
            BTreeMap::from([("beta".to_string(), DeferredToolMode::Native)]),
        ));
        let modes_setup = Arc::clone(&modes);
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            install_deferred(
                root,
                tools,
                &deferred_setup,
                &token_setup,
                vec![deferred_definition("beta", "beta tool")],
            );
            let policy: Arc<dyn DeferredToolPresentationPolicy> =
                Arc::new(SwitchablePolicy { modes: modes_setup });
            root.register_service::<dyn DeferredToolPresentationPolicy>(policy)
                .expect("register switchable policy");
            providers.declare_provider(Arc::new(PlanningProvider {
                inner: inner_setup,
                continuation: Some(capability_setup),
                append: None,
                reject_compaction_with_ledger: false,
            }) as Arc<dyn LlmProvider>);
        })
        .await;
        register_select_hook(&harness, Arc::clone(&captured), "first");
        let session = create_session_for(&harness).await;
        let version = deferred.get("beta").expect("beta declaration").version();

        run_turn(&harness, &session.session_id, "first", "first").await;
        let first_scope = captured.lock().unwrap().clone().expect("hook scope");
        let first_epoch = inherited_epoch(&first_scope).expect("turn 1 epoch");
        let first_projected = inherited_projected(&first_scope).expect("turn 1 projected set");
        assert_eq!(
            first_projected.get("beta").map(|selection| selection.version()),
            Some(version)
        );
        assert_eq!(inner.call_count(), 1);

        *modes.lock().unwrap().get_mut("beta").unwrap() = DeferredToolMode::Dynamic;
        run_turn(&harness, &session.session_id, "dynamic", "dynamic").await;
        let dynamic_scope = captured.lock().unwrap().clone().expect("hook scope");
        assert_eq!(
            inherited_epoch(&dynamic_scope).expect("dynamic epoch").epoch_id(),
            first_epoch.epoch_id()
        );
        assert!(
            inherited_projected(&dynamic_scope)
                .expect("dynamic projected set")
                .get("beta")
                .is_none(),
            "Dynamic mode excludes the selection from live P"
        );
        assert_eq!(inner.call_count(), 2);
        assert_eq!(
            inner.request(1).tools, inner.request(0).tools,
            "mode transition must not change the pinned epoch tools"
        );

        *modes.lock().unwrap().get_mut("beta").unwrap() = DeferredToolMode::Native;
        run_turn(&harness, &session.session_id, "native", "native").await;
        let native_scope = captured.lock().unwrap().clone().expect("hook scope");
        assert_eq!(
            inherited_epoch(&native_scope).expect("native epoch").epoch_id(),
            first_epoch.epoch_id()
        );
        let native_projected = inherited_projected(&native_scope).expect("native projected set");
        assert_eq!(
            native_projected
                .get("beta")
                .map(|selection| selection.version()),
            Some(version),
            "base-placement provenance recovers the accepted dynamic round trip"
        );
        assert_eq!(inner.call_count(), 3);
        assert_eq!(inner.request(2).tools, inner.request(0).tools);
        assert!(inner.request(2).native_tool_appends.is_empty());
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn unsafe_overflow_projection_preserves_original_overflow_without_unsafe_retry() {
    within(async {
        let capability = openai_capability();
        let capability_for_responder = capability.clone();
        let responder: Respond = Arc::new(move |scope: Scope, request: LlmRequest, _index: usize| {
            let capability = capability_for_responder.clone();
            Box::pin(async move {
                if last_canonical_is_user(&request, "ledger") {
                    Ok(tool_response(
                        "work",
                        vec![tool_call("call-1", "alpha", &[])],
                    ))
                } else if last_canonical_is_user(&request, "overflow") {
                    scope
                        .require_service::<rcode_protocol::InvocationFailureFeedback>()
                        .expect("invocation failure feedback service")
                        .record(rcode_protocol::ProviderFailure::ContextOverflow);
                    Err(CoreError::External {
                        extension: "planning-overflow".to_string(),
                        message: "simulated context overflow".to_string(),
                    })
                } else if last_canonical_message_role_is_tool(&request) {
                    let mut response = text_response("done");
                    attach_continuation(&mut response, &request, &capability)?;
                    Ok(response)
                } else {
                    Ok(text_response("unexpected"))
                }
            })
        });
        let inner = FakeProvider::new("fake", responder);
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let append = append_capability(true, true);
        let append_setup = append.clone();
        let deferred = DeferredToolSet::new();
        let deferred_setup = deferred.clone();
        let token_slot: Arc<Mutex<Option<DeferredToolOwnerToken>>> = Arc::new(Mutex::new(None));
        let token_setup = Arc::clone(&token_slot);
        let executor = ledger_executor(deferred.clone());
        let executor_setup = Arc::clone(&executor);
        let manager = Arc::new(OverflowDropFirstManager {
            overflow_calls: Mutex::new(0),
        });
        let manager_setup = Arc::clone(&manager);
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            install_deferred(
                root,
                tools,
                &deferred_setup,
                &token_setup,
                vec![deferred_definition("beta", "beta tool")],
            );
            let policy: Arc<dyn DeferredToolPresentationPolicy> =
                Arc::new(FixedPolicy(DeferredToolMode::Native));
            root.register_service::<dyn DeferredToolPresentationPolicy>(policy)
                .expect("register native policy");
            root.register_service::<dyn ContextManager>(manager_setup)
                .expect("register overflow manager");
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor_setup))
                .expect("register executor");
            providers.declare_provider(Arc::new(PlanningProvider {
                inner: inner_setup,
                continuation: Some(capability_setup),
                append: Some(append_setup),
                reject_compaction_with_ledger: false,
            }) as Arc<dyn LlmProvider>);
        })
        .await;
        let session = create_session_for(&harness).await;
        run_turn(&harness, &session.session_id, "ledger", "ledger").await;
        assert_eq!(inner.call_count(), 2);
        assert_eq!(inner.request(1).native_tool_appends.len(), 1);

        let completion = run_turn_completion(
            &harness,
            &session.session_id,
            "overflow",
            "overflow",
        )
        .await;
        assert_eq!(completion.status, rcode_protocol::TurnCompletionStatus::Failed);
        assert!(completion
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("simulated context overflow"));
        assert_eq!(*manager.overflow_calls.lock().unwrap(), 1);
        assert_eq!(
            inner.call_count(),
            3,
            "unsafe overflow projection must not trigger a retry with the declined plan"
        );
        harness.stop().await;
    })
    .await;
}

fn last_canonical_message_role_is_tool(request: &LlmRequest) -> bool {
    canonical_messages(request)
        .last()
        .is_some_and(|message| message.role == Role::Tool)
}
