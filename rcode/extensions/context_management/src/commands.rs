//! Caller-scoped context commands (CTX-API-01, CTX-API-05).
use std::sync::Arc;
use rcode_command_contract::{compact_command_spec, context_command_spec};
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{keys, operation_message_kinds, topics, ActivityStatus, AgentId, CommandContext, CommandFeedback, CommandInvocation, CommandKind, CommandOutput, CommandRegistry, CommandSpec, ContextRuntime, ContextStatus, OperationContext, SharedCommand};

use crate::planner::ManualError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ManualAction {
    Chain,
    Strategy(String),
    Restore(String),
    Prune(String),
    Relevance(String),
    Handoff,
    Rollover,
}

pub(crate) fn register(scope: &Scope) -> CoreResult<()> {
    let registry = scope.get_or_init_service(|| Arc::new(CommandRegistry::new()));
    registry.register(Arc::new(ContextCommand { spec: context_command_spec(), compact: false }))?;
    registry.register(Arc::new(ContextCommand { spec: compact_command_spec(), compact: true }))
}

struct ContextCommand { spec: CommandSpec, compact: bool }

fn argument<'a>(invocation: &'a CommandInvocation, name: &str) -> Option<&'a str> {
    invocation.arguments.iter().find(|arg| arg.name == name).map(|arg| arg.value.as_str())
}

fn action(invocation: &CommandInvocation) -> CoreResult<ManualAction> {
    let operand = |name| argument(invocation, name).filter(|value| !value.trim().is_empty()).map(str::to_owned)
        .ok_or_else(|| CoreError::Config(format!("missing {name}")));
    match argument(invocation, "action") {
        None => Ok(ManualAction::Chain),
        Some("strategy") => Ok(ManualAction::Strategy(operand("name")?)),
        Some("restore") => Ok(ManualAction::Restore(operand("ref")?)),
        Some("prune") => Ok(ManualAction::Prune(operand("ref")?)),
        Some("relevance") => Ok(ManualAction::Relevance(operand("query")?)),
        Some("handoff") => Ok(ManualAction::Handoff),
        Some("rollover") => Ok(ManualAction::Rollover),
        Some(_) => Err(CoreError::Config("unknown compact action".into())),
    }
}

fn failure_headline(action: Option<&ManualAction>) -> &'static str {
    match action {
        Some(ManualAction::Restore(_)) => "Failed to restore context",
        Some(ManualAction::Prune(_)) => "Failed to prune context",
        Some(ManualAction::Relevance(_)) => "Failed to compact relevant context",
        Some(ManualAction::Handoff) => "Failed to prepare context handoff",
        Some(ManualAction::Rollover) => "Failed to advance context window",
        _ => "Failed to compact context",
    }
}

fn pre_execution_failure(reason: &str) -> ManualError {
    ManualError::Public { reason: reason.to_string() }
}

async fn publish_compact_completion(
    scope: &Scope,
    ctx: &CommandContext,
    operation: OperationContext,
    status: ActivityStatus,
    content: String,
) {
    let Some(permit) = operation.take_completion() else { return };
    let (message, activity) = permit.into_message_and_event(
        "context.compact".to_string(),
        status,
        ctx.session_id.clone(),
        operation_message_kinds::CONTEXT_COMPACT,
        content,
    );
    let _ = message.publish(scope).await;
    let _ = scope.event_bus().publish(
        &topics::ACTIVITY_COMPLETED,
        scope,
        "context_management",
        None,
        activity,
    ).await;
}

fn render(status: &ContextStatus) -> String {
    let value = |v: Option<u64>| v.map(|n| n.to_string()).unwrap_or_else(|| "unknown".into());
    match &status.observation {
        Some(observation) => format!("Last accepted request: {}\nInput tokens: {}\nOutput tokens: {}\nUsed tokens: {}\nContext window: {}\nInput budget: {}", observation.model, value(observation.input_tokens), value(observation.output_tokens), value(status.used_tokens), value(observation.context_window), value(status.input_budget)),
        None => "Last accepted request: unknown\nInput tokens: unknown\nOutput tokens: unknown\nUsed tokens: unknown\nContext window: unknown\nInput budget: unknown".into(),
    }
}

#[async_trait::async_trait]
impl SharedCommand for ContextCommand {
    fn spec(&self) -> &CommandSpec { &self.spec }
    fn kind(&self, _: &CommandInvocation) -> CommandKind {
        if self.compact { CommandKind::Action } else { CommandKind::Query }
    }
    fn feedback(&self) -> CommandFeedback {
        if self.compact { CommandFeedback::OperationMessage } else { CommandFeedback::Direct }
    }
    fn completion_sources(&self, _: &Scope) -> Vec<rcode_protocol::CommandInputSource> {
        if !self.compact { return Vec::new(); }
        vec![rcode_protocol::CommandInputSource {
            key: "context.strategies",
            candidates: crate::planner::strategy_names().into_iter().map(|name| rcode_protocol::SegmentedCandidate {
                label: name.clone(),
                value: name,
                boundaries: Vec::new(),
                description: "Registered compaction strategy".into(),
            }).collect(),
            list_separator: None,
        }]
    }
    async fn execute(&self, scope: &Scope, operation: Option<OperationContext>, ctx: &CommandContext, invocation: &CommandInvocation) -> CoreResult<CommandOutput> {
        if !self.compact {
            let content = self.execute_context_status(scope, ctx).await?;
            return Ok(CommandOutput { content, is_error: false, extra: Default::default(), presentation: None });
        }
        let Some(operation) = operation else {
            return Err(CoreError::Config("action command requires an operation context".into()));
        };
        let parsed_action = action(invocation);
        let headline = failure_headline(parsed_action.as_ref().ok());
        let result = match parsed_action {
            Ok(action) => self.execute_compact(scope, ctx, &action).await,
            Err(_) => Err(pre_execution_failure("the /compact arguments are invalid")),
        };
        match result {
            Ok(content) => {
                publish_compact_completion(scope, ctx, operation, ActivityStatus::Succeeded, content.clone()).await;
                Ok(CommandOutput { content, is_error: false, extra: Default::default(), presentation: None })
            }
            Err(ManualError::Cancelled) => {
                publish_compact_completion(
                    scope,
                    ctx,
                    operation,
                    ActivityStatus::Cancelled,
                    "Context operation cancelled".to_string(),
                ).await;
                Err(CoreError::Cancelled)
            }
            Err(ManualError::Public { reason }) => {
                let content = format!("{headline}: {reason}");
                publish_compact_completion(scope, ctx, operation, ActivityStatus::Failed, content.clone()).await;
                Err(CoreError::Config(content))
            }
        }
    }
}

impl ContextCommand {
    async fn execute_context_status(&self, scope: &Scope, ctx: &CommandContext) -> CoreResult<String> {
        let session = ctx.session_id.as_ref().ok_or_else(|| CoreError::Config("no session is focused".into()))?;
        let agent = match scope.get_inherited(&keys::AGENT_CONTEXT)? {
            Some(identity) if &identity.session_id == session => identity.agent_id.clone(),
            Some(_) => return Err(CoreError::Config("context scope does not match focused session".into())),
            None => AgentId::new(format!("{}.agent-0", session.0)),
        };
        let runtime = scope.require_service::<dyn ContextRuntime>()?;
        Ok(render(&runtime.status(scope, session, &agent).await?))
    }

    async fn execute_compact(&self, scope: &Scope, ctx: &CommandContext, action: &ManualAction) -> Result<String, ManualError> {
        let session = ctx.session_id.as_ref().ok_or_else(|| {
            pre_execution_failure("no session is focused")
        })?;
        let agent = match scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .map_err(|_| pre_execution_failure("focused session context does not match the command scope"))?
        {
            Some(identity) if &identity.session_id == session => identity.agent_id.clone(),
            Some(_) => {
                return Err(pre_execution_failure(
                    "focused session context does not match the command scope",
                ));
            }
            None => AgentId::new(format!("{}.agent-0", session.0)),
        };
        let runtime = scope.require_service::<dyn ContextRuntime>()
            .map_err(|_| pre_execution_failure("context runtime is unavailable"))?;
        let execution = match runtime.open(scope, session, &agent).await {
            Ok(execution) => execution,
            Err(CoreError::Cancelled) => return Err(ManualError::Cancelled),
            Err(_) => {
                return Err(pre_execution_failure(
                    "context session state is busy or unavailable; retry after the active turn finishes",
                ));
            }
        };
        let result = crate::planner::manual(execution.as_ref(), action).await;
        if result.is_ok() {
            let event = rcode_protocol::StatusBarUpdatedEvent {
                session_id: Some(session.clone()),
                key: Some("context".into()),
            };
            let owner = execution.scope();
            let _ = owner.event_bus().publish(&topics::STATUS_BAR_UPDATED, owner, "context_management", None, event).await;
        }
        let closed = execution.close().await;
        match (result, closed) {
            (Err(error), _) => Err(error),
            (Ok(_), Err(_)) => Err(pre_execution_failure(
                "context state could not be saved or released cleanly; retry when context activity settles",
            )),
            (Ok(content), Ok(())) => Ok(content),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::ScopeFilter;
    use rcode_protocol::{
        parse_command, AgentBlob, AgentContextState, ContextExecution, ContextMode,
        ContextObservation, DialogMessage, LlmRequest, LlmResponse, ModelSpec, NativeCompaction,
        OperationIdIssuer, OperationSource, SessionId, SessionLease, TokenUsage,
    };
    use std::future::Future;
    use std::sync::Mutex;

    #[test]
    fn ctx_acc_02_usage_preserves_unknown_and_zero() {
        let status = ContextStatus {
            observation: Some(ContextObservation {
                model: ModelSpec::parse("provider/model:default").unwrap(),
                input_tokens: Some(0),
                output_tokens: None,
                context_window: Some(100),
            }),
            used_tokens: None,
            input_budget: Some(85),
        };
        let text = render(&status);
        assert!(text.contains("Input tokens: 0"));
        assert!(text.contains("Output tokens: unknown"));
        assert!(text.contains("Used tokens: unknown"));
        assert!(text.contains("Context window: 100"));
    }

    #[test]
    fn ctx_acc_04_manual_actions_preserve_operands() {
        let specs = [compact_command_spec()];
        for (input, expected) in [
            ("/compact", ManualAction::Chain),
            ("/compact strategy native", ManualAction::Strategy("native".into())),
            ("/compact restore ref", ManualAction::Restore("ref".into())),
            ("/compact prune ref", ManualAction::Prune("ref".into())),
            ("/compact relevance important evidence", ManualAction::Relevance("important evidence".into())),
            ("/compact handoff", ManualAction::Handoff),
            ("/compact rollover", ManualAction::Rollover),
        ] {
            let invocation = parse_command(input, &specs).unwrap();
            assert_eq!(action(&invocation).unwrap(), expected);
        }
    }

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

    fn identified(messages: Vec<DialogMessage>, session: &SessionId) -> Vec<DialogMessage> {
        let agent = AgentId(format!("{}.agent-0", session.0));
        let mut messages = messages;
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
                    session.clone(),
                    agent.clone(),
                    reply_id,
                    input_id,
                );
                let _ = proof.write_to_message(&mut messages[index]);
            }
        }
        messages
    }

    struct TestLease {
        session: SessionId,
        messages: Vec<DialogMessage>,
        blob: Mutex<Option<AgentBlob>>,
    }

    #[async_trait::async_trait]
    impl SessionLease for TestLease {
        fn session_id(&self) -> &SessionId { &self.session }
        async fn load_agent_blob(&self, _: &AgentId, _: &str) -> CoreResult<Option<AgentBlob>> {
            Ok(self.blob.lock().unwrap().clone())
        }
        async fn save_agent_blob(&self, _: &AgentId, _: &str, expected: Option<u64>, blob: &AgentBlob) -> CoreResult<bool> {
            let mut slot = self.blob.lock().unwrap();
            if slot.as_ref().map(|b| b.revision) != expected { return Ok(false); }
            *slot = Some(blob.clone());
            Ok(true)
        }
        async fn append_message(&self, _: &AgentId, _: DialogMessage) -> CoreResult<()> {
            Err(CoreError::Config("append unsupported".into()))
        }
        async fn load_messages(&self, _: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            Ok(self.messages.clone())
        }
        async fn fork_messages(&self, _: &AgentId, _: &AgentId) -> CoreResult<()> {
            Err(CoreError::Config("fork unsupported".into()))
        }
        async fn release(&self) -> CoreResult<()> { Ok(()) }
    }

    struct TestExecution {
        scope: Scope,
        lease: Arc<TestLease>,
        agent: AgentId,
        summary: Option<String>,
        fail_close: bool,
    }

    #[async_trait::async_trait]
    impl ContextExecution for TestExecution {
        fn scope(&self) -> &Scope { &self.scope }
        fn lease(&self) -> &dyn SessionLease { self.lease.as_ref() }
        fn agent_id(&self) -> &AgentId { &self.agent }
        fn resolve_models(&self, _: Option<&str>) -> CoreResult<Vec<ModelSpec>> { Ok(vec![target()]) }
        async fn summarize(&self, _: &ModelSpec, _: &LlmRequest) -> CoreResult<LlmResponse> {
            let content = self.summary.clone().ok_or_else(|| CoreError::External {
                extension: "test_provider".into(),
                message: "upstream secret provider failure".into(),
            })?;
            Ok(LlmResponse {
                message: DialogMessage::assistant(content, Vec::new(), 0),
                finish_reason: rcode_protocol::FinishReason::Stop,
                usage: TokenUsage::default(),
                request_output_duration_ns: None,
                extra: Default::default(),
            })
        }
        async fn compact_native(&self, _: &ModelSpec, _: &LlmRequest) -> CoreResult<Option<NativeCompaction>> {
            Ok(None)
        }
        async fn validate_projection(&self, _: &LlmRequest, _: &rcode_protocol::ContextProjection) -> CoreResult<()> {
            Ok(())
        }
        async fn close(self: Box<Self>) -> CoreResult<()> {
            if self.fail_close {
                Err(CoreError::Io(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    "lock failed at /private/store/path",
                )))
            } else {
                Ok(())
            }
        }
    }

    struct TestRuntime {
        messages: Vec<DialogMessage>,
        summary: Option<String>,
        open_error: bool,
        fail_close: bool,
        cancel_on_open: bool,
        open_cancelled: bool,
    }

    #[async_trait::async_trait]
    impl ContextRuntime for TestRuntime {
        fn bind_frontend(&self, _: &Scope, _: &Scope) -> CoreResult<()> { Ok(()) }
        async fn open(&self, scope: &Scope, session_id: &SessionId, agent_id: &AgentId) -> CoreResult<Box<dyn ContextExecution>> {
            if self.open_cancelled {
                return Err(CoreError::Cancelled);
            }
            if self.open_error {
                return Err(CoreError::External {
                    extension: "test_store".into(),
                    message: "lease busy at /private/store/session.jsonl".into(),
                });
            }
            let execution_scope = scope.fork();
            if self.cancel_on_open {
                execution_scope.cancel();
            }
            Ok(Box::new(TestExecution {
                scope: execution_scope,
                lease: Arc::new(TestLease {
                    session: session_id.clone(),
                    messages: self.messages.clone(),
                    blob: Mutex::new(None),
                }),
                agent: agent_id.clone(),
                summary: self.summary.clone(),
                fail_close: self.fail_close,
            }))
        }
        async fn status(&self, _: &Scope, _: &SessionId, _: &AgentId) -> CoreResult<ContextStatus> {
            Ok(ContextStatus::default())
        }
    }

    fn registry_with_runtime(scope: &Scope, runtime: TestRuntime) -> Arc<CommandRegistry> {
        scope.register_service::<dyn ContextRuntime>(Arc::new(runtime)).unwrap();
        let registry = Arc::new(CommandRegistry::new());
        registry.register(Arc::new(ContextCommand { spec: context_command_spec(), compact: false })).unwrap();
        registry.register(Arc::new(ContextCommand { spec: compact_command_spec(), compact: true })).unwrap();
        registry
    }

    fn drain<T: Send + Sync + 'static>(receiver: &mut rcode_core::EventReceiver<T>) -> Vec<Arc<T>> {
        receiver
            .drain_observer_snapshot()
            .expect("observer receiver")
            .into_iter()
            .map(|envelope| envelope.payload)
            .collect()
    }

    fn session_id() -> SessionId { SessionId("session.one".into()) }

    fn settled_messages(session: &SessionId) -> Vec<DialogMessage> {
        identified(vec![
            DialogMessage::system("sys", 0),
            DialogMessage::user("first", 1),
            DialogMessage::assistant("answer", vec![], 2),
            DialogMessage::user("current", 3),
        ], session)
    }

    fn assert_single_pair(
        messages: Vec<Arc<rcode_protocol::OperationMessage>>,
        activities: Vec<Arc<rcode_protocol::ActivityCompletedEvent>>,
        expected_id: &rcode_protocol::OperationId,
        expected_source: OperationSource,
        expected_status: ActivityStatus,
        expected_content: &str,
        expected_session: Option<SessionId>,
    ) {
        assert_eq!(messages.len(), 1, "expected one operation message: {messages:?}");
        assert_eq!(activities.len(), 1, "expected one activity completion: {activities:?}");
        let message = &messages[0];
        assert_eq!(message.kind, operation_message_kinds::CONTEXT_COMPACT);
        assert_eq!(message.operation_id.as_ref(), Some(expected_id));
        assert_eq!(message.source, expected_source);
        assert_eq!(message.status, expected_status);
        assert_eq!(message.content, expected_content);
        assert!(!message.content.starts_with('['));
        let activity = &activities[0];
        assert_eq!(&activity.operation_id, expected_id);
        assert_eq!(activity.kind, "context.compact");
        assert_eq!(activity.status, expected_status);
        assert_eq!(activity.session_id, expected_session);
    }

    #[test]
    fn compact_feedback_routes_and_context_query_publishes_nothing() {
        block_on(async {
            let root = Scope::new_root(Default::default());
            let scope = root.fork();
            let registry = registry_with_runtime(&root, TestRuntime {
                messages: Vec::new(),
                summary: None,
                open_error: false,
                fail_close: false,
                cancel_on_open: false,
                open_cancelled: false,
            });

            let compact_prepared = registry.prepare("/compact").unwrap();
            assert_eq!(compact_prepared.kind(), CommandKind::Action);
            assert_eq!(compact_prepared.feedback(), CommandFeedback::OperationMessage);
            let query_prepared = registry.prepare("/context").unwrap();
            assert_eq!(query_prepared.kind(), CommandKind::Query);
            assert_eq!(query_prepared.feedback(), CommandFeedback::Direct);

            let mut messages = scope.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
            let mut activities = scope.event_bus().subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
            let ctx = CommandContext { session_id: Some(session_id()), extra: Default::default() };
            let output = registry.execute(&scope, None, &ctx, query_prepared).await.unwrap();
            assert!(output.content.contains("Last accepted request: unknown"));
            assert!(drain(&mut messages).is_empty());
            assert!(drain(&mut activities).is_empty());
        });
    }

    #[test]
    fn compact_pre_admission_without_operation_publishes_nothing() {
        block_on(async {
            let root = Scope::new_root(Default::default());
            let scope = root.fork();
            let registry = registry_with_runtime(&root, TestRuntime {
                messages: settled_messages(&session_id()),
                summary: Some("summary".into()),
                open_error: false,
                fail_close: false,
                cancel_on_open: false,
                open_cancelled: false,
            });
            let mut messages = scope.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
            let mut activities = scope.event_bus().subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
            let ctx = CommandContext { session_id: Some(session_id()), extra: Default::default() };

            assert!(registry.prepare("/compact prune").is_err());
            let invocation = parse_command("/compact", &[compact_command_spec()]).unwrap();
            let direct = ContextCommand { spec: compact_command_spec(), compact: true };
            let error = direct.execute(&scope, None, &ctx, &invocation).await.unwrap_err();
            assert_eq!(error.to_string(), "action command requires an operation context");
            let prepared = registry.prepare("/compact").unwrap();
            assert!(registry.execute(&scope, None, &ctx, prepared).await.is_err());
            assert!(drain(&mut messages).is_empty());
            assert!(drain(&mut activities).is_empty());
        });
    }

    #[test]
    fn compact_success_publishes_one_clean_message_and_activity_pair() {
        block_on(async {
            let root = Scope::new_root(Default::default());
            let scope = root.fork();
            let registry = registry_with_runtime(&root, TestRuntime {
                messages: settled_messages(&session_id()),
                summary: Some("summary of settled turn".into()),
                open_error: false,
                fail_close: false,
                cancel_on_open: false,
                open_cancelled: false,
            });
            let mut messages = scope.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
            let mut activities = scope.event_bus().subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();

            let source = OperationSource::cli(true);
            let operation_id = OperationIdIssuer::new().issue().unwrap();
            let operation = OperationContext::new(operation_id.clone()).with_source(source);
            let ctx = CommandContext { session_id: Some(session_id()), extra: Default::default() };
            let prepared = registry.prepare("/compact").unwrap();
            let output = registry.execute(&scope, Some(operation), &ctx, prepared).await.unwrap();
            assert!(!output.is_error);
            assert_eq!(output.content, "Compacted context using incremental summary");
            assert_single_pair(
                drain(&mut messages),
                drain(&mut activities),
                &operation_id,
                source,
                ActivityStatus::Succeeded,
                "Compacted context using incremental summary",
                ctx.session_id.clone(),
            );
        });
    }

    #[test]
    fn compact_chain_failure_and_pre_execution_failures_use_exact_public_formulas() {
        block_on(async {
            let source = OperationSource::cli(false);

            // Insufficient-history manual chain failure: exact screenshot scenario.
            let root = Scope::new_root(Default::default());
            let scope = root.fork();
            let registry = registry_with_runtime(&root, TestRuntime {
                messages: identified(vec![
                    DialogMessage::system("sys", 0),
                    DialogMessage::user("private prompt", 1),
                ], &session_id()),
                summary: Some("unused".into()),
                open_error: false,
                fail_close: false,
                cancel_on_open: false,
                open_cancelled: false,
            });
            let mut messages = scope.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
            let mut activities = scope.event_bus().subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
            let ctx = CommandContext { session_id: Some(session_id()), extra: Default::default() };
            let operation_id = OperationIdIssuer::new().issue().unwrap();
            let operation = OperationContext::new(operation_id.clone()).with_source(source);
            let expected_reason = "native compaction is unavailable for manual requests; incremental summary needs more completed conversation history";
            let expected_content = format!("Failed to compact context: {expected_reason}");
            let prepared = registry.prepare("/compact").unwrap();
            let result = registry.execute(&scope, Some(operation), &ctx, prepared).await;
            match result {
                Err(CoreError::Config(message)) => assert_eq!(message, expected_content),
                Err(other) => panic!("expected Config failure, got {other}"),
                Ok(_) => panic!("expected compact failure"),
            }
            assert_single_pair(
                drain(&mut messages),
                drain(&mut activities),
                &operation_id,
                source,
                ActivityStatus::Failed,
                &expected_content,
                ctx.session_id.clone(),
            );

            // Pre-execution failures after admission: static public reasons, no internal details.
            let cases = [
                ("open", "context session state is busy or unavailable; retry after the active turn finishes"),
                ("close", "context state could not be saved or released cleanly; retry when context activity settles"),
            ];
            for (mode, public_reason) in cases {
                let root = Scope::new_root(Default::default());
                let scope = root.fork();
                let registry = registry_with_runtime(&root, TestRuntime {
                    messages: settled_messages(&session_id()),
                    summary: Some("ok summary".into()),
                    open_error: mode == "open",
                    fail_close: mode == "close",
                    cancel_on_open: false,
                    open_cancelled: false,
                });
                let mut messages = scope.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
                let mut activities = scope.event_bus().subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
                let ctx = CommandContext { session_id: Some(session_id()), extra: Default::default() };
                let operation_id = OperationIdIssuer::new().issue().unwrap();
                let operation = OperationContext::new(operation_id.clone()).with_source(source);
                let prepared = registry.prepare("/compact").unwrap();
                let result = registry.execute(&scope, Some(operation), &ctx, prepared).await;
                let expected = format!("Failed to compact context: {public_reason}");
                match result {
                    Err(error @ CoreError::Config(_)) => {
                        assert_eq!(error.to_string(), expected);
                        assert!(!error.to_string().contains("/private/"));
                    }
                    Err(other) => panic!("expected Config failure for {mode}, got {other}"),
                    Ok(_) => panic!("expected {mode} failure"),
                }
                assert_single_pair(
                    drain(&mut messages),
                    drain(&mut activities),
                    &operation_id,
                    source,
                    ActivityStatus::Failed,
                    &expected,
                    ctx.session_id.clone(),
                );
            }

            // No focused session after admission uses the exact static reason.
            let root = Scope::new_root(Default::default());
            let scope = root.fork();
            let registry = registry_with_runtime(&root, TestRuntime {
                messages: settled_messages(&session_id()),
                summary: None,
                open_error: false,
                fail_close: false,
                cancel_on_open: false,
                open_cancelled: false,
            });
            let mut messages = scope.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
            let mut activities = scope.event_bus().subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
            let ctx = CommandContext { session_id: None, extra: Default::default() };
            let operation_id = OperationIdIssuer::new().issue().unwrap();
            let operation = OperationContext::new(operation_id.clone());
            let prepared = registry.prepare("/compact").unwrap();
            let result = registry.execute(&scope, Some(operation), &ctx, prepared).await;
            let expected = "Failed to compact context: no session is focused";
            match result {
                Err(error @ CoreError::Config(_)) => assert_eq!(error.to_string(), expected),
                Err(other) => panic!("expected Config failure, got {other}"),
                Ok(_) => panic!("expected no-session failure"),
            }
            assert_single_pair(
                drain(&mut messages),
                drain(&mut activities),
                &operation_id,
                OperationSource::Internal,
                ActivityStatus::Failed,
                expected,
                None,
            );
        });
    }

    #[test]
    fn compact_scope_mismatch_uses_static_public_reason() {
        block_on(async {
            let root = Scope::new_root(Default::default());
            let scope = root.fork();
            let registry = registry_with_runtime(&root, TestRuntime {
                messages: settled_messages(&session_id()),
                summary: None,
                open_error: false,
                fail_close: false,
                cancel_on_open: false,
                open_cancelled: false,
            });
            scope.set_local(&keys::AGENT_CONTEXT, AgentContextState {
                session_id: SessionId("other.session".into()),
                agent_id: AgentId("other.session.agent-0".into()),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                allowed_tools: None,
                role: None,
            });
            let mut messages = scope.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
            let mut activities = scope.event_bus().subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
            let ctx = CommandContext { session_id: Some(session_id()), extra: Default::default() };
            let operation_id = OperationIdIssuer::new().issue().unwrap();
            let operation = OperationContext::new(operation_id.clone());
            let prepared = registry.prepare("/compact restore some-ref").unwrap();
            let result = registry.execute(&scope, Some(operation), &ctx, prepared).await;
            let expected = "Failed to restore context: focused session context does not match the command scope";
            match result {
                Err(error @ CoreError::Config(_)) => assert_eq!(error.to_string(), expected),
                Err(other) => panic!("expected Config failure, got {other}"),
                Ok(_) => panic!("expected scope mismatch failure"),
            }
            assert_single_pair(
                drain(&mut messages),
                drain(&mut activities),
                &operation_id,
                OperationSource::Internal,
                ActivityStatus::Failed,
                expected,
                ctx.session_id.clone(),
            );
        });
    }

    #[test]
    fn compact_cancellation_publishes_exact_cancelled_message_and_direct_cancelled() {
        block_on(async {
            let root = Scope::new_root(Default::default());
            let scope = root.fork();
            let registry = registry_with_runtime(&root, TestRuntime {
                messages: settled_messages(&session_id()),
                summary: Some("unused".into()),
                open_error: false,
                fail_close: false,
                cancel_on_open: true,
                open_cancelled: false,
            });
            let mut messages = scope.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
            let mut activities = scope.event_bus().subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
            let source = OperationSource::rpc();
            let ctx = CommandContext { session_id: Some(session_id()), extra: Default::default() };
            let operation_id = OperationIdIssuer::new().issue().unwrap();
            let operation = OperationContext::new(operation_id.clone()).with_source(source);
            let prepared = registry.prepare("/compact").unwrap();
            let result = registry.execute(&scope, Some(operation), &ctx, prepared).await;
            match result {
                Err(CoreError::Cancelled) => {}
                Err(other) => panic!("expected Cancelled, got {other}"),
                Ok(_) => panic!("expected cancellation"),
            }
            assert_single_pair(
                drain(&mut messages),
                drain(&mut activities),
                &operation_id,
                source,
                ActivityStatus::Cancelled,
                "Context operation cancelled",
                ctx.session_id.clone(),
            );
        });
    }

    #[test]
    fn compact_cancellation_at_open_publishes_cancelled_not_busy() {
        block_on(async {
            let root = Scope::new_root(Default::default());
            let scope = root.fork();
            let registry = registry_with_runtime(&root, TestRuntime {
                messages: settled_messages(&session_id()),
                summary: Some("unused".into()),
                open_error: false,
                fail_close: false,
                cancel_on_open: false,
                open_cancelled: true,
            });
            let mut messages = scope.event_bus().subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
            let mut activities = scope.event_bus().subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
            let source = OperationSource::rpc();
            let ctx = CommandContext { session_id: Some(session_id()), extra: Default::default() };
            let operation_id = OperationIdIssuer::new().issue().unwrap();
            let operation = OperationContext::new(operation_id.clone()).with_source(source);
            let prepared = registry.prepare("/compact").unwrap();
            let result = registry.execute(&scope, Some(operation), &ctx, prepared).await;
            match result {
                Err(CoreError::Cancelled) => {}
                Err(other) => panic!("expected Cancelled from open, got {other}"),
                Ok(_) => panic!("expected cancellation from open"),
            }
            assert_single_pair(
                drain(&mut messages),
                drain(&mut activities),
                &operation_id,
                source,
                ActivityStatus::Cancelled,
                "Context operation cancelled",
                ctx.session_id.clone(),
            );
        });
    }
}
