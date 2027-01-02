mod attach_recovery;
mod background;
mod background_store;
mod child_display;
mod commands;
mod config;
mod config_bindings;
mod context;
mod dispatch_trace;
mod execution_metrics;
mod injection;
mod injection_projection;
mod injection_wake;
mod memory;
mod private_results;
mod prompt;
mod prompt_cache;
mod recovery;
mod route_state;
mod runtime;
mod runtime_state;
mod settlement;
mod status;
mod subagent;
mod tool_presentation;
mod turn;
mod util;
mod volatile;
mod workspace_moves;
#[cfg(test)]
mod workspace_move_tests;
mod workspace_scopes;

pub use config::{
    AgentKind, AgentRoleConfig, AgentRuntimeConfig, PromptCondition, RoleScope, SelectedRole,
    SystemPromptRuleConfig, TimeContextMode,
};
pub use runtime_state::{AGENT_RUNTIME_ARTIFACT_NAMESPACE, AGENT_RUNTIME_MAILBOX_NAMESPACE};

use crate::runtime::{
    DrainCommand, DrainReport, GatedIngress, IngressReceivers, RuntimeCore, TurnJob,
};
use crate::util::lock_or_recover;
use async_trait::async_trait;
use rcode_core::{
    ConfigResolutionContext, CoreError, CoreResult, Extension, QuiescePhase, Scope, ScopeFilter,
};
use rcode_protocol::topics;
use rcode_protocol::{
    AgentMailboxMessage, CommandRegistry, StatusBarRegistry, TurnSubmittedEvent,
};
use std::sync::{Arc, Mutex};

/// Maximum number of exact execution records accepted by one metrics lookup.
pub(crate) const MAX_TURN_METRICS_RECORD_IDS: usize = 2_000;
/// Maximum number of child replies returned by one standalone replay read.
pub(crate) const MAX_SESSION_REPLAY_CHILD_REPLIES: usize = 2_000;

/// Event source recorded on every event published by this extension.
pub(crate) const SOURCE: &str = "agent_runtime";
/// Soft ordering hints: optional providers/stores/tools initialize first when composed.
const AFTER: &[&str] = &[
    "config_loader",
    "session_store",
    "llm_providers",
    "tool_runtime",
];

/// Static factory used by `rcode-build` discovery (`BLD-API-01`).
///
/// Spec: AGT-API-01
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(AgentRuntimeExtension::new()))
}

/// Extension lifecycle owner for the session manager and agent loop (`AGT-API-01`).
pub struct AgentRuntimeExtension {
    runtime: runtime_state::RuntimeSlot,
    resolution: Arc<ConfigResolutionContext>,
}

/// One wakeup of the `run` ingress loop, handled after the select futures are dropped.
enum IngressStep {
    Cancelled,
    Command(Option<DrainCommand>),
    Mailbox(GatedIngress<AgentMailboxMessage>),
    Turn(GatedIngress<TurnSubmittedEvent>),
}

impl AgentRuntimeExtension {
    pub fn new() -> Self {
        Self {
            runtime: Arc::new(Mutex::new(None)),
            resolution: Arc::new(ConfigResolutionContext::new(status::system_home())),
        }
    }
}

#[async_trait]
impl Extension for AgentRuntimeExtension {
    fn name(&self) -> &str {
        "agent_runtime"
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        AFTER
    }

    /// Registers owner-static configuration evaluation and validation, early controller/spawner
    /// services, shared command/status providers, and subscriptions before `run` starts.
    ///
    /// Spec: AGT-API-01, AGT-API-02, AGT-API-09, AGT-API-10, CTR-API-02, PROTO-API-06, PROTO-API-09
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        if lock_or_recover(&self.runtime).is_some() {
            return Err(CoreError::InvalidLifecycleState {
                expected: "uninitialized",
                actual: "initialized",
            });
        }

        let bindings = config_bindings::register(scope)?;
        config::register_validator(scope, Arc::clone(&bindings))?;
        let prompt_registry = scope.get_or_init_service::<
            rcode_system_prompt_contract::SystemPromptRegistry,
            _,
        >(|| Arc::new(rcode_system_prompt_contract::SystemPromptRegistry::new()));
        crate::prompt::register_builtins(
            &prompt_registry,
            Arc::clone(&bindings),
            crate::prompt::startup_time_offset_minutes(),
        )?;
        let runtime = RuntimeCore::new_with_bindings(scope.clone(), bindings);
        runtime.register(scope)?;
        scope.set_local(&context::ACTIVE_EXECUTIONS, Arc::new(context::ActiveScopes::new()));
        let context_runtime = Arc::new(context::RuntimeContext(Arc::downgrade(&runtime)));
        scope.register_service::<context::RuntimeContext>(context_runtime.clone())?;
        scope.register_service::<dyn rcode_protocol::ContextRuntime>(context_runtime)?;
        let registry = scope.get_or_init_service::<CommandRegistry, _>(|| {
            Arc::new(CommandRegistry::default())
        });
        commands::register(&registry)?;

        let status_registry = scope.get_or_init_service::<StatusBarRegistry, _>(|| {
            Arc::new(StatusBarRegistry::default())
        });
        let captured_home = self
            .resolution
            .home_dir()
            .map(std::path::Path::to_path_buf);
        status::register_status_providers(&status_registry, captured_home)?;

        // Subscriptions are established before `run` so no submission can be lost. Ownership is
        // handed to the runtime so a quiesce phase can drain them when `run` never started.
        let turn_events = scope
            .event_bus()
            .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)?;
        let mailbox_events = scope
            .event_bus()
            .subscribe(&topics::AGENT_MAILBOX_MESSAGE, ScopeFilter::All)?;
        runtime.install_ingress_receivers(IngressReceivers {
            turn_events,
            mailbox_events,
        });

        *lock_or_recover(&self.runtime) = Some(runtime);
        Ok(())
    }

    /// Activates typed settings from the effective, startup-validated snapshot.
    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let runtime = {
            let runtime = lock_or_recover(&self.runtime);
            runtime.clone().ok_or(CoreError::InvalidLifecycleState {
                expected: "initialized",
                actual: "uninitialized",
            })?
        };
        runtime.activate_config(&scope.config())
    }

    /// Supervises session turn dispatch and mailbox routing until root cancellation, and services
    /// the `DrainProducers`/`DrainObservers` reliable-receiver fences (`AGT-API-08`).
    ///
    /// Spec: AGT-API-01, AGT-API-03, AGT-API-08
    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let runtime = {
            let runtime = lock_or_recover(&self.runtime);
            runtime.clone().ok_or(CoreError::InvalidLifecycleState {
                expected: "initialized",
                actual: "uninitialized",
            })?
        };
        runtime.ensure_activated()?;
        // Announce liveness before taking ownership so a concurrent quiesce phase fences through
        // this task instead of concluding no consumer exists.
        runtime.set_run_alive(true);
        let Some(receivers) = runtime.take_ingress_receivers_for_run().await else {
            runtime.set_run_alive(false);
            return Err(CoreError::InvalidLifecycleState {
                expected: "initialized",
                actual: "running",
            });
        };
        let Some(drain_requests) = runtime.take_drain_receiver() else {
            runtime.set_run_alive(false);
            return Err(CoreError::InvalidLifecycleState {
                expected: "initialized",
                actual: "running",
            });
        };
        let mut receivers = receivers;
        let mut drain_requests = drain_requests;
        // A run loop that starts after `DrainObservers` sealed must not consume events at all:
        // anything already queued belongs to the phase's final fence, which either drained it
        // already or is pending as a `Seal` command.
        let mut events_open = !runtime.admission.sealed();

        let result = loop {
            let step = if events_open {
                tokio::select! {
                    biased;
                    _ = scope.cancellation().cancelled() => IngressStep::Cancelled,
                    command = drain_requests.recv() => IngressStep::Command(command),
                    outcome = runtime.gated_recv(&mut receivers.mailbox_events) => {
                        IngressStep::Mailbox(outcome)
                    },
                    outcome = runtime.gated_recv(&mut receivers.turn_events) => {
                        IngressStep::Turn(outcome)
                    },
                }
            } else {
                // Event admission stopped when the seal linearized before a receive; the
                // already-queued remainder is drained by the pending `Seal` fence.
                tokio::select! {
                    biased;
                    _ = scope.cancellation().cancelled() => IngressStep::Cancelled,
                    command = drain_requests.recv() => IngressStep::Command(command),
                }
            };
            match step {
                IngressStep::Cancelled => break Ok(()),
                IngressStep::Command(Some(DrainCommand::Fence(ack))) => {
                    let report = runtime.drain_reliable_work(&mut receivers).await;
                    let _ = ack.send(report);
                }
                IngressStep::Command(Some(DrainCommand::Seal(ack))) => {
                    // Final fence: dispatch every already-queued event, then freeze so nothing
                    // published after this drain is dispatched or routed.
                    let report = runtime.drain_reliable_work(&mut receivers).await;
                    let _ = ack.send(report);
                    // Stay registered (never block a phase on a queued ack) but frozen: retries
                    // get an empty report and never consume the post-seal queue.
                    loop {
                        tokio::select! {
                            biased;
                            _ = scope.cancellation().cancelled() => break,
                            command = drain_requests.recv() => match command {
                                Some(DrainCommand::Fence(ack))
                                | Some(DrainCommand::Seal(ack)) => {
                                    let _ = ack.send(DrainReport::default());
                                }
                                None => break,
                            },
                        }
                    }
                    break Ok(());
                }
                IngressStep::Command(None) => break Ok(()),
                IngressStep::Mailbox(GatedIngress::Event(envelope, admission)) => {
                    // The admission guard spans routing so the final drain waits for it.
                    if let Err(error) = runtime.route_mailbox((*envelope.payload).clone()).await {
                        tracing::error!(error = %error.diagnostic(), "agent mailbox routing failed");
                    }
                    drop(admission);
                }
                IngressStep::Turn(GatedIngress::Event(envelope, admission)) => {
                    runtime
                        .dispatch_turn(TurnJob::from_event(envelope.payload.clone()), None)
                        .await;
                    drop(admission);
                }
                IngressStep::Mailbox(GatedIngress::Sealed)
                | IngressStep::Turn(GatedIngress::Sealed) => {
                    // The seal linearized before this receive, so nothing was dequeued. Stop
                    // consuming; the pending `Seal` fence drains what was already queued.
                    events_open = false;
                    #[cfg(test)]
                    runtime.note_test_sealed_observed();
                }
                IngressStep::Mailbox(GatedIngress::Closed)
                | IngressStep::Turn(GatedIngress::Closed) => break Ok(()),
                IngressStep::Mailbox(GatedIngress::Fatal(error))
                | IngressStep::Turn(GatedIngress::Fatal(error)) => break Err(error),
            }
        };
        runtime.set_run_alive(false);
        result
    }

    /// Phase-major graceful seal/drain fence (`AGT-API-08`).
    ///
    /// `StopIngress` only records preparation: controller, turn, and mailbox admission stay open
    /// through `DrainProducers`, which fences and drains admitted work without sealing anything.
    /// `DrainObservers` installs the durable internal seal first, drains whatever is already
    /// queued, and leaves unread root mailboxes in place without persisting. No phase cancels a
    /// session/turn or publishes `session.closed`.
    async fn quiesce(&self, _scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        let runtime = { lock_or_recover(&self.runtime).clone() };
        let Some(runtime) = runtime else {
            return Ok(());
        };
        match phase {
            // Frontends latched their own external ingress in the same reverse-topological
            // pass; this callback must not wait for or seal internal admission.
            QuiescePhase::StopIngress => Ok(()),
            QuiescePhase::DrainProducers => runtime.drain_producers().await,
            QuiescePhase::DrainObservers => runtime.drain_observers().await,
        }
    }

    /// Cancels all session scopes, emits `session.closed`, and awaits graceful turn drain.
    ///
    /// Spec: AGT-API-01, AGT-API-03
    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        let runtime = { lock_or_recover(&self.runtime).clone() };
        if let Some(runtime) = runtime {
            runtime.shutdown().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use rcode_core::{ConfigDocument, Extension, HookOutcome};
    use rcode_protocol::{
        hooks, AgentId, ContextMode, DialogMessage, FinishReason, LlmResponse, OperationContext,
        OperationIdIssuer, OperationSource, SessionController, SessionMeta, SubagentSpawner,
        SubagentSpec, TokenUsage, ToolCallRequest, ToolCallResult, ToolExecutor,
        TurnCompletionStatus, TurnId,
    };
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    fn test_operation(root: &Scope) -> OperationContext {
        let issuer = root.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
        OperationContext::new(issuer.issue().expect("issue test operation ID"))
    }

    /// Real extension/runtime pair with its ingress `run` loop executing as a runtime task and a
    /// per-instance boundary that parks both initial seal-gated receives before they poll their
    /// receivers. This makes pre-seal queueing and the post-seal-before-`Seal`-command ordering
    /// deterministic without a second OS thread (the crate does not enable tokio's
    /// `rt-multi-thread` feature).
    struct RunFixture {
        root: Scope,
        extension: Arc<AgentRuntimeExtension>,
        runtime: Arc<RuntimeCore>,
        session: SessionMeta,
        boundary: Arc<crate::runtime::IngressBoundary>,
        run: tokio::task::JoinHandle<CoreResult<()>>,
    }

    async fn run_fixture() -> RunFixture {
        let root = Scope::new_root(ConfigDocument::new());
        let extension = Arc::new(AgentRuntimeExtension::new());
        extension.init(&root).await.expect("init");
        root.config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        let early_controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller");
        assert!(matches!(
            early_controller
                .create_session(test_operation(&root), None, Vec::new(), BTreeMap::new(), None, None)
                .await,
            Err(CoreError::InvalidLifecycleState { .. })
        ));
        extension.post_init(&root).await.expect("post init");
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller");
        let session = controller
            .create_session(test_operation(&root), None, Vec::new(), BTreeMap::new(), None, None)
            .await
            .expect("create session")
            .outcome
            .meta;
        let runtime = {
            let slot = lock_or_recover(&extension.runtime);
            slot.as_ref().expect("runtime").clone()
        };
        let boundary = runtime.install_test_boundary();
        let run = {
            let extension = Arc::clone(&extension);
            let scope = root.clone();
            tokio::spawn(async move { extension.run(scope).await })
        };
        // The run loop is parked before it polls either receiver; it will not observe the seal or
        // dequeue anything until `release`.
        boundary.wait_arrived().await;
        RunFixture {
            root,
            extension,
            runtime,
            session,
            boundary,
            run,
        }
    }

    impl RunFixture {
        async fn capture(&self) -> serde_json::Value {
            let mut handles = self.runtime.live_sessions();
            handles.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
            let sessions: Vec<serde_json::Value> = handles
                .into_iter()
                .map(|handle| {
                    serde_json::json!({
                        "session_id": handle.session_id.0,
                        "mailbox": {
                            "capacity": handle.root_mailbox.capacity(),
                            "unread": handle.root_mailbox.snapshot().unread,
                        },
                    })
                })
                .collect();
            serde_json::json!({ "sessions": sessions })
        }

        async fn finish(self) {
            self.root.cancel();
            self.run
                .await
                .expect("ingress run join")
                .expect("ingress run result");
            self.extension
                .shutdown(&self.root)
                .await
                .expect("shutdown");
        }
    }

    /// All captured mailbox bodies, in session order.
    fn captured_unread_bodies(value: &serde_json::Value) -> Vec<String> {
        value["sessions"]
            .as_array()
            .expect("live sessions")
            .iter()
            .flat_map(|session| {
                session["mailbox"]["unread"]
                    .as_array()
                    .expect("unread")
                    .iter()
                    .map(|message| message["body"].as_str().expect("body").to_string())
            })
            .collect()
    }

    /// Polls a reliable receiver once without yielding; `None` means no event was queued.
    ///
    /// This is an authoritative single poll, not a yield/sleep quiescence loop.
    async fn poll_event<T: Send + Sync + 'static>(
        receiver: &mut rcode_core::EventReceiver<T>,
    ) -> Option<rcode_core::EventEnvelope<T>> {
        tokio::select! {
            biased;
            event = receiver.recv() => event,
            _ = std::future::ready(()) => None,
        }
    }

    /// `AGT-API-08`/`AGT-ACC-10`: a mailbox publication queued before the durable ingress seal is
    /// never lost. The sealed ingress leaves it in the reliable receiver, and the phase's final
    /// fence routes it into the live mailbox exactly once before capture.
    #[tokio::test]
    async fn pre_seal_queued_mailbox_is_routed_exactly_once() {
        let fixture = run_fixture().await;

        // The run loop is parked before its first receive: publish while the ingress is still
        // open, then seal before releasing it.
        fixture
            .root
            .event_bus()
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                &fixture.root,
                SOURCE,
                None,
                AgentMailboxMessage {
                    session_id: fixture.session.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: AgentId::new(format!("{}.agent-0", fixture.session.session_id.0)),
                    kind: "note".to_string(),
                    body: "pre-seal-queued".to_string(),
                    message_id: rcode_protocol::MessageId::new("pre-seal-queued"),
                },
            )
            .await
            .expect("publish mailbox message");
        fixture.runtime.seal_ingress();
        fixture.boundary.release();
        fixture.runtime.wait_test_sealed_observed().await;

        let live = fixture.runtime.live_sessions();
        assert_eq!(live.len(), 1);
        assert!(
            live[0].root_mailbox.snapshot().unread.is_empty(),
            "the sealed ingress must leave queued work to the final fence"
        );

        fixture
            .extension
            .quiesce(&fixture.root, QuiescePhase::DrainObservers)
            .await
            .expect("drain observers");

        let value = fixture.capture().await;
        assert_eq!(
            captured_unread_bodies(&value),
            vec!["pre-seal-queued".to_string()]
        );
        fixture.finish().await;
    }

    /// `AGT-API-08`/`AGT-ACC-10`: a turn submission queued before the durable ingress seal is
    /// never lost. The sealed ingress leaves it queued, and the phase's final fence dispatches it
    /// exactly once before capture.
    #[tokio::test]
    async fn pre_seal_queued_turn_is_dispatched_exactly_once() {
        let fixture = run_fixture().await;
        let turn_id = TurnId::new("pre-seal-turn");
        let mut completed = fixture
            .root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("completed subscription");

        fixture
            .root
            .event_bus()
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                &fixture.root,
                SOURCE,
                None,
                TurnSubmittedEvent { session_id: fixture.session.session_id.clone(),
                turn_id: turn_id.clone(),
                input: "pre-seal".to_string(), images: Vec::new(), source_frontend: "test".to_string(), source: OperationSource::Internal,
                operation_id: None, },
            )
            .await
            .expect("publish turn");
        fixture.runtime.seal_ingress();
        fixture.boundary.release();
        fixture.runtime.wait_test_sealed_observed().await;

        assert!(
            poll_event(&mut completed).await.is_none(),
            "the sealed ingress dispatched a pre-seal turn"
        );

        fixture
            .extension
            .quiesce(&fixture.root, QuiescePhase::DrainObservers)
            .await
            .expect("drain observers");

        let event = completed.recv().await.expect("turn completion");
        assert_eq!(event.payload.turn_id, turn_id);
        assert!(
            poll_event(&mut completed).await.is_none(),
            "duplicate turn completion"
        );

        let value = fixture.capture().await;
        assert_eq!(value["sessions"].as_array().expect("sessions").len(), 1);
        fixture.finish().await;
    }

    /// `AGT-API-08`/`AGT-ACC-10`: after the final fence returns, a new mailbox or turn publication
    /// is neither routed nor dispatched, so the drained live state remains unchanged.
    #[tokio::test]
    async fn post_fence_publications_are_not_routed_or_dispatched() {
        let fixture = run_fixture().await;
        let mut completed = fixture
            .root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("completed subscription");

        fixture.runtime.seal_ingress();
        fixture.boundary.release();
        fixture.runtime.wait_test_sealed_observed().await;
        fixture
            .extension
            .quiesce(&fixture.root, QuiescePhase::DrainObservers)
            .await
            .expect("drain observers");
        let before = fixture.capture().await;

        fixture
            .root
            .event_bus()
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                &fixture.root,
                SOURCE,
                None,
                AgentMailboxMessage {
                    session_id: fixture.session.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: AgentId::new(format!("{}.agent-0", fixture.session.session_id.0)),
                    kind: "note".to_string(),
                    body: "post-fence-mail".to_string(),
                    message_id: rcode_protocol::MessageId::new("post-fence-mail"),
                },
            )
            .await
            .expect("publish post-fence mailbox message");
        fixture
            .root
            .event_bus()
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                &fixture.root,
                SOURCE,
                None,
                TurnSubmittedEvent { session_id: fixture.session.session_id.clone(),
                turn_id: TurnId::new("post-fence-turn"),
                input: "post-fence".to_string(), images: Vec::new(), source_frontend: "test".to_string(), source: OperationSource::Internal,
                operation_id: None, },
            )
            .await
            .expect("publish post-fence turn");

        let live = fixture.runtime.live_sessions();
        assert_eq!(live.len(), 1);
        assert!(
            live[0].root_mailbox.snapshot().unread.is_empty(),
            "a post-fence mailbox publication must not be routed"
        );
        assert!(
            poll_event(&mut completed).await.is_none(),
            "a post-fence turn publication was dispatched"
        );

        let after = fixture.capture().await;
        assert_eq!(
            before, after,
            "post-fence publications must not change the drained live state"
        );
        fixture.finish().await;
    }

    /// `AGT-API-08`/`AGT-ACC-10` trusted seal race: a publication made after the durable seal but
    /// before the final fence completes may be processed or lost. The contract requires neither
    /// outcome; it must never be duplicated, and after the fence completes it must not be routed
    /// or dispatched.
    #[tokio::test]
    async fn seal_to_fence_race_has_no_required_outcome() {
        let fixture = run_fixture().await;
        let turn_id = TurnId::new("race-turn");
        let mut completed = fixture
            .root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("completed subscription");

        fixture.runtime.seal_ingress();
        // After the seal, while the run loop is still parked before its first receive and the
        // final fence has not run: trusted semantics allow this work to be processed or lost.
        fixture
            .root
            .event_bus()
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                &fixture.root,
                SOURCE,
                None,
                AgentMailboxMessage {
                    session_id: fixture.session.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: AgentId::new(format!("{}.agent-0", fixture.session.session_id.0)),
                    kind: "note".to_string(),
                    body: "race-mail".to_string(),
                    message_id: rcode_protocol::MessageId::new("race-mail"),
                },
            )
            .await
            .expect("publish racy mailbox message");
        fixture
            .root
            .event_bus()
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                &fixture.root,
                SOURCE,
                None,
                TurnSubmittedEvent { session_id: fixture.session.session_id.clone(),
                turn_id: turn_id.clone(),
                input: "race".to_string(), images: Vec::new(), source_frontend: "test".to_string(), source: OperationSource::Internal,
                operation_id: None, },
            )
            .await
            .expect("publish racy turn");
        fixture.boundary.release();
        fixture.runtime.wait_test_sealed_observed().await;

        // The normal ingress sealed before polling either receiver: a post-seal publication is
        // still queued and must not be routed or dispatched by the ingress. Its later fate at the
        // final fence is intentionally unconstrained below.
        let live = fixture.runtime.live_sessions();
        assert_eq!(live.len(), 1);
        assert!(
            live[0].root_mailbox.snapshot().unread.is_empty(),
            "the sealed ingress must not route a post-seal publication"
        );
        assert!(
            poll_event(&mut completed).await.is_none(),
            "the sealed ingress must not dispatch a post-seal publication"
        );

        fixture
            .extension
            .quiesce(&fixture.root, QuiescePhase::DrainObservers)
            .await
            .expect("drain observers");

        // Neither processed nor lost is required; a second queued completion would be a
        // duplicate. Both checks are authoritative single polls, not yield quiescence.
        let _first = poll_event(&mut completed).await;
        assert!(
            poll_event(&mut completed).await.is_none(),
            "the seal-to-fence race must not duplicate a turn completion"
        );
        let value = fixture.capture().await;
        let race_copies = captured_unread_bodies(&value)
            .into_iter()
            .filter(|body| body.as_str() == "race-mail")
            .count();
        assert!(
            race_copies <= 1,
            "the seal-to-fence race must not duplicate a mailbox message"
        );

        // Once the fence has returned, no new publication may be routed or dispatched. Subscribe
        // now so a post-fence completion cannot be confused with an earlier race completion.
        let mut post_fence_completed = fixture
            .root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("post-fence completed subscription");
        fixture
            .root
            .event_bus()
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                &fixture.root,
                SOURCE,
                None,
                AgentMailboxMessage {
                    session_id: fixture.session.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: AgentId::new(format!("{}.agent-0", fixture.session.session_id.0)),
                    kind: "note".to_string(),
                    body: "post-fence-mail".to_string(),
                    message_id: rcode_protocol::MessageId::new("post-fence-mail"),
                },
            )
            .await
            .expect("publish post-fence mailbox message");
        fixture
            .root
            .event_bus()
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                &fixture.root,
                SOURCE,
                None,
                TurnSubmittedEvent { session_id: fixture.session.session_id.clone(),
                turn_id: TurnId::new("post-fence-turn"),
                input: "post-fence".to_string(), images: Vec::new(), source_frontend: "test".to_string(), source: OperationSource::Internal,
                operation_id: None, },
            )
            .await
            .expect("publish post-fence turn");

        let live = fixture.runtime.live_sessions();
        assert_eq!(live.len(), 1);
        assert!(
            live[0].root_mailbox.snapshot().unread.is_empty(),
            "a post-fence mailbox publication must not be routed"
        );
        assert!(
            poll_event(&mut post_fence_completed).await.is_none(),
            "a post-fence turn publication was dispatched"
        );

        fixture.finish().await;
    }

    fn unit_text_response(content: &str) -> LlmResponse {
        LlmResponse {
            message: DialogMessage::assistant(content.to_string(), Vec::new(), 1),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage {
                input_tokens: 1,
                output_tokens: 1,
                measured: Default::default(),
            },
            request_output_duration_ns: None,
            extra: serde_json::Map::new(),
        }
    }

    fn unit_tool_response(content: &str, calls: Vec<ToolCallRequest>) -> LlmResponse {
        LlmResponse {
            message: DialogMessage::assistant(content.to_string(), calls, 1),
            finish_reason: FinishReason::ToolCalls,
            usage: TokenUsage {
                input_tokens: 1,
                output_tokens: 1,
                measured: Default::default(),
            },
            request_output_duration_ns: None,
            extra: serde_json::Map::new(),
        }
    }

    fn unit_tool_call(id: &str, name: &str) -> ToolCallRequest {
        ToolCallRequest {
            id: id.to_string(),
            name: name.to_string(),
            arguments: serde_json::Map::new(),
        }
    }

    struct SpawnExecutor;

    #[async_trait]
    impl ToolExecutor for SpawnExecutor {
        async fn execute_batch(
            &self,
            scope: &Scope,
            _batch_id: String,
            calls: Vec<ToolCallRequest>,
        ) -> CoreResult<Vec<ToolCallResult>> {
            let spawner = scope.require_service::<dyn SubagentSpawner>()?;
            let result = spawner
                .run_subagent(
                    scope,
                    None,
                    SubagentSpec {
                        name: "spawn executor child".to_string(),
                        role: None,
                        task: "child task".to_string(),
                        context_mode: ContextMode::Isolated,
                        system_prompt_override: None,
                        provider_override: None,
                        model_override: None,
                        thinking_level: None,
                        allowed_tools: None,
                        max_iterations: None,
                        timeout_ms: None,
                        extra: serde_json::Map::new(),
                    },
                )
                .await?;
            assert_eq!(result.status, TurnCompletionStatus::Completed);
            assert_eq!(result.output, "child-done");
            Ok(calls
                .into_iter()
                .map(|call| ToolCallResult { call_id: call.id,
                name: call.name,
                output: "executed".to_string(),
                is_error: false, truncated: false, images: Vec::new(),  })
                .collect())
        }
    }

    /// `AGT-API-08`/`AGT-ACC-10`: a mailbox delivery and a turn queued before the durable seal
    /// are both drained by the final fence; the mailbox is routed first, so the dispatched turn
    /// consumes it on its first iteration and the unread capture does not retain it.
    #[tokio::test]
    async fn pre_seal_queued_mailbox_and_turn_are_fenced_mailbox_first() {
        let fixture = run_fixture().await;
        let turn_id = TurnId::new("combined-turn");
        let mut completed = fixture
            .root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("completed subscription");

        fixture
            .root
            .event_bus()
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                &fixture.root,
                SOURCE,
                None,
                AgentMailboxMessage {
                    session_id: fixture.session.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: AgentId::new(format!("{}.agent-0", fixture.session.session_id.0)),
                    kind: "note".to_string(),
                    body: "combined-mail".to_string(),
                    message_id: rcode_protocol::MessageId::new("combined-mail"),
                },
            )
            .await
            .expect("publish mailbox message");
        fixture
            .root
            .event_bus()
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                &fixture.root,
                SOURCE,
                None,
                TurnSubmittedEvent { session_id: fixture.session.session_id.clone(),
                turn_id: turn_id.clone(),
                input: "combined-input".to_string(), images: Vec::new(), source_frontend: "test".to_string(), source: OperationSource::Internal,
                operation_id: None, },
            )
            .await
            .expect("publish turn");
        fixture.runtime.seal_ingress();
        fixture.boundary.release();
        fixture.runtime.wait_test_sealed_observed().await;

        let live = fixture.runtime.live_sessions();
        assert_eq!(live.len(), 1);
        assert!(
            live[0].root_mailbox.snapshot().unread.is_empty(),
            "the sealed ingress must leave both queued events for the final fence"
        );

        fixture
            .extension
            .quiesce(&fixture.root, QuiescePhase::DrainObservers)
            .await
            .expect("drain observers");

        let event = completed.recv().await.expect("turn completion");
        assert_eq!(event.payload.turn_id, turn_id);
        assert!(
            poll_event(&mut completed).await.is_none(),
            "duplicate turn completion"
        );
        let value = fixture.capture().await;
        assert!(
            captured_unread_bodies(&value).is_empty(),
            "the dispatched turn must have consumed the mailbox routed by the same fence"
        );
        fixture.finish().await;
    }

    /// `AGT-API-08`/`AGT-ACC-10`: a turn dispatched by `DrainObservers`' final fence that spawns a
    /// nested child keeps the phase waiting for the child tree; capture is not reached while the
    /// child is held.
    #[tokio::test]
    async fn drain_observers_final_fence_waits_for_a_nested_child_before_drained() {
        let fixture = run_fixture().await;
        let parent_turn = TurnId::new("final-fence-parent");
        let hook_parent_turn = parent_turn.clone();
        let parent_iterations = Arc::new(AtomicUsize::new(0));
        let child_entered = Arc::new(Notify::new());
        let child_release = Arc::new(Notify::new());
        let hook_parent_iterations = Arc::clone(&parent_iterations);
        let hook_child_entered = Arc::clone(&child_entered);
        let hook_child_release = Arc::clone(&child_release);

        fixture
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                move |_scope, payload| {
                    if payload.turn_id == hook_parent_turn {
                        let iteration = hook_parent_iterations.fetch_add(1, Ordering::SeqCst);
                        payload.short_circuit_response = Some(if iteration == 0 {
                            unit_tool_response(
                                "spawning",
                                vec![unit_tool_call("call-1", "spawn-child")],
                            )
                        } else {
                            unit_text_response("parent-done")
                        });
                        Box::pin(async { Ok(HookOutcome::ShortCircuit) })
                    } else {
                        payload.short_circuit_response = Some(unit_text_response("child-done"));
                        let entered = Arc::clone(&hook_child_entered);
                        let release = Arc::clone(&hook_child_release);
                        Box::pin(async move {
                            entered.notify_one();
                            release.notified().await;
                            Ok(HookOutcome::ShortCircuit)
                        })
                    }
                },
            )
            .expect("llm before-request hook");
        fixture
            .root
            .register_service::<dyn ToolExecutor>(Arc::new(SpawnExecutor))
            .expect("tool executor service");

        let mut completed = fixture
            .root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
            .expect("completed subscription");
        fixture
            .root
            .event_bus()
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                &fixture.root,
                SOURCE,
                None,
                TurnSubmittedEvent { session_id: fixture.session.session_id.clone(),
                turn_id: parent_turn.clone(),
                input: "parent-input".to_string(), images: Vec::new(), source_frontend: "test".to_string(), source: OperationSource::Internal,
                operation_id: None, },
            )
            .await
            .expect("publish parent turn");
        fixture.runtime.seal_ingress();
        fixture.boundary.release();
        fixture.runtime.wait_test_sealed_observed().await;

        let extension = Arc::clone(&fixture.extension);
        let root = fixture.root.clone();
        let drain = tokio::spawn(async move {
            extension
                .quiesce(&root, QuiescePhase::DrainObservers)
                .await
        });
        child_entered.notified().await;
        assert!(
            !drain.is_finished(),
            "DrainObservers completed while the final-fence nested child was held"
        );
        child_release.notify_one();

        let completion = loop {
            let envelope = completed.recv().await.expect("turn completion channel");
            if envelope.payload.turn_id == parent_turn {
                break (*envelope.payload).clone();
            }
        };
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        assert_eq!(completion.final_content.as_deref(), Some("parent-done"));
        drain
            .await
            .expect("drain task join")
            .expect("drain observers");

        let value = fixture.capture().await;
        assert_eq!(
            value["sessions"].as_array().expect("sessions").len(),
            1
        );
        fixture.finish().await;
    }
}
