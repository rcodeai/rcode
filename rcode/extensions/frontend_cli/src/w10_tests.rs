//! W10 targeted cross-surface acceptance tests (`CLI-API-06/09`, `CLI-ACC-27`, `CLI-ACC-29`).

use super::*;
use crate::plain::PlainSurface;
use async_trait::async_trait;
use rcode_protocol::{
    ApprovalOperation, ApprovalRequest, CallerCommand, CallerCommandResult, CommandArgCardinality,
    CommandArgKind, CommandArgSpec, CommandAlternative, CommandCandidateSource, CommandGrammar,
    CommandInputSource, CommandSpec, RegisteredCommand, SegmentedCandidate, SharedCommand,
};
use rcode_workspace_trust_contract::{
    WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustSnapshot,
};
use serde_json::Map;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

const SCOPED_SOURCE_KEY: &str = "w10.scoped.targets";
const SAVE_COMMAND: &str = "/w10save";
const COMPLETION_COMMAND: &str = "/w10scope";

struct MemWriter(Arc<Mutex<Vec<u8>>>);

impl tokio::io::AsyncWrite for MemWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.0.lock().expect("mem writer lock").extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn plain_with_mem_output(buf: &Arc<Mutex<Vec<u8>>>) -> PlainSurface {
    PlainSurface::new(
        Box::new(tokio::io::BufReader::new(tokio::io::empty())),
        Box::new(MemWriter(Arc::clone(buf))),
    )
}

fn mem_output_text(buf: &Arc<Mutex<Vec<u8>>>) -> String {
    String::from_utf8(buf.lock().expect("mem writer lock").clone())
        .expect("plain output is UTF-8")
}

struct HarnessSurface<S> {
    inner: Arc<tokio::sync::Mutex<S>>,
    outputs: Arc<Mutex<Vec<String>>>,
    generations: Arc<Mutex<Vec<Option<u64>>>>,
    accepts_busy: bool,
    isolates: bool,
}

struct Handles<S> {
    inner: Arc<tokio::sync::Mutex<S>>,
    outputs: Arc<Mutex<Vec<String>>>,
    generations: Arc<Mutex<Vec<Option<u64>>>>,
}

fn wrap_surface<S: Surface + 'static>(surface: S) -> (Box<dyn Surface>, Handles<S>) {
    let accepts_busy = surface.accepts_input_while_busy();
    let isolates = surface.isolates_session_transcripts();
    let inner = Arc::new(tokio::sync::Mutex::new(surface));
    let outputs = Arc::new(Mutex::new(Vec::new()));
    let generations = Arc::new(Mutex::new(Vec::new()));
    let wrapper = HarnessSurface {
        inner: Arc::clone(&inner),
        outputs: Arc::clone(&outputs),
        generations: Arc::clone(&generations),
        accepts_busy,
        isolates,
    };
    (
        Box::new(wrapper),
        Handles {
            inner,
            outputs,
            generations,
        },
    )
}

#[async_trait]
impl<S: Surface> Surface for HarnessSurface<S> {
    fn accepts_input_while_busy(&self) -> bool {
        self.accepts_busy
    }

    fn isolates_session_transcripts(&self) -> bool {
        self.isolates
    }

    async fn set_approvals(&mut self, requests: &[ApprovalRequest]) -> CoreResult<()> {
        self.inner.lock().await.set_approvals(requests).await
    }

    async fn write(&mut self, kind: OutputKind, content: &str, stream_chunk: bool) -> CoreResult<()> {
        self.outputs.lock().expect("outputs lock").push(content.to_string());
        self.inner.lock().await.write(kind, content, stream_chunk).await
    }

    async fn write_private(&mut self, text: &str) -> CoreResult<()> {
        self.outputs.lock().expect("outputs lock").push(text.to_string());
        self.inner.lock().await.write_private(text).await
    }

    async fn write_presentation(
        &mut self,
        session_id: Option<&SessionId>,
        output: &CommandOutput,
    ) -> CoreResult<()> {
        self.outputs.lock().expect("outputs lock").push(output.content.clone());
        self.inner.lock().await.write_presentation(session_id, output).await
    }

    async fn finish_stream(&mut self) -> CoreResult<()> {
        self.inner.lock().await.finish_stream().await
    }

    async fn show_prompt(&mut self, prompt: &str) -> CoreResult<()> {
        self.inner.lock().await.show_prompt(prompt).await
    }

    fn set_input_preview_generation(&mut self, generation: Option<u64>) {
        self.generations
            .lock()
            .expect("generations lock")
            .push(generation);
        let mut inner = self.inner.try_lock().expect("uncontended preview generation lock");
        inner.set_input_preview_generation(generation);
    }

    fn set_trust_completion_granted(&mut self, granted: &BTreeSet<String>) {
        if let Ok(mut inner) = self.inner.try_lock() {
            inner.set_trust_completion_granted(granted);
        }
    }

    fn completion_draft(&self) -> Option<(String, usize)> {
        self.inner.try_lock().ok()?.completion_draft()
    }

    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> {
        self.inner.lock().await.next_input().await
    }

    fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()> {
        let mut inner = self.inner.try_lock().expect("uncontended surface sync");
        inner.sync(view)
    }

    #[cfg(feature = "tui")]
    fn echo_submitted(&mut self, input: &str) -> std::io::Result<()> {
        let mut inner = self
            .inner
            .try_lock()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "surface busy"))?;
        inner.echo_submitted(input)
    }
}

fn ui_with_surface(scope: &Scope, surface: Box<dyn Surface>) -> Ui {
    let events = EventStreams::subscribe(scope).expect("event subscriptions");
    Ui::new(
        scope.clone(),
        Arc::new(Mutex::new(CliState::default())),
        Arc::new(DrainControl::new()),
        surface,
        events,
        Arc::new(ConfigResolutionContext::new(None)),
    )
}

fn session_meta(id: &str, dir: Option<PathBuf>) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(id),
        title: None,
        directory: dir,
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: Map::new(),
    }
}

fn count_entry(entries: &[String], needle: &str) -> usize {
    entries.iter().filter(|entry| entry.as_str() == needle).count()
}

fn last_generation(generations: &Arc<Mutex<Vec<Option<u64>>>>) -> Option<Option<u64>> {
    generations
        .lock()
        .expect("generations lock")
        .last()
        .copied()
}

// --- Scoped completion caller ---

#[derive(Clone, Debug)]
struct CompletionObservation {
    scope_id: ScopeId,
    session_id: Option<SessionId>,
    extra_empty: bool,
    has_extra_key: bool,
}

struct ScopedCompletionCaller {
    spec: CommandSpec,
    observations: Arc<Mutex<Vec<CompletionObservation>>>,
}

impl ScopedCompletionCaller {
    fn new(observations: Arc<Mutex<Vec<CompletionObservation>>>) -> Self {
        Self {
            spec: CommandSpec {
                name: COMPLETION_COMMAND.to_string(),
                aliases: Vec::new(),
                summary: "complete workspace scoped names".to_string(),
                grammar: CommandGrammar {
                    alternatives: vec![CommandAlternative {
                        arguments: vec![CommandArgSpec {
                            name: "target".to_string(),
                            syntax_label: None,
                            kind: CommandArgKind::Token,
                            cardinality: CommandArgCardinality::Optional,
                            candidate_source: Some(CommandCandidateSource::Context {
                                key: SCOPED_SOURCE_KEY.to_string(),
                            }),
                            raw_syntax: None,
                        }],
                        options: Vec::new(),
                        input_policy: None,
                    }],
                },
                input_policy: rcode_protocol::CommandInputPolicy {
                    history: CommandHistory::None,
                    echo: false,
                },
            },
            observations,
        }
    }
}

#[async_trait]
impl CallerCommand for ScopedCompletionCaller {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn input_sources_for_input(
        &self,
        scope: &Scope,
        _context: &rcode_protocol::CommandInputContext,
    ) -> Vec<CommandInputSource> {
        let context = scope.service::<CommandContext>();
        let session_id = context.as_ref().and_then(|ctx| ctx.session_id.clone());
        self.observations
            .lock()
            .expect("completion observations lock")
            .push(CompletionObservation {
                scope_id: scope.id(),
                session_id: session_id.clone(),
                extra_empty: context.as_ref().map_or(true, |ctx| ctx.extra.is_empty()),
                has_extra_key: context
                    .as_ref()
                    .and_then(|ctx| serde_json::to_value(&**ctx).ok())
                    .and_then(|value| value.as_object().map(|obj| obj.contains_key("extra")))
                    .unwrap_or(false),
            });
        let value = if session_id.is_some() {
            "ws-proj-db"
        } else {
            "global-only-item"
        };
        vec![CommandInputSource {
            key: SCOPED_SOURCE_KEY,
            candidates: vec![SegmentedCandidate {
                value: value.to_string(),
                boundaries: Vec::new(),
                label: value.to_string(),
                description: "safe target candidate".to_string(),
            }],
            list_separator: None,
        }]
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _caller: &mut CommandCaller,
        _operation: Option<OperationContext>,
        _context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        Ok(CallerCommandResult {
            operation_id: None,
            output: CommandOutput::presented(Presentation::message("w10-scope-preview"), false),
        })
    }
}

fn register_caller_registry(
    scope: &Scope,
    callers: Vec<Arc<dyn CallerCommand>>,
) -> Arc<CommandRegistry> {
    let registry = Arc::new(CommandRegistry::new());
    for caller in callers {
        registry.register_caller(caller).expect("caller command registers");
    }
    scope
        .register_service::<CommandRegistry>(Arc::clone(&registry))
        .expect("registry service registers");
    registry
}

#[tokio::test]
async fn w10_plain_completion_child_context_same_workspace_and_global_only_fallback() {
    let scope = Scope::new_root(rcode_core::ConfigDocument::new());
    let root_id = scope.id();
    assert!(scope.service::<CommandContext>().is_none());
    let observations = Arc::new(Mutex::new(Vec::new()));
    register_caller_registry(
        &scope,
        vec![Arc::new(ScopedCompletionCaller::new(Arc::clone(&observations)))],
    );
    let plain_buf = Arc::new(Mutex::new(Vec::new()));
    let (surface, handles) = wrap_surface(plain_with_mem_output(&plain_buf));
    let mut ui = ui_with_surface(&scope, surface);

    let shared_dir = PathBuf::from("/tmp/w10-shared-workspace");
    let a1 = SessionId::new("w10-a1");
    let a2 = SessionId::new("w10-a2");
    {
        let mut state = lock(&ui.state);
        state.sessions.push(session_meta("w10-a1", Some(shared_dir.clone())));
        state.sessions.push(session_meta("w10-a2", Some(shared_dir)));
        state.focused = Some(a1.clone());
    }

    let draft = format!("{COMPLETION_COMMAND} ");
    for focused in [a1.clone(), a2.clone()] {
        lock(&ui.state).focused = Some(focused.clone());
        ui.handle_input(InputEvent::InputChanged {
            input: draft.clone(),
            cursor: draft.len(),
        })
        .await
        .expect("Plain caller completion refreshes");
        let sources = ui.command_inputs.completion_sources(&draft);
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].candidates[0].value, "ws-proj-db");
    }

    // Same workspace, no attached/focused Session: fail closed to global-only candidates.
    lock(&ui.state).focused = None;
    ui.handle_input(InputEvent::InputChanged {
        input: draft.clone(),
        cursor: draft.len(),
    })
    .await
    .expect("unfocused completion refreshes");
    let sources = ui.command_inputs.completion_sources(&draft);
    assert_eq!(sources[0].candidates[0].value, "global-only-item");

    let observed = observations.lock().expect("observations lock");
    assert_eq!(observed.len(), 3);
    assert_eq!(observed[0].session_id.as_ref(), Some(&a1));
    assert_eq!(observed[1].session_id.as_ref(), Some(&a2));
    assert_eq!(observed[2].session_id, None);
    for entry in &*observed {
        assert_ne!(entry.scope_id, root_id, "context lives on ephemeral child scope");
        assert!(entry.extra_empty && !entry.has_extra_key);
    }
    drop(observed);
    assert!(
        scope.service::<CommandContext>().is_none(),
        "root scope never carries CommandContext before or after sequential completions"
    );
    assert!(
        !mem_output_text(&plain_buf).contains("ws-proj-db"),
        "private completion candidates are never written to Plain output"
    );
    assert!(handles.generations.lock().expect("gen lock").is_empty());
}

// --- Guarded confirmation caller ---

#[derive(Clone, Debug)]
struct SaveContinuation {
    session_id: Option<SessionId>,
    target: String,
}

struct ScopedSaveCaller {
    spec: CommandSpec,
    save_calls: Arc<AtomicUsize>,
}

impl ScopedSaveCaller {
    fn new(save_calls: Arc<AtomicUsize>) -> Self {
        let literal = |value: &str| CommandArgSpec {
            name: "action".to_string(),
            syntax_label: None,
            kind: CommandArgKind::Literal {
                value: value.to_string(),
                description: format!("w10 save {value}"),
            },
            cardinality: CommandArgCardinality::Required,
            candidate_source: None,
            raw_syntax: None,
        };
        Self {
            spec: CommandSpec {
                name: SAVE_COMMAND.to_string(),
                aliases: Vec::new(),
                summary: "preview or apply a scoped save".to_string(),
                grammar: CommandGrammar {
                    alternatives: vec![
                        CommandAlternative {
                            arguments: vec![literal("preview")],
                            options: Vec::new(),
                            input_policy: None,
                        },
                        CommandAlternative {
                            arguments: vec![
                                literal("apply"),
                                CommandArgSpec {
                                    name: "target".to_string(),
                                    syntax_label: None,
                                    kind: CommandArgKind::Token,
                                    cardinality: CommandArgCardinality::Required,
                                    candidate_source: None,
                                    raw_syntax: None,
                                },
                            ],
                            options: Vec::new(),
                            input_policy: None,
                        },
                    ],
                },
                input_policy: rcode_protocol::CommandInputPolicy {
                    history: CommandHistory::None,
                    echo: false,
                },
            },
            save_calls,
        }
    }
}

#[async_trait]
impl CallerCommand for ScopedSaveCaller {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn confirmation(&self, invocation: &CommandInvocation) -> CommandConfirmation {
        if invocation.arguments.iter().any(|arg| arg.value == "apply") {
            CommandConfirmation::Confirm
        } else {
            CommandConfirmation::Preview
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        caller: &mut CommandCaller,
        _operation: Option<OperationContext>,
        context: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        let is_apply = invocation.arguments.iter().any(|arg| arg.value == "apply");
        if !is_apply {
            caller.set_confirmation(SaveContinuation {
                session_id: context.session_id.clone(),
                target: "project-shared".to_string(),
            });
            return Ok(CallerCommandResult {
                operation_id: None,
                output: CommandOutput::presented(Presentation::message("w10-preview"), false),
            });
        }
        let target = invocation
            .arguments
            .iter()
            .find(|arg| arg.name == "target")
            .map(|arg| arg.value.clone())
            .unwrap_or_default();
        let focused = context.session_id.clone();
        let consumed = caller
            .take_confirmation_if::<SaveContinuation>(|pending| {
                pending.session_id == focused && pending.target == target
            })
            .is_some();
        let (text, is_error) = if consumed {
            self.save_calls.fetch_add(1, Ordering::SeqCst);
            ("w10-saved", false)
        } else {
            ("w10-mismatch-retained", true)
        };
        Ok(CallerCommandResult {
            operation_id: None,
            output: CommandOutput::presented(Presentation::message(text), is_error),
        })
    }
}

#[tokio::test]
async fn w10_plain_guarded_confirmation_retains_mismatch_and_consumes_once() {
    let scope = Scope::new_root(rcode_core::ConfigDocument::new());
    let save_calls = Arc::new(AtomicUsize::new(0));
    register_caller_registry(
        &scope,
        vec![Arc::new(ScopedSaveCaller::new(Arc::clone(&save_calls)))],
    );
    let mut operation_messages = scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message subscription");
    let plain_buf = Arc::new(Mutex::new(Vec::new()));
    let (surface, handles) = wrap_surface(plain_with_mem_output(&plain_buf));
    let mut ui = ui_with_surface(&scope, surface);
    let session_a = SessionId::new("w10-plain-a");
    let session_b = SessionId::new("w10-plain-b");
    {
        let mut state = lock(&ui.state);
        state.sessions.push(session_meta("w10-plain-a", None));
        state.sessions.push(session_meta("w10-plain-b", None));
        state.focused = Some(session_a.clone());
    }
    ui.refresh_command_view().expect("command view refreshes");

    ui.handle_submitted_line("/w10save preview", None)
        .await
        .expect("preview executes");
    let g = ui.pending_confirmation.as_ref().expect("preview armed").generation;
    let next_generation_after_arm = ui.next_confirmation_generation;
    assert_eq!(
        handles.inner.lock().await.armed_preview_generation(),
        Some(g),
        "real PlainSurface input generation armed after preview delivery"
    );

    lock(&ui.state).focused = Some(session_b);
    ui.handle_input(InputEvent::SubmittedLine {
        line: "/w10save apply project-shared".to_string(),
        preview_generation: Some(g),
    })
    .await
    .expect("focus-switched mismatch confirm executes");
    assert_eq!(save_calls.load(Ordering::SeqCst), 0);
    assert!(ui.command_caller.has_confirmation());
    assert_eq!(
        ui.pending_confirmation.as_ref().map(|pending| pending.generation),
        Some(g)
    );
    assert_eq!(
        handles.inner.lock().await.armed_preview_generation(),
        Some(g),
        "mismatch leaves real PlainSurface generation g armed"
    );
    assert_eq!(ui.next_confirmation_generation, next_generation_after_arm);
    assert_eq!(
        handles.outputs.lock().expect("outputs").last().map(String::as_str),
        Some("w10-mismatch-retained")
    );

    lock(&ui.state).focused = Some(session_a);
    ui.handle_input(InputEvent::SubmittedLine {
        line: "/w10save apply other-target".to_string(),
        preview_generation: Some(g),
    })
    .await
    .expect("target-mismatch confirm executes");
    assert_eq!(save_calls.load(Ordering::SeqCst), 0);
    assert!(ui.command_caller.has_confirmation());
    assert_eq!(handles.inner.lock().await.armed_preview_generation(), Some(g));

    ui.handle_input(InputEvent::SubmittedLine {
        line: "/w10save apply project-shared".to_string(),
        preview_generation: Some(g),
    })
    .await
    .expect("matching confirm consumes");
    assert_eq!(save_calls.load(Ordering::SeqCst), 1);
    assert!(!ui.command_caller.has_confirmation());
    assert!(ui.pending_confirmation.is_none());
    assert_eq!(handles.inner.lock().await.armed_preview_generation(), None);
    assert!(mem_output_text(&plain_buf).contains("w10-mismatch-retained"));

    ui.handle_input(InputEvent::SubmittedLine {
        line: "/w10save apply project-shared".to_string(),
        preview_generation: Some(g),
    })
    .await
    .expect("replay fails closed");
    assert_eq!(save_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        handles.outputs.lock().expect("outputs").last().map(String::as_str),
        Some("the command preview is no longer available")
    );
    assert_eq!(handles.inner.lock().await.armed_preview_generation(), None);

    // Race-safe stale disarm against a newer armed generation g'.
    let g_new = g.checked_add(50).expect("generation headroom");
    ui.pending_confirmation = Some(ArmedCommandConfirmation {
        command_name: SAVE_COMMAND.to_string(),
        generation: g_new,
    });
    ui.surface.set_input_preview_generation(Some(g_new));
    ui.clear_consumed_ingress_confirmation(g);
    assert_eq!(
        ui.pending_confirmation.as_ref().map(|pending| pending.generation),
        Some(g_new)
    );
    assert_eq!(handles.inner.lock().await.armed_preview_generation(), Some(g_new));
    ui.clear_consumed_ingress_confirmation(g_new);
    assert_eq!(handles.inner.lock().await.armed_preview_generation(), None);
    assert_eq!(
        last_generation(&handles.generations),
        Some(None),
        "surface disarm ran only for matching generation"
    );
    tokio::task::yield_now().await;
    assert!(
        operation_messages
            .drain_observer_snapshot()
            .unwrap_or_default()
            .is_empty(),
        "private mismatch/confirm path publishes no operation.message"
    );
}

#[cfg(feature = "tui")]
#[tokio::test]
async fn w10_tui_guarded_confirmation_retains_mismatch_and_consumes_once() {
    let scope = Scope::new_root(rcode_core::ConfigDocument::new());
    let save_calls = Arc::new(AtomicUsize::new(0));
    register_caller_registry(
        &scope,
        vec![Arc::new(ScopedSaveCaller::new(Arc::clone(&save_calls)))],
    );
    let tui = crate::tui::TuiSurface::new_test(&crate::config::CliConfig::default());
    let (surface, handles) = wrap_surface(tui);
    let mut ui = ui_with_surface(&scope, surface);
    let session_a = SessionId::new("w10-tui-a");
    let session_b = SessionId::new("w10-tui-b");
    {
        let mut state = lock(&ui.state);
        state.sessions.push(session_meta("w10-tui-a", None));
        state.sessions.push(session_meta("w10-tui-b", None));
        state.focused = Some(session_a.clone());
    }
    ui.refresh_command_view().expect("command view refreshes");
    ui.sync().expect("initial TUI sync");

    ui.handle_submitted_line("/w10save preview", None)
        .await
        .expect("TUI preview executes");
    let g = ui.pending_confirmation.as_ref().expect("preview armed").generation;
    assert_eq!(handles.inner.lock().await.armed_preview_generation(), Some(g));

    lock(&ui.state).focused = Some(session_b);
    ui.sync().expect("TUI sync after focus switch to B");
    ui.handle_input(InputEvent::SubmittedLine {
        line: "/w10save apply project-shared".to_string(),
        preview_generation: Some(g),
    })
    .await
    .expect("TUI focus-switched mismatch executes");
    assert_eq!(save_calls.load(Ordering::SeqCst), 0);
    assert!(ui.command_caller.has_confirmation());
    assert_eq!(
        ui.pending_confirmation.as_ref().map(|pending| pending.generation),
        Some(g)
    );
    assert_eq!(handles.inner.lock().await.armed_preview_generation(), Some(g));
    let visible = handles.inner.lock().await.visible_text_for_test();
    assert!(visible.contains("w10-mismatch-retained"), "mismatch feedback is privately rendered in TUI");

    lock(&ui.state).focused = Some(session_a);
    ui.sync().expect("TUI sync after focus switch to A");
    ui.handle_input(InputEvent::SubmittedLine {
        line: "/w10save apply project-shared".to_string(),
        preview_generation: Some(g),
    })
    .await
    .expect("TUI matching confirm consumes");
    assert_eq!(save_calls.load(Ordering::SeqCst), 1);
    assert!(!ui.command_caller.has_confirmation());
    assert!(ui.pending_confirmation.is_none());
    assert_eq!(handles.inner.lock().await.armed_preview_generation(), None);

    let g_new = g.checked_add(50).expect("generation headroom");
    ui.pending_confirmation = Some(ArmedCommandConfirmation {
        command_name: SAVE_COMMAND.to_string(),
        generation: g_new,
    });
    ui.surface.set_input_preview_generation(Some(g_new));
    ui.clear_consumed_ingress_confirmation(g);
    assert_eq!(handles.inner.lock().await.armed_preview_generation(), Some(g_new));
    assert_eq!(
        ui.pending_confirmation.as_ref().map(|pending| pending.generation),
        Some(g_new)
    );
}

#[cfg(feature = "tui")]
#[tokio::test]
async fn w10_tui_completion_child_context_and_private_ws_candidates() {
    let scope = Scope::new_root(rcode_core::ConfigDocument::new());
    let root_id = scope.id();
    let observations = Arc::new(Mutex::new(Vec::new()));
    register_caller_registry(
        &scope,
        vec![Arc::new(ScopedCompletionCaller::new(Arc::clone(&observations)))],
    );
    let tui = crate::tui::TuiSurface::new_test(&crate::config::CliConfig::default());
    let (surface, handles) = wrap_surface(tui);
    let mut ui = ui_with_surface(&scope, surface);
    let session_a = SessionId::new("w10-tui-sess-a");
    {
        let mut state = lock(&ui.state);
        state.sessions.push(session_meta("w10-tui-sess-a", Some(PathBuf::from("/tmp/w10-ws"))));
        state.focused = Some(session_a.clone());
    }
    let draft = format!("{COMPLETION_COMMAND} ");
    handles
        .inner
        .lock()
        .await
        .set_completion_input_for_test(&draft);
    ui.handle_input(InputEvent::InputChanged {
        input: draft.clone(),
        cursor: draft.len(),
    })
    .await
    .expect("TUI completion refreshes");
    ui.sync().expect("TUI view syncs completion inputs");

    assert!(scope.service::<CommandContext>().is_none());
    assert_eq!(
        handles.inner.lock().await.armed_preview_generation(),
        None,
        "completion never arms confirmation generation"
    );
    let texts = handles.inner.lock().await.completion_insert_texts_for_test();
    assert!(
        texts.iter().any(|text| text.starts_with("ws-proj-db")),
        "TUI private completion popup shows effective ws- name verbatim: {texts:?}"
    );
    assert!(
        !texts.iter().any(|text| text == "proj-db" || text == "proj-db "),
        "raw unadorned tool/server name is never substituted: {texts:?}"
    );
    let observed = observations.lock().expect("observations lock");
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].session_id.as_ref(), Some(&session_a));
    assert_ne!(observed[0].scope_id, root_id);
    assert!(observed[0].extra_empty && !observed[0].has_extra_key);
    assert!(scope.service::<CommandContext>().is_none());
}

// --- /trust, approvals and creation summary ---

struct StaticGate {
    permissions: BTreeSet<String>,
    queried: Arc<Mutex<Vec<PathBuf>>>,
}

impl StaticGate {
    fn new(permissions: &[&str]) -> Self {
        Self {
            permissions: permissions.iter().map(|entry| (*entry).to_string()).collect(),
            queried: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl WorkspaceTrustGate for StaticGate {
    fn snapshot(&self, w: &Path) -> WorkspaceTrustSnapshot {
        self.queried.lock().expect("gate paths lock").push(w.to_path_buf());
        WorkspaceTrustSnapshot {
            generation: 3,
            permission_version: 1,
            permissions: self.permissions.clone(),
            revocation_generations: BTreeMap::new(),
            revocations_known: true,
        }
    }

    fn load<'a>(&'a self, w: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
        Box::pin(async move { Ok(self.snapshot(w)) })
    }
}

struct TrustSharedStub {
    spec: CommandSpec,
    calls: Arc<Mutex<Vec<(String, bool, Option<PathBuf>, String)>>>,
}

#[async_trait]
impl SharedCommand for TrustSharedStub {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, invocation: &CommandInvocation) -> CommandKind {
        if invocation
            .arguments
            .iter()
            .any(|arg| arg.name == "action" && (arg.value == "grant" || arg.value == "revoke"))
        {
            CommandKind::Action
        } else {
            CommandKind::Query
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        operation: Option<OperationContext>,
        ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        let permission = invocation
            .arguments
            .iter()
            .find(|arg| arg.name == "permission")
            .map(|arg| arg.value.clone())
            .unwrap_or_default();
        let directory = invocation
            .arguments
            .iter()
            .find(|arg| arg.name == "directory")
            .map(|arg| PathBuf::from(&arg.value));
        self.calls.lock().expect("trust calls lock").push((
            format!("{}:{:?}", permission, ctx.extra.is_empty()),
            operation.is_some(),
            directory,
            ctx.session_id.as_ref().map(|id| id.0.clone()).unwrap_or_default(),
        ));
        Ok(CommandOutput::presented(
            Presentation::message("trust-mock-inert-output"),
            false,
        ))
    }
}

fn install_trust_command(
    scope: &Scope,
) -> (Arc<CommandRegistry>, Arc<Mutex<Vec<(String, bool, Option<PathBuf>, String)>>>) {
    let registry = Arc::new(CommandRegistry::new());
    let calls = Arc::new(Mutex::new(Vec::new()));
    registry
        .register(Arc::new(TrustSharedStub {
            spec: crate::commands::test_trust_command_spec(),
            calls: Arc::clone(&calls),
        }))
        .expect("/trust mock SharedCommand registers");
    scope
        .register_service::<CommandRegistry>(Arc::clone(&registry))
        .expect("registry service registers");
    (registry, calls)
}

#[tokio::test]
async fn w10_plain_trust_shared_routing_quoted_dir_and_permission_completion() {
    let ws_dir = PathBuf::from("/tmp/w10-trust-ws");
    let scope = Scope::new_root(rcode_core::ConfigDocument::new());
    // No registered /trust: no local fallback or synthesized descriptor.
    let registry_no_trust = Arc::new(CommandRegistry::new());
    scope
        .register_service::<CommandRegistry>(registry_no_trust)
        .expect("registry service registers");
    {
        let mut ui = ui_with_surface(&scope, Box::new(plain_with_mem_output(&Arc::new(Mutex::new(Vec::new())))));
        ui.refresh_command_view().expect("command view refreshes");
        assert!(!ui.command_view.specs().iter().any(|spec| spec.name == "/trust"));
    }

    let scope = Scope::new_root(rcode_core::ConfigDocument::new());
    let (registry, calls) = install_trust_command(&scope);
    assert!(matches!(
        registry.get("/trust"),
        Some(RegisteredCommand::Shared(_))
    ));
    let gate_permissions: BTreeSet<String> = ["instructions", "config.local.mcp"]
        .into_iter()
        .map(str::to_string)
        .collect();
    let gate: Arc<dyn WorkspaceTrustGate> = Arc::new(StaticGate::new(&["instructions", "config.local.mcp"]));
    scope
        .register_service::<dyn WorkspaceTrustGate>(gate)
        .expect("trust gate service registers");

    let plain_buf = Arc::new(Mutex::new(Vec::new()));
    let (surface, handles) = wrap_surface(plain_with_mem_output(&plain_buf));
    let mut ui = ui_with_surface(&scope, surface);
    let focused = SessionId::new("w10-trust-session");
    {
        let mut state = lock(&ui.state);
        state.sessions.push(session_meta("w10-trust-session", Some(ws_dir.clone())));
        state.focused = Some(focused);
    }
    ui.refresh_command_view().expect("command view refreshes");
    assert!(ui.command_view.specs().iter().any(|spec| spec.name == "/trust"));

    let mut operation_messages = scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation messages subscribe");

    ui.handle_submitted_line("/trust list", None)
        .await
        .expect("/trust list routes as shared Query");
    ui.handle_submitted_line("/trust grant config.shared.* \"/tmp/team project\"", None)
        .await
        .expect("quoted grant routes as shared Action");

    {
        let recorded = calls.lock().expect("trust calls lock");
        assert_eq!(recorded.len(), 2);
        assert!(!recorded[0].1, "list Query carries no OperationContext");
        assert!(recorded[1].1, "grant Action carries a root OperationContext");
        assert_eq!(recorded[1].2.as_deref(), Some(Path::new("/tmp/team project")), "quoted directory decodes without quotes");
        assert!(recorded[1].0.contains("true"), "CommandContext.extra carries no privilege claims");
    }
    assert_eq!(
        count_entry(
            &handles.outputs.lock().expect("outputs lock"),
            "trust-mock-inert-output",
        ),
        2,
        "CommandOutput renders inertly once per invocation"
    );
    assert!(mem_output_text(&plain_buf).contains("trust-mock-inert-output"));

    // Ordinary non-slash text never classifies as the /trust command ingress, and an invalid
    // /trust subcommand is rejected before SharedCommand execution.
    assert!(crate::surface::submitted_line_is_ordinary(
        "please run /trust grant instructions"
    ));
    ui.handle_submitted_line("/trust unknown-subcommand", None)
        .await
        .expect("invalid /trust arguments fail parsing without executing handler");
    assert_eq!(calls.lock().expect("trust calls lock").len(), 2);
    tokio::task::yield_now().await;
    assert!(
        operation_messages
            .drain_observer_snapshot()
            .unwrap_or_default()
            .is_empty(),
        "CLI publishes no duplicate local action notice for /trust"
    );

    // Granted snapshot feeds permission completion candidates (revoke reflects granted IDs).
    let granted = ui.trust_granted_permissions();
    assert_eq!(granted, gate_permissions);
    let revoke_candidates = crate::commands::workspace_trust_permission_candidates(
        "/trust revoke ",
        &granted,
    );
    assert_eq!(revoke_candidates[0].value, "config.local.mcp");
    assert_eq!(revoke_candidates[0].description, "Currently granted permission");
    let grant_candidates = crate::commands::workspace_trust_permission_candidates(
        "/trust grant ",
        &granted,
    );
    assert!(!grant_candidates.is_empty());
    assert!(grant_candidates.iter().all(|candidate| candidate.description != "Currently granted permission"));
}

#[test]
fn w10_plain_and_pure_mcp_approval_ws_names_are_verbatim() {
    let request = mcp_ws_request();
    let plain_text = crate::approval::describe(&request);
    assert!(plain_text.contains("Server: \"ws-proj-db\""), "{plain_text}");
    assert!(plain_text.contains("Tool: \"ws-query_raw\""), "{plain_text}");
    assert!(!plain_text.contains("Server: \"proj-db\""), "{plain_text}");
    assert!(!plain_text.contains("Tool: \"query_raw\""), "{plain_text}");
}

fn mcp_ws_request() -> ApprovalRequest {
    ApprovalRequest {
        request_id: "w10-mcp-approval".to_string(),
        session_id: SessionId::new("w10-mcp-session"),
        agent_id: AgentId::new("w10-mcp-agent"),
        turn_id: TurnId::new("w10-mcp-turn"),
        call_id: "call-w10".to_string(),
        description: "call workspace MCP tool".to_string(),
        operation: ApprovalOperation::McpTool {
            server_id: "ws-proj-db".to_string(),
            tool_name: "ws-query_raw".to_string(),
            reference: "mcp://tools/0123456789abcdef0123456789abcdef".to_string(),
            binding_version: 7,
        },
        preview: None,
    }
}

#[tokio::test]
async fn w10_real_plain_surface_approval_renders_ws_effective_names() {
    let plain_buf = Arc::new(Mutex::new(Vec::new()));
    let mut plain = plain_with_mem_output(&plain_buf);
    plain.set_interactive_for_test(true);
    plain
        .set_approvals(&[mcp_ws_request()])
        .await
        .expect("real PlainSurface renders approval");
    let output = mem_output_text(&plain_buf);
    assert!(output.contains("Server: \"ws-proj-db\""), "{output}");
    assert!(output.contains("Tool: \"ws-query_raw\""), "{output}");
    assert!(!output.contains("Tool: \"query_raw\""), "{output}");
}

#[cfg(feature = "tui")]
#[tokio::test]
async fn w10_real_tui_surface_trust_completion_and_approval_ws_names() {
    let scope = Scope::new_root(rcode_core::ConfigDocument::new());
    install_trust_command(&scope);
    let ws_dir = PathBuf::from("/tmp/w10-tui-trust-ws");
    let gate: Arc<dyn WorkspaceTrustGate> =
        Arc::new(StaticGate::new(&["instructions", "config.local.mcp"]));
    scope
        .register_service::<dyn WorkspaceTrustGate>(gate)
        .expect("gate registers");
    let tui = crate::tui::TuiSurface::new_test(&crate::config::CliConfig::default());
    let (surface, handles) = wrap_surface(tui);
    let mut ui = ui_with_surface(&scope, surface);
    lock(&ui.state).sessions.push(session_meta("w10-tui-trust", Some(ws_dir)));
    lock(&ui.state).focused = Some(SessionId::new("w10-tui-trust"));

    handles
        .inner
        .lock()
        .await
        .set_completion_input_for_test("/trust revoke ");
    ui.refresh_command_view().expect("command view refreshes");
    ui.sync().expect("sync populates gate granted permissions");
    let revoke_texts = handles.inner.lock().await.completion_insert_texts_for_test();
    assert!(
        revoke_texts.iter().any(|text| text.starts_with("config.local.mcp")),
        "revoke completion on real TUI surface reflects gate-granted permission: {revoke_texts:?}"
    );

    handles
        .inner
        .lock()
        .await
        .set_completion_input_for_test("/trust grant instructions ");
    let directory_texts = handles.inner.lock().await.completion_insert_texts_for_test();
    assert!(
        directory_texts.is_empty(),
        "directory position performs zero filesystem browsing: {directory_texts:?}"
    );

    // Project MCP approval on the real TUI approval panel renders ws- effective names verbatim.
    {
        let mut inner = handles.inner.lock().await;
        inner
            .set_approvals(&[mcp_ws_request()])
            .await
            .expect("TUI set_approvals renders");
        let visible = inner.visible_text_for_test();
        assert!(visible.contains("ws-proj-db"), "TUI approval shows effective server id: {visible}");
        assert!(visible.contains("ws-query_raw"), "TUI approval shows model-facing tool name: {visible}");
        let compact: String = visible.chars().filter(|ch| !ch.is_whitespace()).collect();
        assert!(!compact.contains("MCPtoolcall·query_raw"), "no raw unadorned tool substitution");
    }
}

#[tokio::test]
async fn w10_plain_trust_summary_focus_order_once_and_no_broadcast() {
    let scope = Scope::new_root(rcode_core::ConfigDocument::new());
    let plain_buf = Arc::new(Mutex::new(Vec::new()));
    let (surface, handles) = wrap_surface(plain_with_mem_output(&plain_buf));
    let mut ui = ui_with_surface(&scope, surface);
    let mut presentations_rx = scope
        .event_bus()
        .subscribe(&topics::FRONTEND_PRESENTATION, ScopeFilter::All)
        .expect("presentation topic subscribes");

    let first = SessionId::new("w10-trust-first");
    let second = SessionId::new("w10-trust-second");
    {
        let mut state = lock(&ui.state);
        state.sessions.push(session_meta("w10-trust-first", None));
        state.sessions.push(session_meta("w10-trust-second", None));
    }
    let first_scope = scope.fork();
    let second_scope = scope.fork();
    ui.live_session_scopes.insert(
        first.clone(),
        LiveSessionScope::new(first_scope.id(), 0),
    );
    ui.live_session_scopes.insert(
        second.clone(),
        LiveSessionScope::new(second_scope.id(), 0),
    );

    // Order B: summary arrives while unfocused, focus comes later -> zero output before focus.
    let text_b = workspace_trust_notice_text("instructions, config.shared.mcp");
    ui.record_creation_trust_summary(first.clone(), text_b.clone());
    ui.try_deliver_focused_creation_trust_summary()
        .await
        .expect("unfocused delivery is a no-op");
    assert_eq!(count_entry(&handles.outputs.lock().expect("outputs"), &text_b), 0);
    ui.commit_focus(Some(first.clone())).expect("focus commits");
    ui.try_deliver_focused_creation_trust_summary()
        .await
        .expect("summary delivers after focus");
    assert_eq!(count_entry(&handles.outputs.lock().expect("outputs"), &text_b), 1);
    assert!(!ui.pending_creation_trust.contains_key(&first));

    // Focus before summary, and refocus afterwards -> still exactly once.
    let text_a = workspace_trust_notice_text("config.local.skills");
    ui.commit_focus(Some(second.clone())).expect("focus second session");
    ui.try_deliver_focused_creation_trust_summary()
        .await
        .expect("no pending entry yet");
    ui.record_creation_trust_summary(second.clone(), text_a.clone());
    ui.try_deliver_focused_creation_trust_summary()
        .await
        .expect("summary delivers on focused session");
    ui.commit_focus(Some(first.clone())).expect("refocus away");
    ui.commit_focus(Some(second.clone())).expect("refocus back");
    ui.try_deliver_focused_creation_trust_summary()
        .await
        .expect("refocus delivery pass");
    assert_eq!(count_entry(&handles.outputs.lock().expect("outputs"), &text_a), 1);
    assert_eq!(count_entry(&handles.outputs.lock().expect("outputs"), &text_b), 1);
    let plain_text = mem_output_text(&plain_buf);
    assert_eq!(
        plain_text.matches(&text_a).count(),
        1,
        "real PlainSurface output contains banner exactly once: {plain_text}"
    );
    assert_eq!(plain_text.matches(&text_b).count(), 1);

    // No Runtime trust broadcast on frontend.presentation.
    assert!(
        tokio::time::timeout(Duration::from_millis(30), presentations_rx.recv())
            .await
            .is_err(),
        "trust creation summary is never broadcast via frontend.presentation"
    );
}

#[cfg(feature = "tui")]
#[tokio::test]
async fn w10_tui_trust_summary_focus_order_once_on_real_surface() {
    let scope = Scope::new_root(rcode_core::ConfigDocument::new());
    let tui = crate::tui::TuiSurface::new_test(&crate::config::CliConfig::default());
    let (surface, handles) = wrap_surface(tui);
    let mut ui = ui_with_surface(&scope, surface);
    let target = SessionId::new("w10-tui-summary-target");
    lock(&ui.state).sessions.push(session_meta("w10-tui-summary-target", None));
    let target_scope = scope.fork();
    ui.live_session_scopes.insert(
        target.clone(),
        LiveSessionScope::new(target_scope.id(), 0),
    );
    ui.sync().expect("initial TUI sync");

    let summary = "config.shared.mcp";
    let line = workspace_trust_notice_text(summary);
    ui.record_creation_trust_summary(target.clone(), line.clone());
    ui.try_deliver_focused_creation_trust_summary()
        .await
        .expect("pre-focus pass");
    assert_eq!(count_entry(&handles.outputs.lock().expect("outputs"), &line), 0);
    assert!(!handles.inner.lock().await.visible_text_for_test().contains(&line));

    ui.commit_focus(Some(target.clone())).expect("commit focus");
    ui.sync().expect("TUI sync after focus");
    ui.try_deliver_focused_creation_trust_summary()
        .await
        .expect("post-focus delivery");
    ui.try_deliver_focused_creation_trust_summary()
        .await
        .expect("repeated pass does not re-deliver");
    assert_eq!(count_entry(&handles.outputs.lock().expect("outputs"), &line), 1);
    let visible = handles.inner.lock().await.visible_text_for_test();
    assert!(visible.contains(&line), "banner is visible on focused TUI transcript: {visible}");
}
