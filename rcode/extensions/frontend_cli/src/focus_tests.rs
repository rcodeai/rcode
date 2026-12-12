use super::*;
use crate::config::SharedFrontendTemplates;
use async_trait::async_trait;
use rcode_core::{ConfigDocument, ScopeFilter};
use rcode_protocol::{
    AgentId, CommandArgKind, CommandOutput, DialogMessage, LlmResponseChunkEvent,
    SessionClosedEvent, SessionCreatedEvent, SessionLease, SessionMeta, SessionReplay,
    LiveSessionStatus,
    SessionReplayChildReply, SharedCommand, StatusBarItemProvider, StatusBarUpdatedEvent,
    TurnDisplayAnchor, TurnDisplayAnchorKind, TurnMetricsRecord, TurnMetricsSummary,
    TurnMetricsTotals, TurnMetricsView,
};
use serde_json::{json, Map, Value};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

const WAIT: Duration = Duration::from_secs(5);

fn meta(id: &str, title: Option<&str>) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(id),
        title: title.map(str::to_string),
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: Map::new(),
    }
}

fn live_status(scope_id: ScopeId) -> LiveSessionStatus {
    LiveSessionStatus {
        scope_id,
        title: None,
        created_at_ms: 1,
        busy: false,
        turn_active: false,
        primary_model: None,
        background_busy_count: None,
    }
}

fn fixture_error() -> CoreError {
    CoreError::External {
        extension: "frontend_cli_test".to_string(),
        message: "fixture failure".to_string(),
    }
}

fn metric_summary(root_turns: u64, subagent_turns: u64) -> TurnMetricsSummary {
    TurnMetricsSummary {
        root_turns,
        subagent_turns,
        subagent_totals: Some(TurnMetricsTotals::default()),
        ..TurnMetricsSummary::default()
    }
}

struct TestController {
    live: Mutex<Vec<SessionMeta>>,
    live_status: Mutex<HashMap<SessionId, LiveSessionStatus>>,
    stored: Vec<SessionMeta>,
    attached: Mutex<Vec<SessionId>>,
    loaded: Mutex<Vec<SessionId>>,
    created: Mutex<usize>,
    active_list_calls: Mutex<usize>,
    metric_reads: Mutex<Vec<SessionId>>,
    metrics: Mutex<HashMap<SessionId, TurnMetricsSummary>>,
    metric_gates: Mutex<VecDeque<(SessionId, oneshot::Receiver<Option<TurnMetricsSummary>>)>>,
    history_gates: Mutex<VecDeque<(SessionId, oneshot::Receiver<Vec<DialogMessage>>)>>,
    session_lease: Arc<tokio::sync::Mutex<()>>,
    close_waiting: Mutex<Option<oneshot::Sender<()>>>,
    fail_attach: Option<SessionId>,
    fail_seed: Option<SessionId>,
    replay: Mutex<Option<SessionReplay>>,
    replay_calls: Mutex<Vec<(SessionId, usize)>>,
    record_id_metric_reads: Mutex<Vec<(SessionId, Vec<String>)>>,
    exact_metrics: Mutex<Vec<TurnMetricsView>>,
    replay_error: bool,
    exact_metric_error: bool,
    exact_metrics_supported: bool,
}
#[async_trait]
impl SessionController for TestController {
    async fn create_session(
        &self,
        title: Option<String>,
        _tags: Vec<String>,
        _metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        let created = {
            let mut created = self.created.lock().expect("created lock");
            *created += 1;
            *created
        };
        let meta = meta(&format!("session-created-{created}"), title.as_deref());
        self.live.lock().expect("live lock").push(meta.clone());
        Ok(meta)
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        *self.active_list_calls.lock().expect("active list lock") += 1;
        Ok(self.live.lock().expect("live lock").clone())
    }

    async fn attach_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.attached.lock().expect("attached lock").push(session_id.clone());
        if self.fail_attach.as_ref() == Some(session_id) {
            return Err(fixture_error());
        }
        let meta = self.live.lock().expect("live lock").iter()
            .find(|meta| &meta.session_id == session_id)
            .cloned()
            .or_else(|| self.stored.iter().find(|meta| &meta.session_id == session_id).cloned())
            .ok_or_else(fixture_error)?;
        let mut live = self.live.lock().expect("live lock");
        if !live.iter().any(|existing| &existing.session_id == session_id) {
            live.push(meta.clone());
        }
        Ok(meta)
    }

    async fn close_session(&self, session_id: &SessionId, _reason: String) -> CoreResult<()> {
        if let Some(waiting) = self.close_waiting.lock().expect("close waiter lock").take() {
            let _ = waiting.send(());
        }
        let _lease = Arc::clone(&self.session_lease).lock_owned().await;
        self.live.lock().expect("live lock").retain(|meta| &meta.session_id != session_id);
        Ok(())
    }

    async fn read_live_session_status(
        &self,
        session_id: &SessionId,
        _include_background_busy: bool,
    ) -> CoreResult<Option<LiveSessionStatus>> {
        if !self
            .live
            .lock()
            .expect("live lock")
            .iter()
            .any(|meta| &meta.session_id == session_id)
        {
            return Ok(None);
        }
        Ok(self
            .live_status
            .lock()
            .expect("live status lock")
            .get(session_id)
            .cloned())

    }
    async fn cancel_turn(
        &self,
        _session_id: &SessionId,
        _turn_id: Option<&TurnId>,
    ) -> CoreResult<bool> {
        Ok(false)
    }

    async fn load_session_messages(&self, session_id: &SessionId) -> CoreResult<Vec<DialogMessage>> {
        self.loaded.lock().expect("loaded lock").push(session_id.clone());
        if self.fail_seed.as_ref() == Some(session_id) {
            return Err(fixture_error());
        }
        let gate = {
            let mut gates = self.history_gates.lock().expect("history gates lock");
            gates.iter().position(|(id, _)| id == session_id)
                .and_then(|index| gates.remove(index).map(|(_, receiver)| receiver))
        };
        if let Some(gate) = gate {
            return Ok(gate.await.unwrap_or_default());
        }
        Ok(vec![DialogMessage::user(format!("history for {}", session_id.0), 1)])
    }
    async fn load_turn_metrics_summary(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Option<TurnMetricsSummary>> {
        let _lease = Arc::clone(&self.session_lease).lock_owned().await;
        self.metric_reads
            .lock()
            .expect("metric reads lock")
            .push(session_id.clone());
        let gate = {
            let mut gates = self.metric_gates.lock().expect("metric gates lock");
            gates
                .iter()
                .position(|(id, _)| id == session_id)
                .and_then(|index| gates.remove(index).map(|(_, receiver)| receiver))
        };
        if let Some(gate) = gate {
            return Ok(gate.await.unwrap_or(None));
        }
        Ok(self
            .metrics
            .lock()
            .expect("metrics lock")
            .get(session_id)
            .cloned())
    }
    async fn load_session_replay(
        &self,
        session_id: &SessionId,
        max_child_replies: usize,
    ) -> CoreResult<Option<SessionReplay>> {
        self.replay_calls
            .lock()
            .expect("replay calls lock")
            .push((session_id.clone(), max_child_replies));
        if self.replay_error {
            return Err(fixture_error());
        }
        Ok(self.replay.lock().expect("replay lock").clone())
    }

    async fn load_turn_metrics_by_record_ids(
        &self,
        session_id: &SessionId,
        record_ids: &[String],
    ) -> CoreResult<Option<Vec<TurnMetricsView>>> {
        self.record_id_metric_reads
            .lock()
            .expect("record ID metrics lock")
            .push((session_id.clone(), record_ids.to_vec()));
        if self.exact_metric_error {
            return Err(fixture_error());
        }
        if !self.exact_metrics_supported {
            return Ok(None);
        }
        Ok(Some(
            self.exact_metrics
                .lock()
                .expect("exact metrics lock")
                .iter()
                .filter(|metric| record_ids.contains(&metric.record.record_id))
                .cloned()
                .collect(),
        ))
    }
}

struct TestStore {
    sessions: Mutex<Vec<SessionMeta>>,
}

#[async_trait]
impl SessionStore for TestStore {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        self.sessions.lock().expect("store lock").push(meta);
        Ok(())
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(self.sessions.lock().expect("store lock").clone())
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.sessions.lock().expect("store lock").iter()
            .find(|meta| &meta.session_id == session_id).cloned().ok_or_else(fixture_error)
    }

    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<()> {
        self.sessions.lock().expect("store lock").retain(|meta| &meta.session_id != session_id);
        Ok(())
    }

    async fn lease_session(&self, _session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        Err(fixture_error())
    }
}

#[derive(Clone)]
struct ViewSnapshot {
    focused: Option<SessionId>,
    sessions: Vec<SessionId>,
    local_state_dir: PathBuf,
    status: BTreeMap<String, String>,
    top_status_bar: Vec<String>,
    bottom_status_bar: Vec<String>,
    sync_count: usize,
}

#[derive(Default)]
struct SurfaceLog {
    seeded: Vec<(SessionId, Vec<DialogMessage>)>,
    replayed: Vec<(SessionId, SessionReplay)>,
    hydrated_metrics: Vec<(SessionId, Vec<TurnMetricsView>)>,
    forgotten: Vec<SessionId>,
    writes: Vec<String>,
    prompt_explicit_at_seed: Vec<bool>,
    timeline: Vec<String>,
    sync_count: usize,
}

struct TestSurface {
    input: mpsc::UnboundedReceiver<InputEvent>,
    views: mpsc::UnboundedSender<ViewSnapshot>,
    log: Arc<Mutex<SurfaceLog>>,
    prompt_explicit: bool,
    status_bar: bool,
    retained_replay_record_ids: Option<Vec<String>>,
}

#[async_trait]
impl Surface for TestSurface {
    fn accepts_input_while_busy(&self) -> bool { true }
    fn isolates_session_transcripts(&self) -> bool { true }
    fn supports_status_bar(&self) -> bool { self.status_bar }

    async fn write(&mut self, _kind: OutputKind, content: &str, _chunk: bool) -> CoreResult<()> {
        let mut log = self.log.lock().expect("surface lock");
        log.writes.push(content.to_string());
        log.timeline.push(format!("write:{content}"));
        Ok(())
    }

    async fn seed_session_history(
        &mut self,
        session_id: &SessionId,
        messages: &[DialogMessage],
    ) -> CoreResult<()> {
        let mut log = self.log.lock().expect("surface lock");
        log.seeded.push((session_id.clone(), messages.to_vec()));
        log.prompt_explicit_at_seed.push(self.prompt_explicit);
        log.timeline.push(format!("seed:{}", session_id.0));
        Ok(())
    }

    async fn seed_session_replay(
        &mut self,
        session_id: &SessionId,
        replay: SessionReplay,
    ) -> CoreResult<Vec<String>> {
        let record_ids = self.retained_replay_record_ids.clone().unwrap_or_else(|| {
            replay
                .root_messages
                .iter()
                .filter_map(DialogMessage::turn_display_anchor)
                .map(|anchor| anchor.record_id)
                .chain(
                    replay
                        .child_replies
                        .iter()
                        .map(|reply| reply.anchor.record_id.clone()),
                )
                .collect()
        });
        let mut log = self.log.lock().expect("surface lock");
        log.seeded
            .push((session_id.clone(), replay.root_messages.clone()));
        log.replayed.push((session_id.clone(), replay));
        log.prompt_explicit_at_seed.push(self.prompt_explicit);
        log.timeline.push(format!("seed-replay:{}", session_id.0));
        Ok(record_ids)
    }

    async fn hydrate_turn_footer_metrics(
        &mut self,
        session_id: &SessionId,
        metrics: Vec<TurnMetricsView>,
    ) -> CoreResult<()> {
        self.log
            .lock()
            .expect("surface lock")
            .hydrated_metrics
            .push((session_id.clone(), metrics));
        Ok(())
    }

    async fn forget_session(&mut self, session_id: &SessionId) -> CoreResult<()> {
        let mut log = self.log.lock().expect("surface lock");
        log.forgotten.push(session_id.clone());
        log.timeline.push(format!("forget:{}", session_id.0));
        Ok(())
    }

    async fn finish_stream(&mut self) -> CoreResult<()> { Ok(()) }
    async fn show_prompt(&mut self, _prompt: &str) -> CoreResult<()> { Ok(()) }
    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> { Ok(self.input.recv().await) }

    fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()> {
        self.prompt_explicit = view.prompt_explicit;
        let sync_count = {
            let mut log = self.log.lock().expect("surface lock");
            log.sync_count += 1;
            log.timeline.push(format!(
                "sync:{}",
                view.focused.map_or("none", |session_id| session_id.0.as_str())
            ));
            log.sync_count
        };
        let _ = self.views.send(ViewSnapshot {
            focused: view.focused.cloned(),
            sessions: view.sessions.iter().map(|meta| meta.session_id.clone()).collect(),
            local_state_dir: view.config.cli.local_state_dir.clone(),
            status: (*view.status_items).clone(),
            top_status_bar: view.config.shared.top_status_bar.clone(),
            bottom_status_bar: view.config.shared.status_bar.clone(),
            sync_count,
        });
        Ok(())
    }
}

struct AnswerFooterSurface {
    log: Arc<Mutex<SurfaceLog>>,
}

#[async_trait]
impl Surface for AnswerFooterSurface {
    fn accepts_input_while_busy(&self) -> bool {
        true
    }

    fn isolates_session_transcripts(&self) -> bool {
        true
    }

    fn supports_status_bar(&self) -> bool {
        true
    }

    async fn write(
        &mut self,
        _kind: OutputKind,
        content: &str,
        _stream_chunk: bool,
    ) -> CoreResult<()> {
        self.log
            .lock()
            .expect("surface log lock")
            .writes
            .push(content.to_string());
        Ok(())
    }

    async fn finish_stream(&mut self) -> CoreResult<()> {
        Ok(())
    }

    async fn show_prompt(&mut self, _prompt: &str) -> CoreResult<()> {
        Ok(())
    }

    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> {
        Ok(None)
    }

    fn sync(&mut self, _view: &UiView<'_>) -> CoreResult<()> {
        Ok(())
    }
    async fn write_answer(
        &mut self,
        origin: &crate::surface::AnswerOrigin,
        destination: Option<&SessionId>,
        content: &str,
        stream_chunk: bool,
    ) -> CoreResult<Option<crate::surface::AnswerOutputHandle>> {
        self.write_session_turn(
            destination,
            &origin.turn_id,
            OutputKind::Content,
            content,
            stream_chunk,
        )
        .await?;
        Ok(Some(crate::surface::AnswerOutputHandle {
            session_id: origin.session_id.clone(),
            transcript_id: 1,
            block_id: 1,
        }))
    }

    async fn mark_final_reply(
        &mut self,
        _handle: &crate::surface::AnswerOutputHandle,
        _anchor: TurnDisplayAnchor,
        _accepted_content: &str,
    ) -> CoreResult<bool> {
        Ok(true)
    }

    async fn hydrate_turn_footer_metrics(
        &mut self,
        session_id: &SessionId,
        metrics: Vec<TurnMetricsView>,
    ) -> CoreResult<()> {
        self.log
            .lock()
            .expect("surface log lock")
            .hydrated_metrics
            .push((session_id.clone(), metrics));
        Ok(())
    }
}

fn answer_footer_ui(
    scope: &Scope,
    controller: Arc<TestController>,
    session_id: &SessionId,
    log: Arc<Mutex<SurfaceLog>>,
) -> Ui {
    let service: Arc<dyn SessionController> = controller;
    scope
        .register_service::<dyn SessionController>(service)
        .expect("controller registers");
    let state = Arc::new(Mutex::new(CliState::default()));
    lock(&state).focused = Some(session_id.clone());
    let events = EventStreams::subscribe(scope).expect("event subscriptions");
    Ui::new(
        scope.clone(),
        state,
        Arc::new(DrainControl::new()),
        Box::new(AnswerFooterSurface { log }),
        events,
        Arc::new(ConfigResolutionContext::new(None)),
    )
}

fn replay_controller(
    replay: Option<SessionReplay>,
    exact_metrics: Vec<TurnMetricsView>,
) -> Arc<TestController> {
    Arc::new(TestController {
        live: Mutex::new(Vec::new()),
        live_status: Mutex::new(HashMap::new()),
        stored: Vec::new(),
        attached: Mutex::new(Vec::new()),
        loaded: Mutex::new(Vec::new()),
        created: Mutex::new(0),
        active_list_calls: Mutex::new(0),
        metric_reads: Mutex::new(Vec::new()),
        metrics: Mutex::new(HashMap::new()),
        metric_gates: Mutex::new(VecDeque::new()),
        history_gates: Mutex::new(VecDeque::new()),
        session_lease: Arc::new(tokio::sync::Mutex::new(())),
        close_waiting: Mutex::new(None),
        fail_attach: None,
        fail_seed: None,
        replay: Mutex::new(replay),
        replay_calls: Mutex::new(Vec::new()),
        record_id_metric_reads: Mutex::new(Vec::new()),
        exact_metrics: Mutex::new(exact_metrics),
        replay_error: false,
        exact_metric_error: false,
        exact_metrics_supported: true,
    })
}

fn replay_child_reply(
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    record_id: &str,
) -> SessionReplayChildReply {
    SessionReplayChildReply {
        content: format!("reply {record_id}"),
        anchor: TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            record_id: record_id.to_string(),
            root_record_id: "root-record".to_string(),
            parent_record_id: Some("root-record".to_string()),
            parent_agent_id: Some(AgentId::new("root-agent")),
            kind: TurnDisplayAnchorKind::FinalReply,
            root_reply_ordinal: Some(1),
        },
    }
}

fn replay_metrics(
    record_id: &str,
    agent_id: &AgentId,
    turn_id: &TurnId,
) -> TurnMetricsView {
    TurnMetricsView {
        record: TurnMetricsRecord {
            record_id: record_id.to_string(),
            parent_record_id: Some("root-record".to_string()),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            status: TurnCompletionStatus::Completed,
            completed_at_ms: 42,
            duration_ms: 12,
            totals: TurnMetricsTotals::default(),
        },
        total_tokens: Some(5),
    }
}

fn replay_ui(
    scope: &Scope,
    controller: Arc<TestController>,
    session_id: &SessionId,
    log: Arc<Mutex<SurfaceLog>>,
    status_bar: bool,
    retained_record_ids: Option<Vec<String>>,
) -> Ui {
    let service: Arc<dyn SessionController> = controller;
    scope
        .register_service::<dyn SessionController>(service)
        .expect("controller registers");
    let state = Arc::new(Mutex::new(CliState::default()));
    lock(&state).focused = Some(session_id.clone());
    let (_input, input_rx) = mpsc::unbounded_channel();
    let (views, _views_rx) = mpsc::unbounded_channel();
    let events = EventStreams::subscribe(scope).expect("event subscriptions");
    Ui::new(
        scope.clone(),
        state,
        Arc::new(DrainControl::new()),
        Box::new(TestSurface {
            input: input_rx,
            views,
            log,
            prompt_explicit: false,
            status_bar,
            retained_replay_record_ids: retained_record_ids,
        }),
        events,
        Arc::new(ConfigResolutionContext::new(None)),
    )
}

struct TestStatus(&'static str);

impl StatusBarItemProvider for TestStatus {
    fn key(&self) -> &'static str { self.0 }

    fn value(&self, _scope: &Scope, session_id: Option<&SessionId>) -> Option<String> {
        let id = session_id.map(|id| id.0.as_str()).unwrap_or("no-focus-id");
        Some(match self.0 {
            "session" => id.to_string(),
            "turn_status" if id == "session-full-a" || session_id.is_none() => {
                format!("turn running in {id}")
            }
            "background_busy" if id == "session-full-b" => "1 background session(s) busy".to_string(),
            _ => String::new(),
        })
    }
}

#[derive(Clone, Copy)]
enum CloseResult { Deleted, Partial }

struct TestCloseCommand {
    spec: CommandSpec,
    result: CloseResult,
}

#[async_trait]
impl SharedCommand for TestCloseCommand {
    fn spec(&self) -> &CommandSpec { &self.spec }

    async fn execute(
        &self,
        scope: &Scope,
        context: &CommandContext,
        args: Option<&str>,
    ) -> CoreResult<CommandOutput> {
        let output = |content: &str, is_error: bool, extra: Map<String, Value>| CommandOutput {
            content: content.to_string(), is_error, extra,
        };
        let Some(args) = args else {
            return Ok(output("warning: /close confirm [id] deletes session data", false, Map::new()));
        };
        let mut args = args.split_whitespace();
        if args.next() != Some("confirm") {
            return Ok(output("usage: /close confirm [id]", true, Map::new()));
        }
        let target = args.next().map(SessionId::new).or_else(|| context.session_id.clone());
        if args.next().is_some() || target.is_none() {
            return Ok(output("usage: /close confirm [id]", true, Map::new()));
        }
        let target = target.expect("target is present");
        let controller = scope.require_service::<dyn SessionController>()?;
        let store = scope.require_service::<dyn SessionStore>()?;
        let mut stale_meta = store.load_session(&target).await.ok();
        let closed = controller.list_active_sessions().await?.iter()
            .any(|meta| meta.session_id == target);
        if closed {
            controller.close_session(&target, "test close".to_string()).await?;
            scope.event_bus().publish(
                &topics::SESSION_CLOSED,
                scope,
                "frontend_cli_test",
                None,
                SessionClosedEvent { session_id: target.clone(), reason: "test close".to_string() },
            ).await?;
        }
        let deleted = matches!(self.result, CloseResult::Deleted);
        if deleted {
            store.delete_session(&target).await?;
            if let Some(mut stale_meta) = stale_meta.take() {
                stale_meta.created_at_ms = stale_meta.created_at_ms.saturating_add(1);
                scope.event_bus().publish(
                    &topics::SESSION_CREATED,
                    scope,
                    "frontend_cli_test",
                    None,
                    SessionCreatedEvent { meta: stale_meta, scope_id: scope.id() },
                ).await?;
            }
            scope.event_bus().publish(
                &topics::LLM_RESPONSE_CHUNK,
                scope,
                "frontend_cli_test",
                None,
                LlmResponseChunkEvent {
                    session_id: target.clone(),
                    agent_id: AgentId::new("agent-0"),
                    turn_id: TurnId::new("turn-old"),
                    delta: "late deleted content".to_string(),
                    llm_call_id: None,
                },
            ).await?;
        }
        let mut extra = Map::new();
        extra.insert("session_closed".to_string(), Value::Bool(closed));
        extra.insert("session_deleted".to_string(), Value::Bool(deleted));
        Ok(output(if deleted { "session deleted" } else { "session closed but deletion failed" }, !deleted, extra))
    }
}

struct Harness {
    scope: Scope,
    state: Arc<Mutex<CliState>>,
    controller: Arc<TestController>,
    log: Arc<Mutex<SurfaceLog>>,
    input: mpsc::UnboundedSender<InputEvent>,
    views: mpsc::UnboundedReceiver<ViewSnapshot>,
    task: JoinHandle<CoreResult<()>>,
    initial: ViewSnapshot,
    config_frozen: bool,
}

impl Harness {
    async fn start(
        directory: &Path,
        live: Vec<SessionMeta>,
        stored: Vec<SessionMeta>,
        fail_attach: Option<&str>,
        fail_seed: Option<&str>,
        registry: Option<Arc<CommandRegistry>>,
        status: Option<Arc<StatusBarRegistry>>,
    ) -> Self {
        Self::start_with_status_bar(
            directory,
            live,
            stored,
            fail_attach,
            fail_seed,
            registry,
            status,
            true,
        )
        .await
    }

    async fn start_with_status_bar(
        directory: &Path,
        live: Vec<SessionMeta>,
        stored: Vec<SessionMeta>,
        fail_attach: Option<&str>,
        fail_seed: Option<&str>,
        registry: Option<Arc<CommandRegistry>>,
        status: Option<Arc<StatusBarRegistry>>,
        status_bar: bool,
    ) -> Self {
        let expected_session_ids = live.iter().chain(&stored)
            .map(|meta| meta.session_id.clone())
            .collect::<Vec<_>>();
        let config = CliConfig {
            prompt: "{bold}custom> ".to_string(),
            local_state_dir: directory.to_path_buf(),
            ..CliConfig::default()
        };
        let document =
            frontend_config_document(&config, &SharedFrontendTemplates::default());
        let scope = Scope::new_root(document);
        let controller = Arc::new(TestController {
            live: Mutex::new(live),
            live_status: Mutex::new(HashMap::new()),
            stored: stored.clone(),
            attached: Mutex::new(Vec::new()),
            loaded: Mutex::new(Vec::new()),
            created: Mutex::new(0),
            active_list_calls: Mutex::new(0),
            metric_reads: Mutex::new(Vec::new()),
            metrics: Mutex::new(HashMap::new()),
            metric_gates: Mutex::new(VecDeque::new()),
            history_gates: Mutex::new(VecDeque::new()),
            session_lease: Arc::new(tokio::sync::Mutex::new(())),
            close_waiting: Mutex::new(None),
            fail_attach: fail_attach.map(SessionId::new),
            fail_seed: fail_seed.map(SessionId::new),
            replay: Mutex::new(None),
            replay_calls: Mutex::new(Vec::new()),
            record_id_metric_reads: Mutex::new(Vec::new()),
            exact_metrics: Mutex::new(Vec::new()),
            replay_error: false,
            exact_metric_error: false,
            exact_metrics_supported: true,
        });
        let controller_service: Arc<dyn SessionController> = controller.clone();
        scope.register_service::<dyn SessionController>(controller_service).expect("controller registers");
        let store: Arc<dyn SessionStore> = Arc::new(TestStore { sessions: Mutex::new(stored) });
        scope.register_service::<dyn SessionStore>(store).expect("store registers");
        if let Some(registry) = registry {
            scope.register_service::<CommandRegistry>(registry).expect("registry registers");
        }
        if let Some(status) = status {
            scope.register_service::<StatusBarRegistry>(status).expect("status registers");
        }
        let state = Arc::new(Mutex::new(CliState::default()));
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let (input, input_rx) = mpsc::unbounded_channel();
        let (views_tx, mut views) = mpsc::unbounded_channel();
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let ui = Ui::new(
            scope.clone(),
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(TestSurface {
                input: input_rx,
                views: views_tx,
                log: Arc::clone(&log),
                prompt_explicit: false,
                status_bar,
                retained_replay_record_ids: None,
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        let task = tokio::spawn(ui.run());
        let initial = loop {
            let view = tokio::time::timeout(WAIT, views.recv()).await
                .expect("startup view arrives").expect("surface remains open");
            if expected_session_ids.iter().all(|id| view.sessions.contains(id)) {
                break view;
            }
        };
        Self { scope, state, controller, log, input, views, task, initial, config_frozen: false }
    }

    fn send(&self, input: &str) {
        self.input.send(InputEvent::Line(input.to_string())).expect("surface accepts input");
    }
    fn gate_metrics(
        &self,
        session_id: &str,
    ) -> oneshot::Sender<Option<TurnMetricsSummary>> {
        let (sender, receiver) = oneshot::channel();
        self.controller
            .metric_gates
            .lock()
            .expect("metric gates lock")
            .push_back((SessionId::new(session_id), receiver));
        sender
    }

    fn gate_history(&self, session_id: &str) -> oneshot::Sender<Vec<DialogMessage>> {
        let (sender, receiver) = oneshot::channel();
        self.controller
            .history_gates
            .lock()
            .expect("history gates lock")
            .push_back((SessionId::new(session_id), receiver));
        sender
    }

    fn wait_for_close(&self) -> oneshot::Receiver<()> {
        let (sender, receiver) = oneshot::channel();
        *self.controller.close_waiting.lock().expect("close waiter lock") = Some(sender);
        receiver
    }

    fn set_metrics(&self, session_id: &str, summary: TurnMetricsSummary) {
        self.controller
            .metrics
            .lock()
            .expect("metrics lock")
            .insert(SessionId::new(session_id), summary);
    }

    fn metric_reads(&self) -> Vec<SessionId> {
        self.controller
            .metric_reads
            .lock()
            .expect("metric reads lock")
            .clone()
    }

    fn active_list_calls(&self) -> usize {
        *self
            .controller
            .active_list_calls
            .lock()
            .expect("active list lock")
    }

    async fn wait_for_metric_reads(&self, expected: usize) {
        tokio::time::timeout(WAIT, async {
            loop {
                if self.metric_reads().len() >= expected {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("metric query starts");
    }

    async fn wait_for_session_load(&self, session_id: &SessionId) {
        tokio::time::timeout(WAIT, async {
            loop {
                let loaded = self
                    .controller
                    .loaded
                    .lock()
                    .expect("loaded lock")
                    .contains(session_id);
                if loaded {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("survivor history load starts");
    }

    async fn set_templates(&mut self, top: Vec<String>, bottom: Vec<String>) {
        if !self.config_frozen {
            self.scope
                .config_store()
                .freeze_startup()
                .expect("configuration freezes before template reload");
            self.config_frozen = true;
        }
        let (config, turn_footer) = {
            let state = lock(&self.state);
            (
                state.config.cli.clone(),
                state.config.shared.turn_footer.clone(),
            )
        };
        let shared = SharedFrontendTemplates {
            top_status_bar: top,
            status_bar: bottom,
            turn_footer,
        };
        let document = frontend_config_document(&config, &shared);
        self.scope
            .config_store()
            .propose_reload(&self.scope, document)
            .await
            .expect("status templates reload");
    }

    async fn next_view(&mut self, predicate: impl Fn(&ViewSnapshot) -> bool) -> ViewSnapshot {
        loop {
            let view = tokio::time::timeout(WAIT, self.views.recv()).await
                .expect("view arrives").expect("surface remains open");
            if predicate(&view) { return view; }
        }
    }

    async fn finish(self) {
        self.send("/exit");
        tokio::time::timeout(WAIT, self.task).await
            .expect("frontend exits").expect("frontend task joins").expect("frontend succeeds");
    }
}

fn frontend_config_document(
    config: &CliConfig,
    shared: &SharedFrontendTemplates,
) -> ConfigDocument {
    let mut frontend = Map::new();
    frontend.insert(
        "cli".to_string(),
        serde_json::to_value(config).expect("CLI config serializes"),
    );
    frontend.insert(
        "top_status_bar".to_string(),
        serde_json::to_value(&shared.top_status_bar).expect("top template serializes"),
    );
    frontend.insert(
        "status_bar".to_string(),
        serde_json::to_value(&shared.status_bar).expect("status template serializes"),
    );
    frontend.insert(
        "turn_footer".to_string(),
        serde_json::to_value(&shared.turn_footer).expect("footer template serializes"),
    );

    let mut document = ConfigDocument::new();
    document.insert(CONFIG_NAMESPACE.to_string(), Value::Object(frontend));
    document
}

fn state_file(directory: &Path) -> PathBuf { directory.join("frontend-cli-state.json") }

fn read_state(directory: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(state_file(directory)).expect("state file reads"))
        .expect("state JSON parses")
}

fn close_registry(result: CloseResult) -> Arc<CommandRegistry> {
    let registry = Arc::new(CommandRegistry::new());
    registry.register(Arc::new(TestCloseCommand {
        spec: CommandSpec {
            name: "/close".to_string(), aliases: Vec::new(),
            usage: "/close confirm [id]".to_string(), summary: "delete a session".to_string(),
            takes_argument: true, arg_kind: CommandArgKind::Custom,
        },
        result,
    })).expect("close command registers");
    registry
}

struct TestNewCommand {
    spec: CommandSpec,
}

#[async_trait]
impl SharedCommand for TestNewCommand {
    fn spec(&self) -> &CommandSpec { &self.spec }

    async fn execute(
        &self,
        scope: &Scope,
        _context: &CommandContext,
        args: Option<&str>,
    ) -> CoreResult<CommandOutput> {
        let controller = scope.require_service::<dyn SessionController>()?;
        let meta = controller.create_session(args.map(str::to_owned), Vec::new(), BTreeMap::new()).await?;
        let mut extra = Map::new();
        extra.insert("created_session_id".to_string(), Value::String(meta.session_id.0.clone()));
        Ok(CommandOutput {
            content: format!("registered new session {}", meta.session_id.0),
            is_error: false,
            extra,
        })
    }
}

fn new_registry() -> Arc<CommandRegistry> {
    let registry = Arc::new(CommandRegistry::new());
    registry.register(Arc::new(TestNewCommand {
        spec: CommandSpec {
            name: "/new".to_string(),
            aliases: Vec::new(),
            usage: "/new [title]".to_string(),
            summary: "create a session".to_string(),
            takes_argument: true,
            arg_kind: CommandArgKind::Custom,
        },
    })).expect("new command registers");
    registry
}

fn assert_saved_restore_order(log: &SurfaceLog, first: &SessionId, saved: &SessionId) {
    let first_seed = format!("seed:{}", first.0);
    let first_sync = format!("sync:{}", first.0);
    let saved_seed = format!("seed:{}", saved.0);
    let saved_sync = format!("sync:{}", saved.0);
    assert!(!log.timeline.iter().any(|entry| entry == &first_seed));
    assert!(!log.timeline.iter().any(|entry| entry == &first_sync));
    let saved_seed = log.timeline.iter().position(|entry| entry == &saved_seed)
        .expect("saved transcript is seeded");
    let saved_sync = log.timeline.iter().position(|entry| entry == &saved_sync)
        .expect("saved focus is synchronized");
    assert!(saved_seed < saved_sync);
}

#[tokio::test]
async fn replay_loads_once_and_hydrates_only_the_surface_retained_records() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("replay-session");
    let child = AgentId::new("child-agent");
    let turn = TurnId::new("child-turn");
    let root_messages = vec![DialogMessage::user("root history", 1)];
    let replay = SessionReplay {
        root_messages: root_messages.clone(),
        child_replies: vec![
            replay_child_reply(&session, &child, &turn, "retained-child"),
            replay_child_reply(&session, &child, &turn, "unretained-child"),
        ],
    };
    let retained_metrics = replay_metrics("retained-child", &child, &turn);
    let controller = replay_controller(
        Some(replay.clone()),
        vec![
            retained_metrics.clone(),
            replay_metrics("unretained-child", &child, &turn),
        ],
    );
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        Some(vec!["retained-child".to_string()]),
    );

    ui.seed_session_history(&session)
        .await
        .expect("typed replay seeds");
    ui.seed_session_history(&session)
        .await
        .expect("seeded history is not replayed twice");

    assert_eq!(
        controller.replay_calls.lock().expect("replay calls lock").as_slice(),
        &[(session.clone(), SESSION_REPLAY_CHILD_REPLY_LIMIT)]
    );
    assert_eq!(
        controller
            .record_id_metric_reads
            .lock()
            .expect("record ID metrics lock")
            .as_slice(),
        &[(session.clone(), vec!["retained-child".to_string()])]
    );
    assert!(controller.loaded.lock().expect("loaded lock").is_empty());
    let log = log.lock().expect("surface lock");
    assert_eq!(log.replayed, vec![(session.clone(), replay)]);
    assert_eq!(log.seeded, vec![(session.clone(), root_messages)]);
    assert_eq!(log.hydrated_metrics, vec![(session, vec![retained_metrics])]);
}

#[tokio::test]
async fn unsupported_tui_replay_uses_legacy_history() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("unsupported-replay-session");
    let controller = replay_controller(None, Vec::new());
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        None,
    );

    ui.seed_session_history(&session)
        .await
        .expect("unsupported replay falls back to legacy messages");

    assert_eq!(
        controller.replay_calls.lock().expect("replay calls lock").as_slice(),
        &[(session.clone(), SESSION_REPLAY_CHILD_REPLY_LIMIT)]
    );
    assert_eq!(
        controller.loaded.lock().expect("loaded lock").as_slice(),
        &[session.clone()]
    );
    let log = log.lock().expect("surface lock");
    assert!(log.replayed.is_empty());
    assert_eq!(
        log.seeded,
        vec![(
            session.clone(),
            vec![DialogMessage::user(format!("history for {}", session.0), 1)]
        )]
    );
}

#[tokio::test]
async fn authoritative_replay_errors_do_not_fall_back_to_legacy_history() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("replay-error-session");
    let mut controller = replay_controller(
        Some(SessionReplay {
            root_messages: vec![DialogMessage::user("history", 1)],
            child_replies: Vec::new(),
        }),
        Vec::new(),
    );
    Arc::get_mut(&mut controller)
        .expect("controller is uniquely owned")
        .replay_error = true;
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        None,
    );

    assert!(ui.seed_session_history(&session).await.is_err());
    assert_eq!(
        controller.replay_calls.lock().expect("replay calls lock").len(),
        1
    );
    assert!(controller.loaded.lock().expect("loaded lock").is_empty());
    assert!(log.lock().expect("surface lock").replayed.is_empty());
}

#[tokio::test]
async fn exact_metric_errors_leave_replayed_answers_seeded_without_footers() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("metric-error-session");
    let replay = SessionReplay {
        root_messages: vec![DialogMessage::user("history", 1)],
        child_replies: vec![replay_child_reply(
            &session,
            &AgentId::new("child-agent"),
            &TurnId::new("child-turn"),
            "child-record",
        )],
    };
    let mut controller = replay_controller(Some(replay.clone()), Vec::new());
    Arc::get_mut(&mut controller)
        .expect("controller is uniquely owned")
        .exact_metric_error = true;
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        Some(vec!["child-record".to_string()]),
    );

    ui.seed_session_history(&session)
        .await
        .expect("metrics failure does not undo seeded answers");

    let log = log.lock().expect("surface lock");
    assert_eq!(log.replayed, vec![(session.clone(), replay)]);
    assert_eq!(log.seeded.len(), 1);
    assert!(log.hydrated_metrics.is_empty());
}

#[tokio::test]
async fn unavailable_exact_metrics_leave_replayed_answers_seeded_without_footers() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("unsupported-metrics-session");
    let replay = SessionReplay {
        root_messages: vec![DialogMessage::user("history", 1)],
        child_replies: vec![replay_child_reply(
            &session,
            &AgentId::new("child-agent"),
            &TurnId::new("child-turn"),
            "child-record",
        )],
    };
    let mut controller = replay_controller(Some(replay.clone()), Vec::new());
    Arc::get_mut(&mut controller)
        .expect("controller is uniquely owned")
        .exact_metrics_supported = false;
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        Some(vec!["child-record".to_string()]),
    );

    ui.seed_session_history(&session)
        .await
        .expect("missing metrics do not undo seeded answers");

    let log = log.lock().expect("surface lock");
    assert_eq!(log.replayed, vec![(session.clone(), replay)]);
    assert_eq!(log.seeded.len(), 1);
    assert!(log.hydrated_metrics.is_empty());
}

#[tokio::test]
async fn plain_surface_keeps_legacy_history_without_replay_or_exact_metric_reads() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("plain-history-session");
    let controller = replay_controller(
        Some(SessionReplay {
            root_messages: vec![DialogMessage::user("replay history", 1)],
            child_replies: Vec::new(),
        }),
        Vec::new(),
    );
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        false,
        None,
    );

    ui.seed_session_history(&session)
        .await
        .expect("plain surface loads legacy history");

    assert!(controller.replay_calls.lock().expect("replay calls lock").is_empty());
    assert!(controller
        .record_id_metric_reads
        .lock()
        .expect("record ID metrics lock")
        .is_empty());
    assert_eq!(
        controller.loaded.lock().expect("loaded lock").as_slice(),
        &[session.clone()]
    );
    let log = log.lock().expect("surface lock");
    assert!(log.replayed.is_empty());
    assert_eq!(
        log.seeded,
        vec![(
            session.clone(),
            vec![DialogMessage::user(format!("history for {}", session.0), 1)]
        )]
    );
    assert!(log.hydrated_metrics.is_empty());
}

#[tokio::test]
async fn restart_restores_live_or_stored_focus_using_discovery_and_history() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", Some("first"));
    let b = meta("session-b", Some("second"));
    let first = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    let first_log = Arc::clone(&first.log);
    first.send("/switch session-b");
    first.finish().await;
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-b");
    assert!(first_log.lock().expect("surface lock").prompt_explicit_at_seed.iter().all(|explicit| *explicit));

    let stored = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    assert_eq!(stored.initial.focused, Some(b.session_id.clone()));
    assert_eq!(*stored.controller.attached.lock().expect("attached lock"), vec![b.session_id.clone()]);
    assert!(stored.log.lock().expect("surface lock").seeded.iter().any(|(id, messages)| {
        id == &b.session_id && messages == &vec![DialogMessage::user("history for session-b", 1)]
    }));
    assert_saved_restore_order(&stored.log.lock().expect("surface lock"), &a.session_id, &b.session_id);
    assert_eq!(*stored.controller.created.lock().expect("created lock"), 0);
    stored.finish().await;

    let live = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    assert_eq!(live.initial.focused, Some(b.session_id.clone()));
    assert!(live.controller.attached.lock().expect("attached lock").is_empty());
    assert!(live.controller.loaded.lock().expect("loaded lock").contains(&b.session_id));
    assert_saved_restore_order(&live.log.lock().expect("surface lock"), &a.session_id, &b.session_id);
    live.finish().await;
}

#[tokio::test]
async fn stale_corrupt_and_failed_restore_use_normal_focus_without_creating_sessions() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    std::fs::write(state_file(directory.path()), br#"{"last_focused_session":"unknown"}"#).expect("fixture writes");
    let stale = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    assert_eq!(stale.initial.focused, Some(a.session_id.clone()));
    assert!(stale.controller.attached.lock().expect("attached lock").is_empty());
    assert_eq!(*stale.controller.created.lock().expect("created lock"), 0);
    stale.finish().await;

    let corrupt = br#"{"last_focused_session":42,"private":"do-not-display"}"#;
    std::fs::write(state_file(directory.path()), corrupt).expect("corrupt fixture writes");
    let broken = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    assert_eq!(broken.initial.focused, Some(a.session_id.clone()));
    let notices = broken.log.lock().expect("surface lock").writes.join("\n");
    assert!(notices.contains("local state"));
    assert!(!notices.contains("do-not-display"));
    let directory_text = directory.path().display().to_string();
    assert!(!notices.contains(directory_text.as_str()));
    broken.finish().await;
    assert_eq!(std::fs::read(state_file(directory.path())).expect("corrupt state remains").as_slice(), corrupt);

    for (fail_attach, fail_seed) in [(Some("session-b"), None), (None, Some("session-b"))] {
        std::fs::write(state_file(directory.path()), br#"{"last_focused_session":"session-b"}"#).expect("fixture writes");
        let failed = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], fail_attach, fail_seed, None, None).await;
        assert_eq!(failed.initial.focused, Some(a.session_id.clone()));
        assert_eq!(*failed.controller.created.lock().expect("created lock"), 0);
        let log = failed.log.lock().expect("surface lock");
        assert!(!log.writes.join("\n").contains("session-b"));
        let fallback_seed = log.timeline.iter().position(|entry| entry == "seed:session-a")
            .expect("original live session is seeded after restore failure");
        let fallback_sync = log.timeline.iter().position(|entry| entry == "sync:session-a")
            .expect("fallback focus is synchronized");
        let restore_notice = log.timeline.iter()
            .position(|entry| entry == "write:frontend local focus could not be restored")
            .expect("failed restore is reported");
        assert!(fallback_seed < fallback_sync && fallback_sync < restore_notice);
        assert!(!log.timeline.iter().any(|entry| entry == "sync:session-b"));
        drop(log);
        failed.finish().await;
        assert_eq!(read_state(directory.path())["last_focused_session"], "session-a");
    }
    std::fs::write(state_file(directory.path()), br#"{"last_focused_session":"session-a"}"#)
        .expect("fixture writes");
    let failed_switch = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone(), b.clone()],
        Some("session-b"),
        None,
        None,
        None,
    )
    .await;
    assert_eq!(failed_switch.initial.focused, Some(a.session_id.clone()));
    let state = Arc::clone(&failed_switch.state);
    let log = Arc::clone(&failed_switch.log);
    failed_switch.send("/switch session-b");
    failed_switch.finish().await;
    assert_eq!(lock(&state).focused, Some(a.session_id.clone()));
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-a");
    let log = log.lock().expect("surface lock");
    let notice = log
        .timeline
        .iter()
        .position(|entry| entry.starts_with("write:failed to focus session session-b"))
        .expect("attach failure is reported");
    assert!(log.timeline[..notice].iter().any(|entry| entry == "sync:session-a"));
    assert!(!log.timeline.iter().any(|entry| entry == "sync:session-b"));
}

#[tokio::test]
async fn hot_directory_switch_does_not_migrate_state_or_change_focus() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let first = directory.path().join("first");
    let second = directory.path().join("second");
    std::fs::create_dir_all(&second).expect("destination directory exists");
    let incoming = br#"{"other":"kept","last_focused_session":"unrelated"}"#;
    std::fs::write(state_file(&second), incoming).expect("destination fixture writes");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let mut harness = Harness::start(&first, vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    let old = std::fs::read(state_file(&first)).expect("startup state exists");
    harness.scope.config_store().freeze_startup().expect("configuration freezes");
    let config = CliConfig { local_state_dir: second.clone(), ..CliConfig::default() };
    let document =
        frontend_config_document(&config, &SharedFrontendTemplates::default());
    harness.scope.config_store().propose_reload(&harness.scope, document).await.expect("directory reload commits");
    let view = harness.next_view(|view| view.local_state_dir == second).await;
    assert_eq!(view.focused, Some(a.session_id));
    assert_eq!(std::fs::read(state_file(&second)).expect("incoming remains").as_slice(), incoming);
    harness.send("/switch session-b");
    harness.finish().await;
    assert_eq!(read_state(&second), json!({"other":"kept", "last_focused_session":"session-b"}));
    assert_eq!(std::fs::read(state_file(&first)).expect("old remains"), old);
}

#[tokio::test]
async fn tui_status_projection_hides_ids_and_preserves_shared_values() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-full-a", None);
    let b = meta("session-full-b", Some("friendly title"));
    let registry = Arc::new(StatusBarRegistry::new());
    for key in ["session", "turn_status", "background_busy"] {
        registry.register(Arc::new(TestStatus(key))).expect("status provider registers");
    }
    let mut harness = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, None, Some(registry.clone())).await;
    assert_eq!(harness.initial.status.get("session").map(String::as_str), Some("session"));
    assert_eq!(harness.initial.status.get("turn_status").map(String::as_str), Some(""));
    assert_eq!(harness.initial.status.get("session_state").map(String::as_str), Some("idle"));
    assert!(!harness.initial.status.values().any(|value| value.contains(a.session_id.0.as_str())));
    let shared = registry.items(&harness.scope, Some(&a.session_id));
    assert_eq!(shared.get("session").map(String::as_str), Some("session-full-a"));
    assert_eq!(shared.get("turn_status").map(String::as_str), Some("turn running in session-full-a"));
    harness.send("/switch session-full-b");
    let idle = harness.next_view(|view| view.focused.as_ref() == Some(&b.session_id)).await;
    assert_eq!(idle.status.get("session").map(String::as_str), Some("friendly title"));
    assert_eq!(idle.status.get("turn_status").map(String::as_str), Some(""));
    assert_eq!(idle.status.get("session_state").map(String::as_str), Some("idle"));
    assert_eq!(idle.status.get("background_busy").map(String::as_str), Some("1 background session(s) busy"));
    harness.finish().await;
}

#[tokio::test]
async fn registered_new_focus_is_displayed_persisted_and_submits_to_created_session() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", Some("first"));
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        Some(new_registry()),
        None,
    ).await;
    assert_eq!(harness.initial.focused, Some(a.session_id.clone()));
    let mut submitted = harness.scope.event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let created = SessionId::new("session-created-1");
    harness.send("/new beta");
    let view = harness.next_view(|view| {
        view.focused.as_ref() == Some(&created) && view.sessions.contains(&created)
    }).await;
    assert_eq!(view.focused, Some(created.clone()));
    assert_eq!(*harness.controller.attached.lock().expect("attached lock"), vec![created.clone()]);
    assert_eq!(*harness.controller.loaded.lock().expect("loaded lock"), vec![a.session_id.clone(), created.clone()]);

    harness.send("target created session");
    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await.expect("submission is published").expect("submitted channel is open");
    assert_eq!(submitted.payload.session_id, created);
    assert_eq!(submitted.payload.input, "target created session");
    harness.finish().await;
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-created-1");
}

#[tokio::test]
async fn confirmed_deletion_updates_focus_and_partial_close_preserves_history() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let deleted = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, Some(close_registry(CloseResult::Deleted)), None).await;
    let state = Arc::clone(&deleted.state);
    let log = Arc::clone(&deleted.log);
    deleted.send("/close confirm");
    deleted.finish().await;
    assert_eq!(lock(&state).focused, Some(b.session_id.clone()));
    assert!(!lock(&state).sessions.iter().any(|meta| meta.session_id == a.session_id));
    assert_eq!(log.lock().expect("surface lock").forgotten, vec![a.session_id.clone()]);
    assert!(!log.lock().expect("surface lock").writes.iter().any(|line| line.contains("late deleted content")));
    assert!(!log.lock().expect("surface lock").writes.iter().any(|line| line.contains("session session-a created")));
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-b");

    std::fs::write(state_file(directory.path()), br#"{"last_focused_session":"session-a"}"#).expect("fixture writes");
    let partial = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, Some(close_registry(CloseResult::Partial)), None).await;
    let state = Arc::clone(&partial.state);
    let log = Arc::clone(&partial.log);
    partial.send("/close confirm");
    partial.finish().await;
    assert_eq!(lock(&state).focused, Some(b.session_id));
    assert!(lock(&state).sessions.iter().any(|meta| meta.session_id == a.session_id));
    assert!(log.lock().expect("surface lock").forgotten.is_empty());
}

#[tokio::test]
async fn close_releases_summary_lease_and_clears_before_deferred_survivor_commit() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        Some(close_registry(CloseResult::Deleted)),
        None,
    )
    .await;
    let release_summary = harness.gate_metrics(&a.session_id.0);
    harness
        .set_templates(vec!["{recorded_root_turns}".to_string()], Vec::new())
        .await;
    harness.wait_for_metric_reads(1).await;
    let release_history = harness.gate_history(&b.session_id.0);
    let close_waiting = harness.wait_for_close();
    let timeline_start = harness.log.lock().expect("surface lock").timeline.len();
    let state = Arc::clone(&harness.state);
    let log = Arc::clone(&harness.log);

    harness.send("/close confirm");
    tokio::time::timeout(WAIT, close_waiting)
        .await
        .expect("close starts while summary owns its lease")
        .expect("close wait signal arrives");
    release_summary
        .send(Some(metric_summary(3, 0)))
        .expect("held summary completes");
    harness.wait_for_session_load(&b.session_id).await;

    let (before_survivor, sync_count_before_survivor) = {
        let log = log.lock().expect("surface lock");
        (log.timeline.clone(), log.sync_count)
    };
    let neutral = before_survivor[timeline_start..]
        .iter()
        .position(|entry| entry == "sync:none")
        .map(|index| index + timeline_start)
        .expect("no-focus view clears the closed transcript");
    let forgotten = before_survivor
        .iter()
        .position(|entry| entry == "forget:session-a")
        .expect("closed transcript is forgotten");
    assert!(neutral < forgotten);
    assert!(!before_survivor[timeline_start..]
        .iter()
        .any(|entry| entry == "sync:session-b"));

    release_history
        .send(vec![DialogMessage::user("survivor history", 2)])
        .expect("survivor history is released");
    let committed = harness
        .next_view(|view| view.focused.as_ref() == Some(&b.session_id))
        .await;
    assert!(committed.sync_count > sync_count_before_survivor);
    let final_timeline = log.lock().expect("surface lock").timeline.clone();
    let target_sync = final_timeline
        .iter()
        .position(|entry| entry == "sync:session-b")
        .expect("survivor view commits");
    let seed = final_timeline
        .iter()
        .position(|entry| entry == "seed:session-b")
        .expect("survivor history is seeded");
    assert!(neutral < forgotten && forgotten < seed && seed < target_sync);

    harness.finish().await;
    assert_eq!(lock(&state).focused, Some(b.session_id.clone()));
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-b");
}

#[tokio::test]
async fn a_new_session_can_reuse_an_id_after_deleted_events_are_discarded() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let mut harness = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, Some(close_registry(CloseResult::Deleted)), None).await;
    harness.send("/close confirm");
    harness.next_view(|view| view.focused.as_ref() == Some(&b.session_id)).await;
    let log = Arc::clone(&harness.log);
    harness.send("/config");
    harness.next_view(|_| log.lock().expect("surface lock").writes.iter().any(|line| line.starts_with("config v"))).await;
    assert!(!log.lock().expect("surface lock").writes.iter().any(|line| line.contains("late deleted content")));

    let mut recreated = a.clone();
    recreated.created_at_ms = a.created_at_ms + 1;
    harness.controller.live.lock().expect("live lock").push(recreated.clone());
    harness.scope.require_service::<dyn SessionStore>().expect("store service")
        .create_session(recreated.clone()).await.expect("session recreated");
    harness.scope.event_bus().publish(
        &topics::SESSION_CREATED,
        &harness.scope,
        "frontend_cli_test",
        None,
        SessionCreatedEvent { meta: recreated, scope_id: harness.scope.id() },
    ).await.expect("creation event publishes");
    harness.next_view(|view| view.sessions.contains(&a.session_id)).await;
    harness.scope.event_bus().publish(
        &topics::LLM_RESPONSE_CHUNK,
        &harness.scope,
        "frontend_cli_test",
        None,
        LlmResponseChunkEvent {
            session_id: a.session_id,
            agent_id: AgentId::new("agent-new"),
            llm_call_id: None,
            turn_id: TurnId::new("turn-new"),
            delta: "new incarnation content".to_string(),
        },
    ).await.expect("new content publishes");
    harness.finish().await;
    assert!(log.lock().expect("surface lock").writes.iter().any(|line| line.contains("new incarnation content")));
}

#[tokio::test]
async fn confirmed_close_removes_stored_only_targets_and_clears_the_last_focus() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let stored = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, Some(close_registry(CloseResult::Deleted)), None).await;
    let state = Arc::clone(&stored.state);
    let log = Arc::clone(&stored.log);
    let controller = Arc::clone(&stored.controller);
    stored.send("/close confirm session-b");
    stored.finish().await;
    assert_eq!(lock(&state).focused, Some(a.session_id.clone()));
    assert!(!lock(&state).sessions.iter().any(|meta| meta.session_id == b.session_id));
    assert_eq!(log.lock().expect("surface lock").forgotten, vec![b.session_id]);
    assert!(controller.attached.lock().expect("attached lock").is_empty());
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-a");

    let last = Harness::start(directory.path(), vec![a.clone()], vec![a], None, None, Some(close_registry(CloseResult::Deleted)), None).await;
    let state = Arc::clone(&last.state);
    last.send("/close confirm");
    last.finish().await;
    assert!(lock(&state).focused.is_none());
    assert!(read_state(directory.path()).get("last_focused_session").is_none());
}

#[tokio::test]
async fn state_io_failure_does_not_block_a_focus_change() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let harness = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a, b.clone()], None, None, None, None).await;
    std::fs::remove_file(state_file(directory.path())).expect("startup state removed");
    std::fs::create_dir(state_file(directory.path())).expect("unreadable state fixture");
    let state = Arc::clone(&harness.state);
    let log = Arc::clone(&harness.log);
    harness.send("/switch session-b");
    harness.finish().await;
    assert_eq!(lock(&state).focused, Some(b.session_id));
    assert!(state_file(directory.path()).is_dir());
    let log = log.lock().expect("surface lock");
    let diagnostic = log.writes.iter().find(|line| line.contains("local state")).expect("diagnostic shown");
    assert!(!diagnostic.contains("session-b"));
    let directory_text = directory.path().display().to_string();
    assert!(!diagnostic.contains(directory_text.as_str()));
}

#[tokio::test]
async fn bare_and_invalid_close_results_do_not_change_frontend_focus() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let harness = Harness::start(directory.path(), vec![a.clone()], vec![a.clone()], None, None, Some(close_registry(CloseResult::Deleted)), None).await;
    let state = Arc::clone(&harness.state);
    let log = Arc::clone(&harness.log);
    let controller = Arc::clone(&harness.controller);
    harness.send("/close");
    harness.send("/close session-a");
    harness.send("/close confirm session-a extra");
    harness.finish().await;
    assert_eq!(lock(&state).focused, Some(a.session_id.clone()));
    assert!(controller.live.lock().expect("live lock").iter().any(|meta| meta.session_id == a.session_id));
    assert!(log.lock().expect("surface lock").forgotten.is_empty());
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-a");
}

#[tokio::test]
async fn status_hydration_is_demand_driven_and_refreshes_only_requested_data() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-metrics-a", None);
    let b = meta("session-metrics-b", None);
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let active_list_calls = harness.active_list_calls();
    harness.set_metrics(&a.session_id.0, metric_summary(4, 2));

    harness
        .set_templates(vec!["{{recorded_root_turns}}".to_string()], Vec::new())
        .await;
    harness
        .next_view(|view| view.top_status_bar == vec!["{{recorded_root_turns}}"])
        .await;
    assert!(harness.metric_reads().is_empty());
    assert_eq!(harness.active_list_calls(), active_list_calls);

    harness
        .set_templates(
            vec!["{session}".to_string()],
            vec!["{recorded_root_turns}".to_string()],
        )
        .await;
    harness.wait_for_metric_reads(1).await;
    let fetched = harness
        .next_view(|view| {
            view.bottom_status_bar == vec!["{recorded_root_turns}"]
                && view.status.get("recorded_root_turns").map(String::as_str) == Some("4")
        })
        .await;
    assert_eq!(harness.metric_reads(), vec![a.session_id.clone()]);
    assert_eq!(harness.active_list_calls(), active_list_calls);

    harness
        .scope
        .event_bus()
        .publish(
            &topics::STATUS_BAR_UPDATED,
            &harness.scope,
            "frontend_cli_test",
            None,
            StatusBarUpdatedEvent {
                session_id: Some(a.session_id.clone()),
                key: Some("model".to_string()),
            },
        )
        .await
        .expect("status refresh publishes");
    harness
        .next_view(|view| view.sync_count > fetched.sync_count)
        .await;
    assert_eq!(harness.metric_reads(), vec![a.session_id.clone()]);

    harness
        .set_templates(vec!["{live_session_count}".to_string()], Vec::new())
        .await;
    let live_count = harness
        .next_view(|view| {
            view.top_status_bar == vec!["{live_session_count}"]
                && view.status.get("live_session_count").map(String::as_str) == Some("2")
        })
        .await;
    assert!(live_count.sync_count > fetched.sync_count);
    assert_eq!(harness.metric_reads(), vec![a.session_id.clone()]);
    assert_eq!(harness.active_list_calls(), active_list_calls + 1);
    harness.finish().await;
}

#[tokio::test]
async fn status_hydration_cancels_stale_a_to_b_to_a_results() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-hydrate-a", None);
    let b = meta("session-hydrate-b", None);
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let stale = harness.gate_metrics(&a.session_id.0);
    harness.set_metrics(&a.session_id.0, metric_summary(22, 0));
    harness
        .set_templates(vec!["{recorded_root_turns}".to_string()], Vec::new())
        .await;
    harness
        .next_view(|view| view.top_status_bar == vec!["{recorded_root_turns}"])
        .await;
    harness.wait_for_metric_reads(1).await;

    harness.send("/switch session-hydrate-b");
    harness.send("/switch session-hydrate-a");
    let returned_to_a = harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&a.session_id)
                && view.status.get("recorded_root_turns").map(String::as_str) == Some("22")
        })
        .await;
    assert!(returned_to_a.sync_count > 0);
    assert!(stale.send(Some(metric_summary(99, 0))).is_err());
    assert_eq!(
        harness.metric_reads(),
        vec![a.session_id.clone(), a.session_id.clone()]
    );
    harness.finish().await;
}

#[tokio::test]
async fn status_template_change_cancels_the_previous_hydration() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-template", None);
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let stale = harness.gate_metrics(&a.session_id.0);
    harness.set_metrics(&a.session_id.0, metric_summary(4, 0));
    harness
        .set_templates(vec!["{recorded_root_turns}".to_string()], Vec::new())
        .await;
    harness
        .next_view(|view| view.top_status_bar == vec!["{recorded_root_turns}"])
        .await;
    harness.wait_for_metric_reads(1).await;

    harness.set_metrics(&a.session_id.0, metric_summary(0, 8));
    harness
        .set_templates(vec!["{recorded_subagent_turns}".to_string()], Vec::new())
        .await;
    harness.wait_for_metric_reads(2).await;
    harness
        .next_view(|view| {
            view.top_status_bar == vec!["{recorded_subagent_turns}"]
                && view.status.get("recorded_subagent_turns").map(String::as_str) == Some("8")
        })
        .await;
    assert!(stale.send(Some(metric_summary(99, 0))).is_err());
    assert_eq!(
        harness.metric_reads(),
        vec![a.session_id.clone(), a.session_id.clone()]
    );
    harness.finish().await;
}

#[tokio::test]
async fn plain_surface_does_not_hydrate_status_placeholders() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-plain-status", None);
    let mut harness = Harness::start_with_status_bar(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
        false,
    )
    .await;
    let active_list_calls = harness.active_list_calls();
    harness.set_metrics(&a.session_id.0, metric_summary(3, 0));
    harness
        .set_templates(
            vec!["{recorded_root_turns}".to_string()],
            vec!["{live_session_count}".to_string()],
        )
        .await;
    harness
        .next_view(|view| view.top_status_bar == vec!["{recorded_root_turns}"])
        .await;
    tokio::task::yield_now().await;
    assert!(harness.metric_reads().is_empty());
    assert_eq!(harness.active_list_calls(), active_list_calls);
    harness.finish().await;
}

#[tokio::test]
async fn focus_switch_commits_seeded_transcript_and_projected_status_before_notice() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("focus-a", Some("Alpha"));
    let b = meta("focus-b", Some("Bravo"));
    let registry = Arc::new(StatusBarRegistry::new());
    registry.register(Arc::new(TestStatus("session"))).expect("status provider registers");
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        Some(registry),
    )
    .await;
    harness.set_metrics(&a.session_id.0, metric_summary(7, 0));
    harness
        .set_templates(vec!["{session}".to_string()], vec!["{recorded_root_turns}".to_string()])
        .await;
    harness.wait_for_metric_reads(1).await;
    harness
        .next_view(|view| view.status.get("recorded_root_turns").map(String::as_str) == Some("7"))
        .await;

    harness.send("/switch focus-b");
    let committed = harness
        .next_view(|view| view.focused.as_ref() == Some(&b.session_id))
        .await;
    assert_eq!(committed.status.get("session").map(String::as_str), Some("Bravo"));
    assert_eq!(committed.status.get("recorded_root_turns").map(String::as_str), Some(""));
    harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&b.session_id)
                && view.sync_count > committed.sync_count
        })
        .await;
    let log = harness.log.lock().expect("surface lock");
    let seeded = log.timeline.iter().position(|entry| entry == "seed:focus-b")
        .expect("target history is seeded");
    let focused = log.timeline.iter().position(|entry| entry == "sync:focus-b")
        .filter(|index| *index > seeded)
        .expect("target view commits after history seeding");
    let notice = log.timeline.iter().position(|entry| entry == "write:focused session focus-b")
        .expect("focus notice is written");
    assert!(focused < notice, "the focused view commits before its notice");
    drop(log);
    harness.finish().await;
}

#[tokio::test]
async fn live_count_hydrates_without_focus_and_displays_supported_empty() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let mut harness = Harness::start(
        directory.path(),
        Vec::new(),
        Vec::new(),
        None,
        None,
        None,
        None,
    )
    .await;
    let startup_sync = harness.initial.sync_count;
    harness.next_view(|view| view.sync_count > startup_sync).await;
    let active_list_calls = harness.active_list_calls();
    harness
        .set_templates(vec!["{live_session_count}".to_string()], Vec::new())
        .await;
    let empty = harness
        .next_view(|view| {
            view.focused.is_none()
                && view.status.get("live_session_count").map(String::as_str) == Some("0")
        })
        .await;
    assert!(empty.sync_count > startup_sync);
    assert_eq!(harness.active_list_calls(), active_list_calls + 1);
    assert!(harness.metric_reads().is_empty());
    harness.finish().await;
}

#[tokio::test]
async fn live_count_completes_while_focused_summary_read_is_held() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("held-summary", None);
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let startup_sync = harness.initial.sync_count;
    harness.next_view(|view| view.sync_count > startup_sync).await;
    let active_list_calls = harness.active_list_calls();
    let release_summary = harness.gate_metrics(&a.session_id.0);
    harness
        .set_templates(
            vec!["{recorded_root_turns}".to_string()],
            vec!["{live_session_count}".to_string()],
        )
        .await;
    let count_view = harness
        .next_view(|view| {
            view.top_status_bar == vec!["{recorded_root_turns}"]
                && view.status.get("live_session_count").map(String::as_str) == Some("1")
        })
        .await;
    assert_eq!(count_view.status.get("recorded_root_turns").map(String::as_str), Some(""));
    assert_eq!(harness.metric_reads(), vec![a.session_id.clone()]);
    assert_eq!(harness.active_list_calls(), active_list_calls + 1);

    release_summary
        .send(Some(metric_summary(5, 0)))
        .expect("held summary is still requested");
    let hydrated = harness
        .next_view(|view| {
            view.status.get("recorded_root_turns").map(String::as_str) == Some("5")
                && view.status.get("live_session_count").map(String::as_str) == Some("1")
        })
        .await;
    assert!(hydrated.sync_count > count_view.sync_count);
    assert_eq!(harness.active_list_calls(), active_list_calls + 1);
    harness.finish().await;
}

#[tokio::test]
async fn only_exact_root_global_count_hint_requeries_live_sessions() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("status-hints", None);
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a],
        None,
        None,
        None,
        None,
    )
    .await;
    let startup_sync = harness.initial.sync_count;
    harness.next_view(|view| view.sync_count > startup_sync).await;
    harness
        .set_templates(vec!["{live_session_count}".to_string()], Vec::new())
        .await;
    let counted = harness
        .next_view(|view| view.status.get("live_session_count").map(String::as_str) == Some("1"))
        .await;
    let baseline_calls = harness.active_list_calls();
    harness.controller.live.lock().expect("live session lock")
        .push(meta("status-hints-second", None));

    let publish = |scope: &Scope, session_id: Option<SessionId>, key: Option<&str>| {
        let scope = scope.clone();
        let key = key.map(str::to_string);
        async move {
            scope
                .event_bus()
                .publish(
                    &topics::STATUS_BAR_UPDATED,
                    &scope,
                    "frontend_cli_test",
                    None,
                    StatusBarUpdatedEvent { session_id, key },
                )
                .await
                .expect("status hint publishes");
        }
    };
    publish(&harness.scope, None, Some("model")).await;
    let unrelated = harness
        .next_view(|view| view.sync_count > counted.sync_count)
        .await;
    assert_eq!(harness.active_list_calls(), baseline_calls);
    assert_eq!(unrelated.status.get("live_session_count").map(String::as_str), Some("1"));

    publish(
        &harness.scope,
        Some(SessionId::new("status-hints")),
        Some("live_session_count"),
    )
    .await;
    let scoped = harness
        .next_view(|view| view.sync_count > unrelated.sync_count)
        .await;
    assert_eq!(harness.active_list_calls(), baseline_calls);
    assert_eq!(scoped.status.get("live_session_count").map(String::as_str), Some("1"));

    publish(&harness.scope, None, None).await;
    let no_key = harness
        .next_view(|view| view.sync_count > scoped.sync_count)
        .await;
    assert_eq!(harness.active_list_calls(), baseline_calls);

    let child = harness.scope.fork();
    publish(&child, None, Some("live_session_count")).await;
    let child_hint = harness
        .next_view(|view| view.sync_count > no_key.sync_count)
        .await;
    assert_eq!(harness.active_list_calls(), baseline_calls);
    assert_eq!(child_hint.status.get("live_session_count").map(String::as_str), Some("1"));

    publish(&harness.scope, None, Some("live_session_count")).await;
    let refreshed = harness
        .next_view(|view| view.status.get("live_session_count").map(String::as_str) == Some("2"))
        .await;
    assert!(refreshed.sync_count > child_hint.sync_count);
    assert_eq!(harness.active_list_calls(), baseline_calls + 1);
    harness.finish().await;
}

#[test]
fn close_bookkeeping_requires_exact_confirmation_syntax() {
    let focused = SessionId::new("focused");
    assert_eq!(confirmed_close_target(Some("confirm"), Some(&focused)), Some(focused.clone()));
    assert_eq!(confirmed_close_target(Some("confirm explicit"), Some(&focused)), Some(SessionId::new("explicit")));
    assert!(confirmed_close_target(None, Some(&focused)).is_none());
    assert!(confirmed_close_target(Some("focused"), Some(&focused)).is_none());
    assert!(confirmed_close_target(Some("confirm explicit extra"), Some(&focused)).is_none());
    assert!(confirmed_close_target(Some("confirm"), None).is_none());
}

#[tokio::test]
async fn switch_attaches_internal_store_session_and_binds_current_scope() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = meta("switch-internal-store", None);
    let session_scope = scope.id();
    let mut controller = replay_controller(None, Vec::new());
    {
        let controller = Arc::get_mut(&mut controller).expect("controller is uniquely owned");
        controller.stored = vec![session.clone()];
        controller
            .live_status
            .lock()
            .expect("live status lock")
            .insert(session.session_id.clone(), live_status(session_scope));
    }
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session.session_id,
        Arc::new(Mutex::new(SurfaceLog::default())),
        true,
        None,
    );

    ui.switch_session(Some(session.session_id.0.clone()))
        .await
        .expect("stored session attaches through switch");

    assert_eq!(
        controller.attached.lock().expect("attached lock").as_slice(),
        &[session.session_id.clone()]
    );
    assert_eq!(
        ui.live_session_scopes
            .get(&session.session_id)
            .map(|live| live.scope_id),
        Some(session_scope)
    );
}

#[tokio::test]
async fn scoped_status_event_binds_only_after_external_official_attach() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = meta("external-status-attach", None);
    let session_scope = scope.id();
    let mut controller = replay_controller(None, Vec::new());
    {
        let controller = Arc::get_mut(&mut controller).expect("controller is uniquely owned");
        controller.stored = vec![session.clone()];
        controller
            .live_status
            .lock()
            .expect("live status lock")
            .insert(session.session_id.clone(), live_status(session_scope));
    }
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session.session_id,
        Arc::new(Mutex::new(SurfaceLog::default())),
        true,
        None,
    );
    let status_event = || BusEvent::StatusBarUpdated {
        payload: Arc::new(StatusBarUpdatedEvent {
            session_id: Some(session.session_id.clone()),
            key: Some("turn_status".to_string()),
        }),
        scope_id: session_scope,
    };

    assert!(!ui
        .handle_event_in_scope(1, status_event(), session_scope, scope.lineage())
        .await
        .expect("status without a live attach is handled"));
    assert!(!ui.live_session_scopes.contains_key(&session.session_id));

    controller
        .attach_session(&session.session_id)
        .await
        .expect("external official attach succeeds");
    assert!(!ui
        .handle_event_in_scope(2, status_event(), session_scope, scope.lineage())
        .await
        .expect("external attach status event is handled"));
    assert_eq!(
        ui.live_session_scopes
            .get(&session.session_id)
            .map(|live| live.scope_id),
        Some(session_scope)
    );
}

#[tokio::test]
async fn first_external_attach_answer_and_terminal_bind_before_status_event() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = meta("external-answer-before-status", None);
    let session_scope = scope.fork();
    let mut controller = replay_controller(None, Vec::new());
    {
        let controller = Arc::get_mut(&mut controller).expect("controller is uniquely owned");
        controller.stored = vec![session.clone()];
        controller
            .live_status
            .lock()
            .expect("live status lock")
            .insert(session.session_id.clone(), live_status(session_scope.id()));
    }
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = answer_footer_ui(
        &scope,
        Arc::clone(&controller),
        &session.session_id,
        Arc::clone(&log),
    );
    controller
        .attach_session(&session.session_id)
        .await
        .expect("external official attach succeeds");

    let agent_id = AgentId::new("external-agent");
    let turn_id = TurnId::new("external-turn");
    let agent_scope = session_scope.fork();
    let turn_scope = agent_scope.fork();
    let anchor = TurnDisplayAnchor {
        session_id: session.session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        record_id: "external-record".to_string(),
        root_record_id: "external-record".to_string(),
        parent_record_id: None,
        parent_agent_id: None,
        kind: TurnDisplayAnchorKind::FinalReply,
        root_reply_ordinal: None,
    };
    let mut message = DialogMessage::assistant("first external answer", Vec::new(), 1);
    message.extra.insert(
        rcode_protocol::TURN_DISPLAY_ANCHOR_KEY.to_string(),
        serde_json::to_value(anchor).expect("answer anchor serializes"),
    );
    turn_scope
        .event_bus()
        .publish(
            &rcode_protocol::topics::LLM_RESPONSE_COMPLETED,
            &turn_scope,
            "focus-test",
            None,
            rcode_protocol::LlmResponseCompletedEvent {
                session_id: session.session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                llm_call_id: None,
                message,
                finish_reason: rcode_protocol::FinishReason::Stop,
                usage: rcode_protocol::TokenUsage::default(),
            },
        )
        .await
        .expect("first answer publishes");
    let answer = ui.events.next().await.expect("event stream remains open")
        .expect("first answer is dequeued before status");
    ui.handle_enveloped_event(answer)
        .await
        .expect("first answer binds the external scope");
    assert_eq!(
        ui.live_session_scopes
            .get(&session.session_id)
            .map(|live| live.scope_id),
        Some(session_scope.id())
    );

    let metrics = TurnMetricsView {
        record: TurnMetricsRecord {
            record_id: "external-record".to_string(),
            parent_record_id: None,
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            status: TurnCompletionStatus::Completed,
            completed_at_ms: 42,
            duration_ms: 12,
            totals: TurnMetricsTotals::default(),
        },
        total_tokens: Some(5),
    };
    turn_scope
        .event_bus()
        .publish(
            &rcode_protocol::topics::SESSION_TURN_COMPLETED,
            &turn_scope,
            "focus-test",
            None,
            rcode_protocol::TurnCompletedEvent {
                session_id: session.session_id.clone(),
                agent_id,
                turn_id,
                status: TurnCompletionStatus::Completed,
                final_content: Some("first external answer".to_string()),
                error: None,
                total_usage: rcode_protocol::TokenUsage::default(),
                turn_metrics: Some(metrics.clone()),
            },
        )
        .await
        .expect("terminal publishes");
    let terminal = ui.events.next().await.expect("event stream remains open")
        .expect("terminal is dequeued before status");
    ui.handle_enveloped_event(terminal)
        .await
        .expect("terminal joins the first answer footer");
    assert_eq!(
        log.lock()
            .expect("surface log lock")
            .hydrated_metrics
            .as_slice(),
        &[(session.session_id.clone(), vec![metrics])]
    );

    session_scope
        .event_bus()
        .publish(
            &rcode_protocol::topics::STATUS_BAR_UPDATED,
            &session_scope,
            "focus-test",
            None,
            StatusBarUpdatedEvent {
                session_id: Some(session.session_id.clone()),
                key: Some("turn_status".to_string()),
            },
        )
        .await
        .expect("later status event publishes");
    let status = ui.events.next().await.expect("event stream remains open")
        .expect("later status is dequeued");
    assert!(!ui
        .handle_enveloped_event(status)
        .await
        .expect("later status is processed"));
}

#[tokio::test]
async fn confirmed_local_deletion_retires_scope_before_queued_events() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = meta("deleted-live-session", None);
    let session_id = session.session_id.clone();
    let session_scope = scope.id();
    let mut controller = replay_controller(None, Vec::new());
    {
        let controller = Arc::get_mut(&mut controller).expect("controller is uniquely owned");
        controller.live.lock().expect("live lock").push(session.clone());
        controller
            .live_status
            .lock()
            .expect("live status lock")
            .insert(session_id.clone(), live_status(session_scope));
    }
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session_id,
        Arc::new(Mutex::new(SurfaceLog::default())),
        true,
        None,
    );
    lock(&ui.state).upsert_session_with_focus(session, false);
    ui.bind_live_session_scope(&session_id, session_scope, 1)
        .await
        .expect("scope binds");
    controller
        .live
        .lock()
        .expect("live lock")
        .retain(|meta| &meta.session_id != &session_id);

    ui.apply_close_result(&session_id, true, true)
        .await
        .expect("confirmed deletion applies");

    let deletion_fence = ui.deleted_sessions[&session_id];
    assert!(!ui.live_session_scopes.contains_key(&session_id));
    assert!(!ui
        .handle_event_in_scope(
            deletion_fence,
            BusEvent::StatusBarUpdated {
                payload: Arc::new(StatusBarUpdatedEvent {
                    session_id: Some(session_id.clone()),
                    key: Some("turn_status".to_string()),
                }),
                scope_id: session_scope,
            },
            session_scope,
            scope.lineage(),
        )
        .await
        .expect("stale status event is ignored"));
    assert!(!ui
        .handle_event_in_scope(
            deletion_fence,
            BusEvent::SessionClosed(Arc::new(SessionClosedEvent {
                session_id: session_id.clone(),
                reason: "deleted".to_string(),
            })),
            session_scope,
            scope.lineage(),
        )
        .await
        .expect("queued close is ignored"));
    assert!(!ui.live_session_scopes.contains_key(&session_id));
}
