//! `rcode-frontend-cli`: interactive multi-session terminal frontend (`rcode-frontend-cli`).
//!
//! Provides the line-oriented CLI by default and an opt-in full-screen TUI behind
//! `feature = "tui"`. It communicates exclusively through `rcode-core` primitives and
//! `rcode-protocol` contracts (`CLI-EXC-01`, `CLI-EXC-02`) and never touches LLM providers,
//! tool execution, or sibling implementation crates.
//!
//! Spec: CLI-API-01..05, CLI-ACC-01..12, CLI-EXC-01..05

#![forbid(unsafe_code)]

mod approval;
mod bus;
mod bindings;
mod checkpoint;
mod commands;
mod display;
mod config;
mod history;
mod io;
#[cfg(feature = "tui")]
mod keys;
#[cfg(feature = "tui")]
mod local_state;
mod plain;
mod runtime;
mod state;
#[cfg(feature = "tui")]
mod status;
mod surface;
#[cfg(feature = "tui")]
mod tui;

pub use config::{CliConfig, NotificationGrouping, ToolResultMode};
#[cfg(feature = "tui")]
pub use config::TuiKeybindings;
pub use io::CliIo;

use crate::bus::EventStreams;
use crate::checkpoint::{DrainControl, HistoryCheckpointParticipant};
use crate::bindings::CliBindings;
use crate::config::{
    read_section, system_home, ResolvedFrontendConfig, CLI_OWNER, CONFIG_NAMESPACE,
};
use crate::plain::PlainSurface;
use crate::runtime::Ui;
use crate::state::{lock, CliState};
use crate::surface::Surface;
use async_trait::async_trait;
use rcode_core::{
    BoxFuture, CheckpointParticipation, ConfigDiagnostic, ConfigResolutionContext,
    ConfigValidationPayload, CoreError, CoreResult, Extension, HookOutcome,
    InterruptSignalPayload, QuiescePhase, Scope, StateKey, HOOK_CONFIG_VALIDATE,
    HOOK_SIGNAL_INTERRUPT,
};
use rcode_protocol::{
    OperationContext, OperationIdIssuer, SessionController, SessionId, ShellApprovalBroker,
    ShellApprovalOwner, TurnId,
};
use std::io::IsTerminal;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// Canonical extension name and configuration/document namespace (`CLI-API-01`).
pub(crate) const EXTENSION_NAME: &str = "frontend_cli";
/// Event source attributed to frontend submissions.
pub(crate) const FRONTEND_SOURCE: &str = EXTENSION_NAME;

/// Root-scoped handle used by the signal hook to reach the live focus/turn state.
///
/// The key is private to this crate; `StateKey` keeps it type-safe without adding a public
/// contract (`CTR-API-01`).
const INTERRUPT_STATE: StateKey<Arc<Mutex<CliState>>> =
    StateKey::new("frontend_cli.internal.ui_state");
const APPROVAL_OWNER: StateKey<Arc<Mutex<Option<Arc<ShellApprovalOwner>>>>> =
    StateKey::new("frontend_cli.internal.approval_owner");

/// Interactive CLI/TUI frontend extension (`CLI-API-01`).
///
/// Spec: CLI-API-01
pub struct FrontendCliExtension {
    state: Arc<Mutex<CliState>>,
    participant: Arc<HistoryCheckpointParticipant>,
    control: Arc<DrainControl>,
    resolution: Arc<ConfigResolutionContext>,
    io: Arc<Mutex<Option<CliIo>>>,
    events: Mutex<Option<EventStreams>>,
    approval_owner: Arc<Mutex<Option<Arc<ShellApprovalOwner>>>>,
    initialized: AtomicBool,
}

impl FrontendCliExtension {
    /// Creates an extension that opens process stdin/stdout in `run` (`CLI-API-01`).
    pub fn new() -> Self {
        let state = Arc::new(Mutex::new(CliState::default()));
        let resolution = Arc::new(ConfigResolutionContext::new(system_home()));
        let io = Arc::new(Mutex::new(None));
        let participant = Arc::new(HistoryCheckpointParticipant::new(
            Arc::clone(&state),
            Arc::clone(&resolution),
            Arc::clone(&io),
        ));
        Self {
            state,
            participant,
            control: Arc::new(DrainControl::new()),
            resolution,
            io,
            events: Mutex::new(None),
            approval_owner: Arc::new(Mutex::new(None)),
            initialized: AtomicBool::new(false),
        }
    }

    /// Creates an extension over injected terminal streams instead of process stdio.
    ///
    /// Production presets use [`create_extension`]; embeddings and tests use this to keep
    /// isolation (`CLI-ACC-01`, `CTR-INV-07`).
    pub fn with_io(io: CliIo) -> Self {
        let extension = Self::new();
        *lock(&extension.io) = Some(io);
        extension
    }

    /// Test-only constructor with an explicitly sampled home instead of the process
    /// environment (`CTR-INV-07`).
    #[cfg(test)]
    pub(crate) fn with_home(home: Option<std::path::PathBuf>) -> Self {
        let mut extension = Self::new();
        extension.resolution = Arc::new(ConfigResolutionContext::new(home));
        extension.participant = Arc::new(HistoryCheckpointParticipant::new(
            Arc::clone(&extension.state),
            Arc::clone(&extension.resolution),
            Arc::clone(&extension.io),
        ));
        extension
    }
}

impl Default for FrontendCliExtension {
    fn default() -> Self {
        Self::new()
    }
}

/// Static factory consumed by `rcode-build` discovery (`BLD-API-01`, `CLI-API-01`).
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(FrontendCliExtension::new()))
}

// Spec: CLI-API-01
#[async_trait]
impl Extension for FrontendCliExtension {
    fn name(&self) -> &str {
        EXTENSION_NAME
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &["config_loader", "agent_runtime"]
    }

    // Spec: CLI-API-05, CORE-API-09
    fn checkpoint_participation(&self) -> CheckpointParticipation {
        let participant: Arc<dyn rcode_core::CheckpointParticipant> = self.participant.clone();
        CheckpointParticipation::Participant(participant)
    }

    // Spec: CLI-API-05
    async fn quiesce(&self, _scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        match phase {
            QuiescePhase::StopIngress => self.control.stop_ingress(),
            QuiescePhase::DrainProducers => self.control.drain_producers().await,
            QuiescePhase::DrainObservers => self.control.drain_observers(),
        }
        Ok(())
    }

    // Spec: CLI-API-01, CLI-API-02, CORE-API-08
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        if self.initialized.swap(true, Ordering::SeqCst) {
            return Err(CoreError::External {
                extension: EXTENSION_NAME.to_string(),
                message: "frontend_cli extension initialized more than once".to_string(),
            });
        }
        scope.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));

        let bindings = CliBindings::register(scope, &self.resolution)?;
        let config = load_config(scope, &self.resolution)?;
        lock(&self.state).config = config;

        let resolution = Arc::clone(&self.resolution);
        scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
            let resolution = Arc::clone(&resolution);
            let bindings = Arc::clone(&bindings);
            Box::pin(async move { validate_config(payload, &resolution, &bindings) })
        })?;
        scope.hooks().register(&HOOK_SIGNAL_INTERRUPT, 0, interrupt_hook)?;
        scope.set_local(&INTERRUPT_STATE, Arc::clone(&self.state));
        if lock(&self.io).is_none()
            && std::io::stdin().is_terminal()
            && std::io::stdout().is_terminal()
        {
            if let Some(broker) = scope.service::<ShellApprovalBroker>() {
                *lock(&self.approval_owner) = Some(Arc::new(broker.subscribe_general()?));
            }
        }
        scope.set_local(&APPROVAL_OWNER, Arc::clone(&self.approval_owner));
        *lock(&self.events) = Some(EventStreams::subscribe(scope)?);
        Ok(())
    }

    // Spec: CLI-API-01
    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let events = lock(&self.events).take().ok_or_else(|| CoreError::External {
            extension: EXTENSION_NAME.to_string(),
            message: "run() called before successful init()".to_string(),
        })?;
        let selected = self.participant.selected_surface_plan();
        let injected = lock(&self.io).take();
        let surface: Box<dyn Surface> = match (selected, injected) {
            // Injected streams are always deterministic plain surfaces; they never probe or
            // touch process stdin/stdout, including in TUI builds (`CLI-ACC-07`).
            (_, Some(io)) => Box::new(PlainSurface::new(io.input, io.output)),
            #[cfg(feature = "tui")]
            (SurfacePlan::Tui, None) => {
                let config = lock(&self.state).config.clone();
                Box::new(tui::TuiSurface::start(&config)?)
            }
            _ => Box::new(PlainSurface::from_stdio()?),
        };
        let mut ui = Ui::new(
            scope,
            Arc::clone(&self.state),
            Arc::clone(&self.control),
            surface,
            events,
            Arc::clone(&self.resolution),
        );
        ui.set_approval_owner(lock(&self.approval_owner).clone());
        ui
        .run()
        .await
    }

    // Spec: CLI-API-01, CLI-API-04, CLI-ACC-03
    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        if let Some(owner) = lock(&self.approval_owner).take() {
            owner.close();
        }
        // Persistence is disabled when no sink is active, including after a startup or switch
        // failure. Never consult the configured path here: that would retry implicitly.
        let state = lock(&self.state);
        let Some(path) = state.history_path.as_ref() else {
            return Ok(());
        };
        if state.history.save(path).is_err() {
            tracing::warn!("failed to persist CLI input history");
        }
        Ok(())
    }
}

fn load_config(
    scope: &Scope,
    resolution: &ConfigResolutionContext,
) -> CoreResult<ResolvedFrontendConfig> {
    read_section(scope.config().raw_section(CONFIG_NAMESPACE), resolution)
        .map_err(|error| CoreError::Config(error.to_string()))
}

/// Surface selected for this run (`CLI-ACC-07`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SurfacePlan {
    /// Injected `CliIo`; always line-oriented and never a process terminal probe.
    InjectedPlain,
    /// Process stdio fallback; no raw mode.
    PlainStdio,
    /// Opt-in TUI over real terminal stdio.
    #[cfg(feature = "tui")]
    Tui,
}

/// Chooses a surface without touching process stdio; the probe runs only for non-injected
/// stdio, so tests can cover terminal/non-terminal cases deterministically (`CLI-ACC-07`,
/// `CTR-INV-07`).
fn plan_surface<F>(injected: bool, terminal_available: F) -> SurfacePlan
where
    F: FnOnce() -> bool,
{
    if injected {
        SurfacePlan::InjectedPlain
    } else {
        plan_stdio_surface(terminal_available)
    }
}

fn cached_surface_plan<F>(
    cache: &Mutex<Option<SurfacePlan>>,
    injected: bool,
    terminal_available: F,
) -> SurfacePlan
where
    F: FnOnce() -> bool,
{
    let mut cache = lock(cache);
    *cache.get_or_insert_with(|| plan_surface(injected, terminal_available))
}

#[cfg(feature = "tui")]
fn plan_stdio_surface<F>(terminal_available: F) -> SurfacePlan
where
    F: FnOnce() -> bool,
{
    if terminal_available() {
        SurfacePlan::Tui
    } else {
        SurfacePlan::PlainStdio
    }
}

#[cfg(not(feature = "tui"))]
fn plan_stdio_surface<F>(_terminal_available: F) -> SurfacePlan
where
    F: FnOnce() -> bool,
{
    SurfacePlan::PlainStdio
}

#[cfg(feature = "tui")]
fn stdio_terminal_available() -> bool {
    tui::terminal_available()
}

#[cfg(not(feature = "tui"))]
fn stdio_terminal_available() -> bool {
    false
}

/// `config.validate` validator for CLI-owned settings and shared frontend templates.
fn validate_config(
    payload: &mut ConfigValidationPayload,
    resolution: &ConfigResolutionContext,
    bindings: &CliBindings,
) -> CoreResult<HookOutcome> {
    let graph = match bindings.verify() {
        Ok(graph) => graph,
        Err(error) => {
            payload.rejection_reason = Some(error.diagnostic(CLI_OWNER));
            return Ok(HookOutcome::ShortCircuit);
        }
    };
    match read_section(payload.candidate.raw_section(CONFIG_NAMESPACE), resolution) {
        Ok(parsed) => match bindings.resolve_with_graph(&graph, Arc::clone(&payload.candidate)) {
            Ok(evaluated) if evaluated == parsed => Ok(HookOutcome::Continue),
            Ok(_) => {
                payload.rejection_reason = Some(ConfigDiagnostic::new(
                    CLI_OWNER,
                    "",
                    "fact_mismatch",
                    "frontend configuration facts do not match parsed values",
                ));
                Ok(HookOutcome::ShortCircuit)
            }
            Err(_) => {
                payload.rejection_reason = Some(ConfigDiagnostic::new(
                    CLI_OWNER,
                    "",
                    "resolve_failed",
                    "frontend configuration values could not be resolved",
                ));
                Ok(HookOutcome::ShortCircuit)
            }
        },
        Err(error) => {
            // Resolver failures are value-free and serde details are never echoed.
            payload.rejection_reason = Some(error.into_diagnostic());
            Ok(HookOutcome::ShortCircuit)
        }
    }
}

fn deny_approvals_for(
    owner: &ShellApprovalOwner,
    session_id: &SessionId,
    turn_id: Option<&TurnId>,
) {
    for request in owner.snapshot() {
        if &request.session_id != session_id
            || turn_id.is_some_and(|turn_id| &request.turn_id != turn_id)
        {
            continue;
        }
        let _ = owner.respond(&request.request_id, false, None);
    }
}

/// Cooperative two-tier `Ctrl+C` handler (`CORE-API-08`, `CLI-ACC-01`).
///
/// Cancels the focused session's in-flight turn (with the exact `TurnId` when this frontend
/// submitted it, otherwise the session's active turn) and short-circuits root shutdown; at an
/// idle prompt it yields so the preset's central signal handler shuts the process down
/// gracefully.
fn interrupt_hook<'a>(
    scope: &'a Scope,
    payload: &'a mut InterruptSignalPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let state = match scope.get_inherited(&INTERRUPT_STATE) {
            Ok(Some(state)) => state,
            Ok(None) => return Ok(HookOutcome::Continue),
            Err(error) => {
                tracing::warn!(error = %error.diagnostic(), "frontend_cli interrupt state unavailable");
                return Ok(HookOutcome::Continue);
            }
        };
        let active = {
            let state = lock(&state);
            match state.focused_turn() {
                Some((session_id, turn_id)) => {
                    Some((session_id.clone(), Some(turn_id.clone())))
                }
                None => match state.focused.as_ref() {
                    Some(session_id) if state.busy.contains(session_id) => {
                        Some((session_id.clone(), None))
                    }
                    _ => None,
                },
            }
        };
        let Some((session_id, turn_id)) = active else {
            return Ok(HookOutcome::Continue);
        };
        let Some(controller) = scope.service::<dyn SessionController>() else {
            tracing::warn!(
                session = %session_id.0,
                "frontend_cli cannot cancel the active turn: SessionController service missing"
            );
            return Ok(HookOutcome::Continue);
        };
        let Some(issuer) = scope.service::<OperationIdIssuer>() else {
            tracing::warn!("frontend_cli cannot cancel the active turn: operation ID issuer missing");
            return Ok(HookOutcome::Continue);
        };
        let operation_id = match issuer.issue() {
            Ok(operation_id) => operation_id,
            Err(error) => {
                tracing::warn!(error = %error.diagnostic(), "frontend_cli cannot issue a cancel operation ID");
                return Ok(HookOutcome::Continue);
            }
        };
        let handled_or_carried = |state: &Arc<Mutex<CliState>>, turn_id: Option<&rcode_protocol::TurnId>| {
            turn_id.is_some_and(|turn_id| lock(state).request_retry_cancel(turn_id))
        };
        let cancelled = match controller
            .cancel_turn(
                OperationContext::new(operation_id),
                &session_id,
                turn_id.as_ref(),
            )
            .await
        {
            Ok(result) if result.outcome.accepted => true,
            Ok(_) => handled_or_carried(&state, turn_id.as_ref()),
            Err(error) => {
                tracing::warn!(
                    session = %session_id.0,
                    error = %error.diagnostic(),
                    "frontend_cli failed to cancel the active turn"
                );
                handled_or_carried(&state, turn_id.as_ref())
            }
        };
        if !cancelled {
            return Ok(HookOutcome::Continue);
        }
        if let Ok(Some(owner)) = scope.get_inherited(&APPROVAL_OWNER) {
            if let Some(owner) = lock(&owner).as_ref() {
                deny_approvals_for(owner, &session_id, turn_id.as_ref());
            }
        }
        payload.handled_by = Some(EXTENSION_NAME.to_string());
        Ok(HookOutcome::ShortCircuit)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn injected_streams_use_plain_without_probing_process_stdio() {
        let cache = Mutex::new(None);
        assert_eq!(
            cached_surface_plan(&cache, true, || panic!("injected IO must not probe a terminal")),
            SurfacePlan::InjectedPlain
        );
        assert_eq!(
            cached_surface_plan(&cache, false, || panic!("cached plan must not probe a terminal")),
            SurfacePlan::InjectedPlain
        );
    }

    #[test]
    fn non_terminal_stdio_uses_the_plain_fallback() {
        assert_eq!(
            plan_surface(false, || false),
            SurfacePlan::PlainStdio
        );
    }

    #[cfg(feature = "tui")]
    #[test]
    fn terminal_stdio_selects_tui_when_compiled() {
        assert_eq!(plan_surface(false, || true), SurfacePlan::Tui);
    }

    #[cfg(not(feature = "tui"))]
    #[test]
    fn terminal_stdio_without_the_tui_feature_uses_plain() {
        assert_eq!(
            plan_surface(false, || true),
            SurfacePlan::PlainStdio
        );
    }

    #[test]
    fn validator_rejects_invalid_candidate_after_verifying_owner_bindings() {
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        let resolution =
            ConfigResolutionContext::new(Some(std::path::PathBuf::from("/home/user")));
        let bindings = CliBindings::register(&scope, &resolution)
            .expect("frontend owner bindings register");
        let mut invalid_document = rcode_core::ConfigDocument::new();
        invalid_document.insert(
            CONFIG_NAMESPACE.to_string(),
            serde_json::json!({ "top_status_bar": null }),
        );
        let invalid = Scope::new_root(invalid_document);
        let mut payload = ConfigValidationPayload {
            current: scope.config(),
            candidate: invalid.config(),
            changed_sections: vec![CONFIG_NAMESPACE.to_string()],
            rejection_reason: None,
        };

        assert!(matches!(
            validate_config(&mut payload, &resolution, &bindings)
                .expect("validator returns short circuit"),
            HookOutcome::ShortCircuit
        ));
        let reason = payload
            .rejection_reason
            .expect("rejection carries a structured diagnostic");
        assert_eq!(reason.owner(), "frontend_shared");
        assert_eq!(reason.field(), "frontend.top_status_bar");
        assert_eq!(reason.code(), "invalid_type");
        assert_eq!(reason.guidance(), "use an array of status template strings");
    }

    #[test]
    fn validator_returns_stable_graph_diagnostic_before_candidate_parsing() {
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        let registry = scope.get_or_init_service(|| {
            Arc::new(rcode_config_contract::BindingRegistry::new())
        });
        registry.register_owner(rcode_config_contract::OwnerDeclaration::new(
            "frontend_cli",
            "other.frontend_cli",
            "other.frontend_cli.config.validate",
            rcode_config_contract::SectionAbsent::Defaults,
            rcode_config_contract::SectionNull::Reject,
            rcode_config_contract::PartialSection::FillFieldDefaults,
            rcode_config_contract::UnknownFields::Ignore,
            Vec::new(),
        ));
        let resolution =
            ConfigResolutionContext::new(Some(std::path::PathBuf::from("/home/user")));
        let bindings = CliBindings::register(&scope, &resolution)
            .expect("frontend owner bindings register");
        let expected_reason = match bindings.verify() {
            Err(error) => error.diagnostic(CLI_OWNER),
            Ok(_) => panic!("duplicate owner graph should be rejected"),
        };
        let mut invalid_document = rcode_core::ConfigDocument::new();
        invalid_document.insert(
            CONFIG_NAMESPACE.to_string(),
            serde_json::json!({ "top_status_bar": null }),
        );
        let invalid = Scope::new_root(invalid_document);
        let mut payload = ConfigValidationPayload {
            current: scope.config(),
            candidate: invalid.config(),
            changed_sections: vec![CONFIG_NAMESPACE.to_string()],
            rejection_reason: None,
        };

        assert!(matches!(
            validate_config(&mut payload, &resolution, &bindings)
                .expect("validator returns short circuit"),
            HookOutcome::ShortCircuit
        ));
        assert_eq!(payload.rejection_reason, Some(expected_reason));
    }

    #[tokio::test]
    async fn init_rejects_a_missing_home_for_the_history_sink() {
        let mut document = rcode_core::ConfigDocument::new();
        document.insert(
            CONFIG_NAMESPACE.to_string(),
            serde_json::json!({ "cli": { "history_file": "~/state/cli-history" } }),
        );
        let scope = Scope::new_root(document);
        let extension = FrontendCliExtension::with_home(None);
        let error = extension.init(&scope).await.expect_err("missing home rejects");
        assert!(error.to_string().contains("missing_home"));
        assert!(lock(&extension.state).history_path.is_none());
    }

    #[tokio::test]
    async fn init_resolves_a_home_reference_into_the_runtime_config() {
        let mut document = rcode_core::ConfigDocument::new();
        document.insert(
            CONFIG_NAMESPACE.to_string(),
            serde_json::json!({ "cli": { "history_file": "~/state/cli-history" } }),
        );
        let scope = Scope::new_root(document);
        let extension = FrontendCliExtension::with_home(Some(std::path::PathBuf::from(
            "/home/user",
        )));
        extension.init(&scope).await.expect("home reference resolves");
        assert_eq!(
            lock(&extension.state).config.cli.history_file,
            Some(std::path::PathBuf::from("/home/user/state/cli-history"))
        );
    }

    #[tokio::test]
    async fn init_ignores_the_legacy_frontend_cli_namespace() {
        let mut document = rcode_core::ConfigDocument::new();
        document.insert(
            "frontend_cli".to_string(),
            serde_json::json!({ "prompt": "legacy> " }),
        );
        let scope = Scope::new_root(document);
        let extension = FrontendCliExtension::with_home(Some(std::path::PathBuf::from(
            "/home/user",
        )));

        extension.init(&scope).await.expect("legacy namespace is ignored");

        assert_eq!(lock(&extension.state).config.cli.prompt, crate::config::DEFAULT_PROMPT);
    }

    #[tokio::test]
    async fn init_resolves_the_default_local_state_directory() {
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        let extension = FrontendCliExtension::with_home(Some(std::path::PathBuf::from(
            "/home/user",
        )));
        extension.init(&scope).await.expect("default path resolves");
        assert_eq!(
            lock(&extension.state).config.cli.local_state_dir,
            std::path::PathBuf::from("/home/user/.rcode/local")
        );
        assert!(scope.config().raw_section(CONFIG_NAMESPACE).is_none());
    }

    #[tokio::test]
    async fn interrupt_approval_cleanup_matches_only_the_cancelled_session_and_turn() {
        use rcode_protocol::{
            AgentId, ShellApprovalBroker, ShellApprovalDecision, ShellOperation,
            ShellOperationKind,
        };
        let broker = ShellApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let operation = ShellOperation {
            kind: ShellOperationKind::External,
            target: "echo".into(),
            args: vec![],
            cwd: "/tmp".into(),
        };
        let session = SessionId::new("session");
        let turn = TurnId::new("turn");
        let target = broker.request(
            session.clone(),
            AgentId::new("child"),
            turn.clone(),
            "target".into(),
            &operation,
        );
        let other_turn = broker.request(
            session.clone(),
            AgentId::new("child"),
            TurnId::new("other-turn"),
            "other-turn".into(),
            &operation,
        );
        let other_session = broker.request(
            SessionId::new("other-session"),
            AgentId::new("child"),
            turn.clone(),
            "other-session".into(),
            &operation,
        );
        deny_approvals_for(&owner, &session, Some(&turn));
        assert_eq!(target.await, ShellApprovalDecision::Deny(None));
        let remaining = owner.snapshot();
        assert_eq!(remaining.len(), 2);
        assert!(remaining.iter().any(|request| request.call_id == "other-turn"));
        assert!(remaining.iter().any(|request| request.call_id == "other-session"));
        owner.close();
        assert_eq!(other_turn.await, ShellApprovalDecision::Deny(None));
        assert_eq!(other_session.await, ShellApprovalDecision::Deny(None));
    }
}