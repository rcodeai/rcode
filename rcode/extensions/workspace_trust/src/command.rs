//! Ordinary root `SharedCommand` `/trust` and contextual permission completion (`WTR-API-01`).
//!
//! Sole admission boundary is ordinary trusted ingress (local CLI slash execution and daemon
//! `command.execute`), exactly like `/mcp`. WTR adds no auth hook, ingress token, model bridge,
//! custom permit, or extra `operation.message` / display broadcast (`WTR-DEC-03`, `WTR-EXC-02`).

use crate::store::TrustStore;
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, topics, ActivityStatus, CommandArgCardinality, CommandArgKind, CommandArgSpec,
    CommandAlternative, CommandCandidateSource, CommandContext, CommandFeedback, CommandGrammar,
    CommandInputSource, CommandInvocation, CommandKind, CommandOutput, CommandSpec, CommandTerminal,
    OperationContext, Presentation, SessionController, SessionId, SessionMeta, SharedCommand,
};
use rcode_workspace_trust_contract::{expand_permission_pattern, WorkspaceTrustSnapshot};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

pub(crate) const COMMAND_NAME: &str = "/trust";
pub(crate) const PERMISSION_CONTEXT_KEY: &str = "workspace_trust.permissions";
const ACTIVITY_KIND: &str = "workspace_trust.manage";
const EVENT_SOURCE: &str = "workspace_trust";

#[derive(Default)]
pub(crate) struct TrustFence {
    pub ingress_stopped: AtomicBool,
    pub drained: AtomicBool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MutationAction {
    Grant,
    Revoke,
}

pub(crate) struct TrustCommand {
    spec: CommandSpec,
    store: Arc<TrustStore>,
    root: Scope,
    master_enabled: Arc<dyn Fn() -> bool + Send + Sync>,
    captured_cwd: Option<PathBuf>,
    pub(crate) fence: Arc<TrustFence>,
}

impl TrustCommand {
    pub(crate) fn new(
        store: Arc<TrustStore>,
        root: Scope,
        master_enabled: Arc<dyn Fn() -> bool + Send + Sync>,
        captured_cwd: Option<PathBuf>,
        fence: Arc<TrustFence>,
    ) -> Self {
        Self {
            spec: trust_spec(),
            store,
            root,
            master_enabled,
            captured_cwd,
            fence,
        }
    }

    async fn execute_query(
        &self,
        scope: &Scope,
        ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        if self.fence.drained.load(Ordering::Acquire) {
            return Err(CoreError::Cancelled);
        }
        match argument(invocation, "action") {
            None => {
                let directory = match resolve_target_directory(
                    scope,
                    ctx.session_id.as_ref(),
                    None,
                    self.captured_cwd.as_deref(),
                )
                .await
                {
                    Ok(directory) => directory,
                    Err(reason) => {
                        return Ok(popup_lines(
                            &["Workspace trust unavailable".to_string(), reason],
                            true,
                        ));
                    }
                };
                match self.store.describe(&directory).await {
                    Ok(row) => {
                        let summary = WorkspaceTrustSnapshot {
                            generation: 0,
                            permission_version: row.permission_version,
                            permissions: row.permissions.clone(),
                            revocation_generations: Default::default(),
                            revocations_known: false,
                        }
                        .summary();
                        let ids = join_ids(&row.permissions);
                        let lines = vec![
                            "Workspace trust".to_string(),
                            format!("Path: {}", row.path),
                            format!("Permission version: {}", row.permission_version),
                            format!("Summary: {summary}"),
                            format!("Permissions: {ids}"),
                            format!("Diagnostics: record status {}", row.status),
                        ];
                        Ok(popup_lines(&lines, false))
                    }
                    Err(error) => Ok(popup_lines(
                        &[
                            "Workspace trust unavailable".to_string(),
                            format!("Could not read workspace trust state: {error}"),
                        ],
                        true,
                    )),
                }
            }
            Some("list") => match self.store.list_records().await {
                Ok(mut rows) => {
                    rows.sort_by(|left, right| left.path.cmp(&right.path));
                    let mut lines = Vec::with_capacity(rows.len() + 1);
                    lines.push("Workspace trust records".to_string());
                    if rows.is_empty() {
                        lines.push("No workspace trust records.".to_string());
                    }
                    for row in rows {
                        lines.push(format!(
                            "{} | version {} | {} | {}",
                            row.path, row.permission_version, row.status, row.summary
                        ));
                    }
                    Ok(popup_lines(&lines, false))
                }
                Err(error) => Ok(popup_lines(
                    &[
                        "Workspace trust list unavailable".to_string(),
                        format!("Could not list workspace trust records: {error}"),
                    ],
                    true,
                )),
            },
            _ => Ok(popup_lines(
                &["Unsupported /trust invocation.".to_string()],
                true,
            )),
        }
    }

    async fn execute_action(
        &self,
        scope: &Scope,
        ctx: &CommandContext,
        action: MutationAction,
        invocation: &CommandInvocation,
    ) -> ActionExecution {
        if self.fence.drained.load(Ordering::Acquire) {
            return ActionExecution::cancelled();
        }
        let verb = match action {
            MutationAction::Grant => "grant",
            MutationAction::Revoke => "revoke",
        };
        if self.fence.ingress_stopped.load(Ordering::Acquire) {
            return ActionExecution::failure(message_receipt(
                "Workspace trust change is not confirmed: ingress is stopping. No write performed.",
                true,
            ));
        }

        let pattern = argument(invocation, "permission").unwrap_or("");
        let ids: BTreeSet<String> = match expand_permission_pattern(pattern) {
            Ok(ids) => ids,
            Err(_) => {
                return ActionExecution::failure(message_receipt(
                    "Invalid permission pattern; use current permission IDs or supported wildcards. No write performed.",
                    true,
                ));
            }
        };

        if action == MutationAction::Grant && !(self.master_enabled)() {
            return ActionExecution::failure(message_receipt(
                "Workspace trust is disabled by workspace_trust.enabled; grant is blocked and no write was performed.",
                true,
            ));
        }

        let directory = match resolve_target_directory(
            scope,
            ctx.session_id.as_ref(),
            argument(invocation, "directory"),
            self.captured_cwd.as_deref(),
        )
        .await
        {
            Ok(directory) => directory,
            Err(reason) => {
                return ActionExecution::failure(message_receipt(
                    &format!("Cannot resolve target directory for {verb}: {reason}. No write performed."),
                    true,
                ));
            }
        };

        let result = match action {
            MutationAction::Grant => self.store.grant(&directory, &ids).await,
            MutationAction::Revoke => self.store.revoke(&directory, &ids).await,
        };
        match result {
            Ok(outcome) => {
                let is_error = outcome.is_error || outcome.durability_failed;
                let status = if is_error {
                    ActivityStatus::Failed
                } else if outcome.changed {
                    ActivityStatus::Succeeded
                } else {
                    ActivityStatus::NoOp
                };
                let summary = outcome.snapshot.summary();
                let mut text = if !is_error && !outcome.changed {
                    format!("Workspace trust {verb} on {}: no effective change; grants: {summary}.", directory.display())
                } else if is_error {
                    format!("Workspace trust {verb} on {} was not fully confirmed; current effective grants: {summary}.", directory.display())
                } else {
                    format!("Workspace trust {verb} on {} succeeded; effective grants: {summary}.", directory.display())
                };
                if let Some(warning) = outcome.warning.as_deref() {
                    text.push_str(" Warning: ");
                    text.push_str(warning);
                }
                ActionExecution {
                    status,
                    result: Ok(message_receipt(&text, is_error)),
                }
            }
            Err(CoreError::Cancelled) => ActionExecution::cancelled(),
            Err(error) => ActionExecution::failure(message_receipt(
                &format!("Workspace trust {verb} failed and was not confirmed: {error}"),
                true,
            )),
        }
    }

    fn activity_scope<'a>(&'a self, scope: &'a Scope, session_id: Option<&SessionId>) -> &'a Scope {
        if let Some(id) = session_id {
            if let Ok(Some(meta)) = scope.get_local::<SessionMeta>(&keys::SESSION_META) {
                if &meta.session_id == id {
                    return scope;
                }
            }
        }
        &self.root
    }
}

struct ActionExecution {
    status: ActivityStatus,
    result: CoreResult<CommandOutput>,
}

impl ActionExecution {
    fn failure(output: CommandOutput) -> Self {
        Self { status: ActivityStatus::Failed, result: Ok(output) }
    }

    fn cancelled() -> Self {
        Self { status: ActivityStatus::Cancelled, result: Err(CoreError::Cancelled) }
    }
}

#[async_trait]
impl SharedCommand for TrustCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, invocation: &CommandInvocation) -> CommandKind {
        match argument(invocation, "action") {
            Some("grant" | "revoke") => CommandKind::Action,
            _ => CommandKind::Query,
        }
    }

    fn completion_sources(&self, _scope: &Scope) -> Vec<CommandInputSource> {
        Vec::new()
    }

    fn feedback(&self) -> CommandFeedback {
        CommandFeedback::Direct
    }

    fn terminal(&self, _invocation: &CommandInvocation) -> CommandTerminal {
        CommandTerminal::None
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        if self.kind(invocation) == CommandKind::Query {
            return self.execute_query(scope, ctx, invocation).await;
        }
        let action = match argument(invocation, "action") {
            Some("grant") => MutationAction::Grant,
            _ => MutationAction::Revoke,
        };
        let session_id = ctx.session_id.clone();
        let outcome = self.execute_action(scope, ctx, action, invocation).await;
        if let Some(operation) = operation {
            if let Some(permit) = operation.take_completion() {
                let event = permit.into_event(
                    ACTIVITY_KIND.to_string(),
                    outcome.status,
                    session_id.clone(),
                );
                let target = self.activity_scope(scope, session_id.as_ref());
                let _ = target
                    .event_bus()
                    .publish(&topics::ACTIVITY_COMPLETED, target, EVENT_SOURCE, None, event)
                    .await;
            }
        }
        outcome.result
    }
}

pub(crate) fn trust_spec() -> CommandSpec {
    CommandSpec {
        name: COMMAND_NAME.to_string(),
        aliases: Vec::new(),
        summary: "view, grant, or revoke workspace trust permissions".to_string(),
        grammar: CommandGrammar {
            alternatives: vec![
                CommandAlternative {
                    arguments: Vec::new(),
                    options: Vec::new(),
                    input_policy: None,
                },
                CommandAlternative {
                    arguments: vec![literal_arg("action", "list", "list all workspace trust records")],
                    options: Vec::new(),
                    input_policy: None,
                },
                CommandAlternative {
                    arguments: vec![
                        literal_arg("action", "grant", "grant workspace trust permissions"),
                        permission_arg(),
                        directory_arg(),
                    ],
                    options: Vec::new(),
                    input_policy: None,
                },
                CommandAlternative {
                    arguments: vec![
                        literal_arg("action", "revoke", "revoke workspace trust permissions"),
                        permission_arg(),
                        directory_arg(),
                    ],
                    options: Vec::new(),
                    input_policy: None,
                },
            ],
        },
        input_policy: Default::default(),
    }
}

fn literal_arg(name: &str, value: &str, description: &str) -> CommandArgSpec {
    CommandArgSpec {
        name: name.to_string(),
        syntax_label: None,
        kind: CommandArgKind::Literal { value: value.to_string(), description: description.to_string() },
        cardinality: CommandArgCardinality::Required,
        candidate_source: None,
        raw_syntax: None,
    }
}

fn permission_arg() -> CommandArgSpec {
    CommandArgSpec {
        name: "permission".to_string(),
        syntax_label: None,
        kind: CommandArgKind::Token,
        cardinality: CommandArgCardinality::Required,
        candidate_source: Some(CommandCandidateSource::Context {
            key: PERMISSION_CONTEXT_KEY.to_string(),
        }),
        raw_syntax: None,
    }
}

fn directory_arg() -> CommandArgSpec {
    CommandArgSpec {
        name: "directory".to_string(),
        syntax_label: None,
        kind: CommandArgKind::Token,
        cardinality: CommandArgCardinality::Optional,
        candidate_source: None,
        raw_syntax: None,
    }
}

fn argument<'a>(invocation: &'a CommandInvocation, name: &str) -> Option<&'a str> {
    invocation.arguments.iter().find(|arg| arg.name == name).map(|arg| arg.value.as_str())
}

async fn resolve_target_directory(
    scope: &Scope,
    session_id: Option<&SessionId>,
    raw_directory: Option<&str>,
    captured_cwd: Option<&Path>,
) -> Result<PathBuf, String> {
    match raw_directory {
        None => {
            let Some(id) = session_id else {
                return Err("no focused session supplies a default directory".to_string());
            };
            let controller = scope
                .service::<dyn SessionController>()
                .ok_or_else(|| "SessionController is unavailable".to_string())?;
            // Lease-free live metadata only; never attach_session and never cwd fallback.
            let active = controller
                .list_active_sessions()
                .await
                .map_err(|_| "live session listing failed".to_string())?;
            let meta = active
                .into_iter()
                .find(|meta| &meta.session_id == id)
                .ok_or_else(|| "target session is not live in this process".to_string())?;
            let directory = meta
                .directory
                .ok_or_else(|| "target live session has no directory".to_string())?;
            canonical_existing_dir(directory).await
        }
        Some(raw) => {
            if raw.is_empty() {
                return Err("directory argument is empty".to_string());
            }
            #[cfg(windows)]
            const HOME_VAR: &str = "USERPROFILE";
            #[cfg(not(windows))]
            const HOME_VAR: &str = "HOME";
            let home = std::env::var_os(HOME_VAR)
                .filter(|value| !value.is_empty())
                .map(PathBuf::from);
            let path = rcode_protocol::expand_tilde_str(raw, home.as_deref())
                .map_err(|error| error.to_string())?;
            let candidate = if path.is_absolute() {
                path
            } else {
                let base = live_session_cwd(scope, session_id)
                    .await
                    .or_else(|| captured_cwd.map(Path::to_path_buf))
                    .ok_or_else(|| {
                        "relative directory has neither a live session cwd nor a captured base cwd"
                            .to_string()
                    })?;
                base.join(path)
            };
            canonical_existing_dir(candidate).await
        }
    }
}

async fn live_session_cwd(scope: &Scope, session_id: Option<&SessionId>) -> Option<PathBuf> {
    let id = session_id?;
    let controller = scope.service::<dyn SessionController>()?;
    let active = controller.list_active_sessions().await.ok()?;
    active.into_iter().find(|meta| &meta.session_id == id).and_then(|meta| meta.directory)
}

async fn canonical_existing_dir(path: PathBuf) -> Result<PathBuf, String> {
    tokio::task::spawn_blocking(move || {
        let canonical = TrustStore::canonicalize_dir(&path)
            .map_err(|_| "directory must exist and have a valid UTF-8 canonical path".to_string())?;
        if !canonical.is_dir() {
            return Err("path is not a directory".to_string());
        }
        Ok(canonical)
    })
    .await
    .map_err(|_| "directory canonicalization task failed".to_string())?
}

fn join_ids(ids: &BTreeSet<String>) -> String {
    if ids.is_empty() {
        "none".to_string()
    } else {
        ids.iter().cloned().collect::<Vec<_>>().join(", ")
    }
}

fn message_receipt(text: &str, is_error: bool) -> CommandOutput {
    let mut presentation = Presentation::message(String::new());
    presentation.push_literal(text);
    CommandOutput::presented(presentation, is_error)
}

fn popup_lines(lines: &[String], is_error: bool) -> CommandOutput {
    let mut presentation = Presentation::popup(String::new());
    for (index, line) in lines.iter().enumerate() {
        if index > 0 {
            presentation.template.push_str("\n");
        }
        presentation.push_literal(line);
    }
    CommandOutput::presented(presentation, is_error)
}
