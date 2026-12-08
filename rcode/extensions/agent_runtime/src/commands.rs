//! Shared session and model management commands for frontends.
//!
//! Spec: AGT-API-09

use crate::runtime::{CloseDeleteOutcome, RuntimeCore};
use async_trait::async_trait;
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    session_metadata_keys, CommandArgKind, CommandContext, CommandOutput, CommandRegistry,
    CommandSpec, ModelSpec, SessionController, SessionId, SessionMeta, SessionStore, SharedCommand,
};
use serde_json::Map;
use std::collections::BTreeMap;
use std::sync::Arc;

const MODEL_USAGE: &str =
    "usage: /model [<provider/model[:level]> [fallback1 ...] | fallbacks <spec1,spec2,...|clear> | reset]";
const CLOSE_USAGE: &str = "usage: /close confirm [id]";

pub(crate) fn register(registry: &CommandRegistry) -> CoreResult<()> {
    registry.register(Arc::new(NewCommand::new()))?;
    registry.register(Arc::new(SessionsCommand::new()))?;
    registry.register(Arc::new(CloseCommand::new()))?;
    registry.register(Arc::new(ModelCommand::new()))?;
    Ok(())
}

fn command_spec(
    name: &str,
    usage: &str,
    summary: &str,
    takes_argument: bool,
    arg_kind: CommandArgKind,
) -> CommandSpec {
    CommandSpec {
        name: name.to_string(),
        aliases: Vec::new(),
        usage: usage.to_string(),
        summary: summary.to_string(),
        takes_argument,
        arg_kind,
    }
}

fn command_output(content: impl Into<String>, is_error: bool) -> CommandOutput {
    CommandOutput {
        content: content.into(),
        is_error,
        extra: Map::new(),
    }
}

struct NewCommand {
    spec: CommandSpec,
}

impl NewCommand {
    fn new() -> Self {
        Self {
            spec: command_spec(
                "/new",
                "/new [title]",
                "create a new session",
                true,
                CommandArgKind::FreeText,
            ),
        }
    }
}

#[async_trait]
impl SharedCommand for NewCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn execute(
        &self,
        scope: &Scope,
        _ctx: &CommandContext,
        args: Option<&str>,
    ) -> CoreResult<CommandOutput> {
        let controller = scope.require_service::<dyn SessionController>()?;
        let meta = controller
            .create_session(args.map(str::to_owned), Vec::new(), BTreeMap::new())
            .await?;
        let session_id = meta.session_id.0;
        let mut output = command_output(format!("created session {session_id}"), false);
        output
            .extra
            .insert("created_session_id".to_string(), session_id.into());
        Ok(output)
    }
}

struct SessionsCommand {
    spec: CommandSpec,
}

impl SessionsCommand {
    fn new() -> Self {
        Self {
            spec: command_spec(
                "/sessions",
                "/sessions",
                "list active sessions",
                false,
                CommandArgKind::None,
            ),
        }
    }
}

#[async_trait]
impl SharedCommand for SessionsCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn execute(
        &self,
        scope: &Scope,
        ctx: &CommandContext,
        _args: Option<&str>,
    ) -> CoreResult<CommandOutput> {
        let controller = scope.require_service::<dyn SessionController>()?;
        let mut sessions = controller.list_active_sessions().await?;
        if let Some(store) = scope.service::<dyn SessionStore>() {
            if let Ok(stored) = store.list_sessions().await {
                for meta in stored {
                    if !sessions.iter().any(|existing| existing.session_id == meta.session_id) {
                        sessions.push(meta);
                    }
                }
                sessions.sort_by(|a, b| a.session_id.0.cmp(&b.session_id.0));
            }
        }
        if sessions.is_empty() {
            return Ok(command_output("no active sessions.", false));
        }
        let mut content = String::from("sessions:");
        for meta in sessions {
            content.push('\n');
            content.push(if ctx.session_id.as_ref() == Some(&meta.session_id) {
                '*'
            } else {
                ' '
            });
            content.push(' ');
            content.push_str(&meta.session_id.0);
            if let Some(title) = meta.title.as_deref().filter(|title| !title.is_empty()) {
                content.push_str(" (");
                content.push_str(title);
                content.push(')');
            }
        }
        Ok(command_output(content, false))
    }
}

struct CloseCommand {
    spec: CommandSpec,
}

impl CloseCommand {
    fn new() -> Self {
        Self {
            spec: command_spec(
                "/close",
                "/close confirm [id]",
                "close a session and delete its data",
                true,
                CommandArgKind::Custom,
            ),
        }
    }
}

#[async_trait]
impl SharedCommand for CloseCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn execute(
        &self,
        scope: &Scope,
        ctx: &CommandContext,
        args: Option<&str>,
    ) -> CoreResult<CommandOutput> {
        let Some(args) = args else {
            return Ok(command_output(
                "warning: closing a session deletes its data; use /close confirm [id]",
                false,
            ));
        };
        let mut parts = args.split_whitespace();
        if parts.next() != Some("confirm") {
            return Ok(command_output(CLOSE_USAGE, true));
        }
        let explicit = parts.next();
        if parts.next().is_some() {
            return Ok(command_output(CLOSE_USAGE, true));
        }
        let target = match explicit {
            Some(id) => SessionId::new(id),
            None => match ctx.session_id.clone() {
                Some(id) => id,
                None => return Ok(command_output("no session is focused; use /close confirm [id]", true)),
            },
        };
        let id = &target.0;
        if id.is_empty()
            || id == "."
            || id == ".."
            || !id.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Ok(command_output("invalid session ID", true));
        }

        let Some(runtime) = scope.service::<RuntimeCore>() else {
            return Ok(command_output("session deletion is unavailable", true));
        };
        let output = match runtime.close_and_delete(&target).await {
            CloseDeleteOutcome::Deleted { live_closed } => close_result(
                if live_closed {
                    "session closed and deleted"
                } else {
                    "stored session deleted"
                },
                false,
                live_closed,
                true,
            ),
            CloseDeleteOutcome::Unknown => command_output("unknown session", true),
            CloseDeleteOutcome::InProgress => command_output("session deletion is already in progress", true),
            CloseDeleteOutcome::Unavailable => command_output("session deletion is unavailable", true),
            CloseDeleteOutcome::LookupFailed => command_output("could not inspect session storage", true),
            CloseDeleteOutcome::CloseFailed { live_closed } => close_result(
                if live_closed {
                    "session closed, but its work did not settle; session data was not deleted"
                } else {
                    "session could not be closed; session data was not deleted"
                },
                true,
                live_closed,
                false,
            ),
            CloseDeleteOutcome::DeleteFailed { live_closed } => close_result(
                if live_closed {
                    "session closed, but session data could not be deleted"
                } else {
                    "session data could not be deleted"
                },
                true,
                live_closed,
                false,
            ),
        };
        Ok(output)
    }
}

fn close_result(content: &str, is_error: bool, live_closed: bool, deleted: bool) -> CommandOutput {
    let mut output = command_output(content, is_error);
    output.extra.insert("session_closed".to_string(), live_closed.into());
    output.extra.insert("session_deleted".to_string(), deleted.into());
    output
}

struct ModelCommand {
    spec: CommandSpec,
}

impl ModelCommand {
    fn new() -> Self {
        Self {
            spec: command_spec(
                "/model",
                "/model [<provider/model[:level]> [fallback1 ...] | fallbacks <spec1,spec2,...|clear> | reset]",
                "inspect or update session model overrides",
                true,
                CommandArgKind::FreeText,
            ),
        }
    }
}

#[async_trait]
impl SharedCommand for ModelCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn execute(
        &self,
        scope: &Scope,
        ctx: &CommandContext,
        args: Option<&str>,
    ) -> CoreResult<CommandOutput> {
        let Some(session_id) = ctx.session_id.as_ref() else {
            return Ok(command_output("no session is focused", true));
        };
        let controller = scope.require_service::<dyn SessionController>()?;
        let sessions = controller.list_active_sessions().await?;
        let Some(session) = sessions
            .into_iter()
            .find(|session| &session.session_id == session_id)
        else {
            return Ok(command_output(
                format!("session {} is not active", session_id.0),
                true,
            ));
        };

        let mut parts = args.unwrap_or_default().split_whitespace();
        let Some(first) = parts.next() else {
            return Ok(command_output(model_info(&session), false));
        };

        let session_id = session.session_id;
        let mut metadata = session.metadata;
        let confirmation = match first {
            "reset" => {
                if parts.next().is_some() {
                    return Ok(command_output(MODEL_USAGE, true));
                }
                metadata.remove(session_metadata_keys::MODEL);
                metadata.remove(session_metadata_keys::MODEL_FALLBACKS);
                format!(
                    "reset model overrides for session {}; inheriting global agent_runtime defaults",
                    session_id.0
                )
            }
            "fallbacks" => {
                let Some(raw_fallbacks) = parts.next() else {
                    return Ok(command_output(MODEL_USAGE, true));
                };
                if parts.next().is_some() {
                    return Ok(command_output(MODEL_USAGE, true));
                }
                if raw_fallbacks == "clear" {
                    metadata.remove(session_metadata_keys::MODEL_FALLBACKS);
                    format!("cleared model fallbacks for session {}", session_id.0)
                } else {
                    let fallback_specs = match ModelSpec::parse_list(raw_fallbacks) {
                        Ok(specs) => specs,
                        Err(error) => {
                            return Ok(command_output(
                                format!("invalid model specification: {error}"),
                                true,
                            ));
                        }
                    };
                    metadata.insert(
                        session_metadata_keys::MODEL_FALLBACKS.to_string(),
                        ModelSpec::format_list(&fallback_specs),
                    );
                    format!("updated model fallbacks for session {}", session_id.0)
                }
            }
            primary_raw => {
                let primary = match ModelSpec::parse(primary_raw) {
                    Ok(spec) => spec,
                    Err(error) => {
                        return Ok(command_output(
                            format!("invalid model specification: {error}"),
                            true,
                        ));
                    }
                };
                let mut fallback_specs = Vec::new();
                for raw_fallback in parts {
                    match ModelSpec::parse(raw_fallback) {
                        Ok(spec) => fallback_specs.push(spec),
                        Err(error) => {
                            return Ok(command_output(
                                format!("invalid model specification: {error}"),
                                true,
                            ));
                        }
                    }
                }
                metadata.insert(session_metadata_keys::MODEL.to_string(), primary.to_string());
                if fallback_specs.is_empty() {
                    metadata.remove(session_metadata_keys::MODEL_FALLBACKS);
                } else {
                    metadata.insert(
                        session_metadata_keys::MODEL_FALLBACKS.to_string(),
                        ModelSpec::format_list(&fallback_specs),
                    );
                }
                format!("updated model configuration for session {}", session_id.0)
            }
        };

        controller
            .update_session_metadata(&session_id, metadata)
            .await?;
        Ok(command_output(confirmation, false))
    }
}

fn model_info(session: &SessionMeta) -> String {
    let model = session.metadata.get(session_metadata_keys::MODEL);
    let fallbacks = session.metadata.get(session_metadata_keys::MODEL_FALLBACKS);
    match (model, fallbacks) {
        (None, None) => format!(
            "session {} inherits global agent_runtime defaults\n{MODEL_USAGE}",
            session.session_id.0
        ),
        (model, fallbacks) => format!(
            "session {} model override: {}\nsession {} model_fallbacks override: {}\n{MODEL_USAGE}",
            session.session_id.0,
            model.map_or("inherited from global agent_runtime defaults", String::as_str),
            session.session_id.0,
            fallbacks.map_or("inherited from global agent_runtime defaults", String::as_str),
        ),
    }
}
