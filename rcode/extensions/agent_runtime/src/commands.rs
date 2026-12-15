//! Shared session and model management commands for frontends.
//!
//! Spec: AGT-API-09

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_command_contract::{
    close_command_spec, model_command_spec, new_command_spec, sessions_command_spec,
};
use rcode_protocol::{
    session_metadata_keys, topics, ActivityStatus, CommandContext, CommandInvocation, CommandKind,
    CommandOutput, CommandRegistry, CommandSpec, ModelFieldPatch, ModelSpec, OperationContext,
    OperationId, OperationResult, SessionController, SessionDeleteOutcome, SessionDeleteStatus,
    SessionId, SessionMeta, SessionModelPatch, SessionStore, SharedCommand,
    StoreModelPatchOutcome,
};
use serde_json::Map;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, OnceLock};

const MODEL_USAGE: &str =
    "usage: /model [<provider/model[:level]> [fallback1 ...] | fallbacks <spec1,spec2,...|clear> | reset]";
const CLOSE_USAGE: &str = "usage: /close [<id>] confirm";

pub(crate) fn register(registry: &CommandRegistry) -> CoreResult<()> {
    registry.register(Arc::new(NewCommand::new()))?;
    registry.register(Arc::new(SessionsCommand::new()))?;
    registry.register(Arc::new(CloseCommand::new()))?;
    registry.register(Arc::new(ModelCommand::new()))?;
    Ok(())
}


fn argument_value<'a>(invocation: &'a CommandInvocation, name: &str) -> Option<&'a str> {
    invocation
        .arguments
        .iter()
        .find(|argument| argument.name == name)
        .map(|argument| argument.value.as_str())
}

fn command_output(content: impl Into<String>, is_error: bool) -> CommandOutput {
    CommandOutput {
        content: content.into(),
        is_error,
        extra: Map::new(),
        presentation: None,
    }
}

struct CommandScopeCapture {
    operation_id: OperationId,
    scope_slot: Arc<OnceLock<Scope>>,
}

tokio::task_local! {
    static COMMAND_SCOPE_CAPTURE: CommandScopeCapture;
}

pub(crate) fn command_scope_slot(id: &OperationId) -> Option<Arc<OnceLock<Scope>>> {
    COMMAND_SCOPE_CAPTURE
        .try_with(|capture| {
            (&capture.operation_id == id).then(|| Arc::clone(&capture.scope_slot))
        })
        .ok()
        .flatten()
}

async fn with_command_scope<T>(
    operation_id: &OperationId,
    future: impl Future<Output = T>,
) -> (T, Arc<OnceLock<Scope>>) {
    let scope_slot = Arc::new(OnceLock::new());
    let result = COMMAND_SCOPE_CAPTURE
        .scope(
            CommandScopeCapture {
                operation_id: operation_id.clone(),
                scope_slot: Arc::clone(&scope_slot),
            },
            future,
        )
        .await;
    (result, scope_slot)
}

fn completion_scope(scope: &Scope, scope_slot: &OnceLock<Scope>) -> Scope {
    scope_slot.get().cloned().unwrap_or_else(|| scope.clone())
}
fn require_operation(operation: Option<OperationContext>) -> CoreResult<OperationContext> {
    operation.ok_or_else(|| CoreError::External {
        extension: "agent_runtime".to_string(),
        message: "action command requires an operation context".to_string(),
    })
}

fn error_activity_status(error: &CoreError) -> ActivityStatus {
    match error {
        CoreError::Cancelled => ActivityStatus::Cancelled,
        _ => ActivityStatus::Failed,
    }
}

async fn complete_action(
    scope: &Scope,
    operation: OperationContext,
    kind: &'static str,
    status: ActivityStatus,
    session_id: Option<SessionId>,
) {
    let Some(permit) = operation.take_completion() else {
        return;
    };
    let event = permit.into_event(kind.to_string(), status, session_id);
    if let Err(error) = scope
        .event_bus()
        .publish(
            &topics::ACTIVITY_COMPLETED,
            scope,
            crate::SOURCE,
            None,
            event,
        )
        .await
    {
        tracing::warn!(
            topic = topics::ACTIVITY_COMPLETED.name(),
            %error,
            "failed to publish agent runtime activity completion"
        );
    }
}

fn valid_session_id(id: &str) -> bool {
    !id.is_empty()
        && id != "."
        && id != ".."
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn model_patch(
    invocation: &CommandInvocation,
    session_id: &SessionId,
) -> Result<(SessionModelPatch, String), CommandOutput> {
    match invocation.arguments.first().map(|argument| argument.name.as_str()) {
        Some("action") => match argument_value(invocation, "action") {
            Some("reset") if invocation.arguments.len() == 1 => Ok((
                SessionModelPatch {
                    primary: ModelFieldPatch::Clear,
                    fallbacks: ModelFieldPatch::Clear,
                },
                format!(
                    "reset model overrides for session {}; inheriting global agent_runtime defaults",
                    session_id.0
                ),
            )),
            Some("fallbacks") if invocation.arguments.len() == 2 => {
                let Some(raw_fallbacks) = argument_value(invocation, "fallback_specs") else {
                    return Err(command_output(MODEL_USAGE, true));
                };
                if raw_fallbacks == "clear" {
                    Ok((
                        SessionModelPatch {
                            primary: ModelFieldPatch::Preserve,
                            fallbacks: ModelFieldPatch::Clear,
                        },
                        format!("cleared model fallbacks for session {}", session_id.0),
                    ))
                } else {
                    let fallback_specs = match ModelSpec::parse_list(raw_fallbacks) {
                        Ok(specs) => specs,
                        Err(error) => {
                            return Err(command_output(
                                format!("invalid model specification: {error}"),
                                true,
                            ));
                        }
                    };
                    Ok((
                        SessionModelPatch {
                            primary: ModelFieldPatch::Preserve,
                            fallbacks: ModelFieldPatch::Set(fallback_specs),
                        },
                        format!("updated model fallbacks for session {}", session_id.0),
                    ))
                }
            }
            _ => Err(command_output(MODEL_USAGE, true)),
        },
        Some("model") => {
            if invocation
                .arguments
                .iter()
                .skip(1)
                .any(|argument| argument.name != "fallback")
            {
                return Err(command_output(MODEL_USAGE, true));
            }
            let Some(primary_raw) = argument_value(invocation, "model") else {
                return Err(command_output(MODEL_USAGE, true));
            };
            let primary = match ModelSpec::parse(primary_raw) {
                Ok(spec) => spec,
                Err(error) => {
                    return Err(command_output(
                        format!("invalid model specification: {error}"),
                        true,
                    ));
                }
            };
            let mut fallback_specs = Vec::new();
            for argument in invocation
                .arguments
                .iter()
                .filter(|argument| argument.name == "fallback")
            {
                match ModelSpec::parse(&argument.value) {
                    Ok(spec) => fallback_specs.push(spec),
                    Err(error) => {
                        return Err(command_output(
                            format!("invalid model specification: {error}"),
                            true,
                        ));
                    }
                }
            }
            let fallbacks = if fallback_specs.is_empty() {
                ModelFieldPatch::Clear
            } else {
                ModelFieldPatch::Set(fallback_specs)
            };
            Ok((
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(primary),
                    fallbacks,
                },
                format!("updated model configuration for session {}", session_id.0),
            ))
        }
        _ => Err(command_output(MODEL_USAGE, true)),
    }
}

fn close_output(
    target: &SessionId,
    status: SessionDeleteStatus,
    was_live: bool,
) -> (CommandOutput, ActivityStatus) {
    match status {
        SessionDeleteStatus::Deleted => {
            let mut output = close_result(
                if was_live {
                    "session closed and deleted"
                } else {
                    "stored session deleted"
                },
                false,
                was_live,
                true,
            );
            output.extra.insert(
                "deleted_session_id".to_string(),
                target.0.clone().into(),
            );
            (output, ActivityStatus::Succeeded)
        }
        SessionDeleteStatus::NotFound => (
            close_result("unknown session", true, was_live, false),
            ActivityStatus::NoOp,
        ),
        SessionDeleteStatus::ClosedButNotDeleted => (
            close_result(
                if was_live {
                    "session closed, but session data could not be deleted"
                } else {
                    "session data could not be deleted"
                },
                true,
                was_live,
                false,
            ),
            ActivityStatus::Partial,
        ),
    }
}

fn invalid_session_id_output() -> CommandOutput {
    command_output("invalid session ID", true)
}

struct NewCommand {
    spec: CommandSpec,
}

impl NewCommand {
    fn new() -> Self {
        Self {
            spec: new_command_spec(),
        }
    }
}

#[async_trait]
impl SharedCommand for NewCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Action
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        _ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        let operation = require_operation(operation)?;
        let title = argument_value(invocation, "title").map(str::to_owned);
        let (create_result, scope_slot) =
            match scope.require_service::<dyn SessionController>() {
                Ok(controller) => {
                    with_command_scope(
                        operation.operation_id(),
                        controller.create_session(
                            operation.nested(),
                            title,
                            Vec::new(),
                            BTreeMap::new(),
                        ),
                    )
                    .await
                }
                Err(error) => (Err(error), Arc::new(OnceLock::new())),
            };
        let create_result: CoreResult<OperationResult<SessionMeta>> = create_result;
        let (result, status, session_id) = match create_result {
            Ok(created) => {
                let session_id = created.outcome.session_id;
                let mut output = command_output(format!("created session {}", session_id.0), false);
                output.extra.insert(
                    "created_session_id".to_string(),
                    session_id.0.clone().into(),
                );
                (Ok(output), ActivityStatus::Succeeded, Some(session_id))
            }
            Err(error) => {
                let status = error_activity_status(&error);
                (Err(error), status, None)
            }
        };
        let owner_scope = completion_scope(scope, &scope_slot);
        complete_action(&owner_scope, operation, "session.create", status, session_id).await;
        result
    }
}

struct SessionsCommand {
    spec: CommandSpec,
}

impl SessionsCommand {
    fn new() -> Self {
        Self {
            spec: sessions_command_spec(),
        }
    }
}

#[async_trait]
impl SharedCommand for SessionsCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Query
    }

    async fn execute(
        &self,
        scope: &Scope,
        _operation: Option<OperationContext>,
        ctx: &CommandContext,
        _invocation: &CommandInvocation,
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
            spec: close_command_spec(),
        }
    }
}

#[async_trait]
impl SharedCommand for CloseCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, invocation: &CommandInvocation) -> CommandKind {
        if invocation.arguments.is_empty() {
            CommandKind::Query
        } else {
            CommandKind::Action
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        if invocation.arguments.is_empty() {
            return Ok(command_output(
                "warning: closing a session deletes its data; use /close [<id>] confirm",
                false,
            ));
        }
        let operation = require_operation(operation)?;
        if argument_value(invocation, "confirm") != Some("confirm") {
            complete_action(
                scope,
                operation,
                "session.delete",
                ActivityStatus::Failed,
                argument_value(invocation, "session_id").map(SessionId::new),
            )
            .await;
            return Ok(command_output(CLOSE_USAGE, true));
        }
        let target = match argument_value(invocation, "session_id") {
            Some(id) => SessionId::new(id),
            None => match ctx.session_id.clone() {
                Some(id) => id,
                None => {
                    complete_action(
                        scope,
                        operation,
                        "session.delete",
                        ActivityStatus::Failed,
                        None,
                    )
                    .await;
                    return Ok(command_output(
                        "no session is focused; use /close confirm or /close <id> confirm",
                        true,
                    ));
                }
            },
        };
        if !valid_session_id(&target.0) {
            complete_action(
                scope,
                operation,
                "session.delete",
                ActivityStatus::Failed,
                Some(target),
            )
            .await;
            return Ok(invalid_session_id_output());
        }

        let (delete_result, scope_slot) = match scope.require_service::<dyn SessionController>() {
            Ok(controller) => {
                with_command_scope(
                    operation.operation_id(),
                    controller.delete_session_confirmed(operation.nested(), &target),
                )
                .await
            }
            Err(error) => (Err(error), Arc::new(OnceLock::new())),
        };
        let delete_result: CoreResult<OperationResult<SessionDeleteOutcome>> = delete_result;
        match delete_result {
            Ok(deleted) => {
                let (output, status) =
                    close_output(&target, deleted.outcome.status, deleted.outcome.was_live);
                let owner_scope = completion_scope(scope, &scope_slot);
                complete_action(
                    &owner_scope,
                    operation,
                    "session.delete",
                    status,
                    Some(target),
                )
                .await;
                Ok(output)
            }
            Err(error) => {
                let status = error_activity_status(&error);
                let owner_scope = completion_scope(scope, &scope_slot);
                complete_action(
                    &owner_scope,
                    operation,
                    "session.delete",
                    status,
                    Some(target),
                )
                .await;
                Ok(close_result(
                    "session data could not be deleted",
                    true,
                    false,
                    false,
                ))
            }
        }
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
            spec: model_command_spec(),
        }
    }
}
#[async_trait]
impl SharedCommand for ModelCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, invocation: &CommandInvocation) -> CommandKind {
        if invocation.arguments.is_empty() {
            CommandKind::Query
        } else {
            CommandKind::Action
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        if invocation.arguments.is_empty() {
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
            return Ok(command_output(model_info(&session), false));
        }

        let operation = require_operation(operation)?;
        let Some(session_id) = ctx.session_id.clone() else {
            complete_action(
                scope,
                operation,
                "session.update_model",
                ActivityStatus::Failed,
                None,
            )
            .await;
            return Ok(command_output("no session is focused", true));
        };
        let (patch, confirmation) = match model_patch(invocation, &session_id) {
            Ok(parsed) => parsed,
            Err(output) => {
                complete_action(
                    scope,
                    operation,
                    "session.update_model",
                    ActivityStatus::Failed,
                    Some(session_id),
                )
                .await;
                return Ok(output);
            }
        };
        let (patch_result, scope_slot) = match scope.require_service::<dyn SessionController>() {
            Ok(controller) => {
                with_command_scope(
                    operation.operation_id(),
                    controller.patch_session_model(operation.nested(), &session_id, patch),
                )
                .await
            }
            Err(error) => (Err(error), Arc::new(OnceLock::new())),
        };
        let patch_result: CoreResult<OperationResult<StoreModelPatchOutcome>> = patch_result;
        match patch_result {
            Ok(updated) => {
                let status = if updated.outcome.changed {
                    ActivityStatus::Succeeded
                } else {
                    ActivityStatus::NoOp
                };
                let owner_scope = completion_scope(scope, &scope_slot);
                complete_action(
                    &owner_scope,
                    operation,
                    "session.update_model",
                    status,
                    Some(session_id),
                )
                .await;
                Ok(command_output(confirmation, false))
            }
            Err(error) => {
                let status = error_activity_status(&error);
                let owner_scope = completion_scope(scope, &scope_slot);
                complete_action(
                    &owner_scope,
                    operation,
                    "session.update_model",
                    status,
                    Some(session_id),
                )
                .await;
                Err(error)
            }
        }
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
