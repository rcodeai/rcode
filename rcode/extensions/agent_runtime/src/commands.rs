//! Shared session and model management commands for frontends.
//!
//! Spec: AGT-API-09

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_command_contract::{
    model_catalog_output, model_command_spec, new_command_spec, new_session_arguments,
};
use rcode_protocol::{
    session_metadata_keys, ActivityStatus, CommandContext, CommandFeedback, CommandInvocation,
    CommandKind, CommandOutput, CommandRegistry, CommandSpec, ModelFieldPatch, ModelSpec,
    OperationContext, OperationId, OperationResult, ProviderRegistry, SessionController, SessionId,
    SessionMeta, SessionModelPatch, SharedCommand, StoreModelPatchOutcome,
};
use serde_json::Map;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, OnceLock};

const MODEL_USAGE: &str =
    "usage: /model [<provider/model:level> [fallback1 ...] | fallbacks <spec1,spec2,...|clear> | reset]";

pub(crate) fn register(registry: &CommandRegistry) -> CoreResult<()> {
    registry.register(Arc::new(NewCommand::new()))?;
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
    request_scope: &Scope,
    activity_scope: &Scope,
    operation: OperationContext,
    action: crate::runtime::SessionOperationAction,
    status: ActivityStatus,
    activity_session_id: Option<SessionId>,
    summary_session_id: Option<SessionId>,
) {
    let runtime = request_scope
        .service::<crate::runtime::RuntimeServiceBinding>()
        .and_then(|service| service.upgrade_for_roles().ok());
    let root_scope = runtime.as_ref().map(|runtime| &runtime.root);
    crate::runtime::complete_session_operation(
        root_scope,
        activity_scope,
        operation,
        action,
        status,
        activity_session_id,
        summary_session_id,
    )
    .await;
}

fn command_root_scope(scope: &Scope) -> Option<Scope> {
    scope
        .service::<crate::runtime::RuntimeServiceBinding>()
        .and_then(|service| service.upgrade_for_roles().ok())
        .map(|runtime| runtime.root.clone())
        .or_else(|| (scope.parent_id().is_none()).then(|| scope.clone()))
}

// Spec: AGT-API-09, PROTO-API-05, PROTO-API-12
async fn complete_model_catalog_refresh(
    activity_scope: &Scope,
    root_scope: Option<&Scope>,
    operation: OperationContext,
    status: ActivityStatus,
    content: String,
) {
    let Some(permit) = operation.take_completion() else {
        return;
    };
    let (message, activity) = permit.into_message_and_event(
        rcode_protocol::operation_message_kinds::MODEL_CATALOG_REFRESH.to_string(),
        status,
        None,
        rcode_protocol::operation_message_kinds::MODEL_CATALOG_REFRESH,
        content,
    );
    let owner_scope = root_scope.unwrap_or(activity_scope);
    if let Err(error) = message.publish(owner_scope).await {
        tracing::warn!(
            topic = rcode_protocol::topics::OPERATION_MESSAGE.name(),
            %error,
            "failed to publish agent runtime model catalog refresh message"
        );
    }
    if let Err(error) = owner_scope
        .event_bus()
        .publish(
            &rcode_protocol::topics::ACTIVITY_COMPLETED,
            owner_scope,
            crate::SOURCE,
            None,
            activity,
        )
        .await
    {
        tracing::warn!(
            topic = rcode_protocol::topics::ACTIVITY_COMPLETED.name(),
            %error,
            "failed to publish agent runtime model catalog activity completion"
        );
    }
}

fn model_catalog_refresh_error(error: &CoreError) -> (ActivityStatus, &'static str) {
    match error {
        CoreError::Cancelled => (
            ActivityStatus::Cancelled,
            "Model catalog refresh cancelled.",
        ),
        _ => (ActivityStatus::Failed, "Model catalog refresh failed."),
    }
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
    fn feedback(&self) -> CommandFeedback {
        CommandFeedback::OperationMessage
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        _ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        let operation = require_operation(operation)?;
        let (title, directory) = new_session_arguments(invocation);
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
                            directory,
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
        let summary_session_id = session_id.clone();
        complete_action(
            scope,
            &owner_scope,
            operation,
            crate::runtime::SessionOperationAction::Create,
            status,
            session_id,
            summary_session_id,
        )
        .await;
        result
    }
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
        if invocation.arguments.is_empty()
            || argument_value(invocation, "action") == Some("ls")
        {
            CommandKind::Query
        } else {
            CommandKind::Action
        }
    }
    fn feedback(&self) -> CommandFeedback {
        CommandFeedback::OperationMessage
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

        if argument_value(invocation, "action") == Some("ls") {
            let Some(root_scope) = command_root_scope(scope) else {
                return Ok(command_output("model catalog is unavailable", true));
            };
            let Some(providers) = root_scope.service::<ProviderRegistry>() else {
                return Ok(command_output("model catalog is unavailable", true));
            };
            return Ok(model_catalog_output(
                &providers.model_catalog_snapshot(),
                argument_value(invocation, "provider"),
                argument_value(invocation, "all") == Some("--all"),
            ));
        }

        let operation = require_operation(operation)?;
        if argument_value(invocation, "action") == Some("refresh") {
            let root_scope = command_root_scope(scope);
            let refresh_result = match root_scope
                .as_ref()
                .and_then(|root_scope| root_scope.service::<ProviderRegistry>())
            {
                Some(providers) => {
                    providers
                        .refresh_model_catalog(scope, argument_value(invocation, "provider"))
                        .await
                }
                None => Err(CoreError::ServiceMissing(
                    "rcode_protocol::ProviderRegistry",
                )),
            };
            return match refresh_result {
                Ok(snapshot) => {
                    let (status, summary) = snapshot.refresh_summary();
                    complete_model_catalog_refresh(
                        scope,
                        root_scope.as_ref(),
                        operation,
                        status,
                        summary.clone(),
                    )
                    .await;
                    Ok(command_output(
                        summary,
                        matches!(
                            status,
                            ActivityStatus::Failed
                                | ActivityStatus::Partial
                                | ActivityStatus::Cancelled
                        ),
                    ))
                }
                Err(error) => {
                    let (status, summary) = model_catalog_refresh_error(&error);
                    complete_model_catalog_refresh(
                        scope,
                        root_scope.as_ref(),
                        operation,
                        status,
                        summary.to_string(),
                    )
                    .await;
                    Err(error)
                }
            };
        }

        let Some(session_id) = ctx.session_id.clone() else {
            complete_action(
                scope,
                scope,
                operation,
                crate::runtime::SessionOperationAction::UpdateModel,
                ActivityStatus::Failed,
                None,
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
                    scope,
                    operation,
                    crate::runtime::SessionOperationAction::UpdateModel,
                    ActivityStatus::Failed,
                    Some(session_id),
                    None,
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
                let summary_session_id = Some(updated.outcome.meta.session_id.clone());
                complete_action(
                    scope,
                    &owner_scope,
                    operation,
                    crate::runtime::SessionOperationAction::UpdateModel,
                    status,
                    Some(session_id),
                    summary_session_id,
                )
                .await;
                Ok(command_output(confirmation, false))
            }
            Err(error) => {
                let status = error_activity_status(&error);
                let owner_scope = completion_scope(scope, &scope_slot);
                complete_action(
                    scope,
                    &owner_scope,
                    operation,
                    crate::runtime::SessionOperationAction::UpdateModel,
                    status,
                    Some(session_id),
                    None,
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
