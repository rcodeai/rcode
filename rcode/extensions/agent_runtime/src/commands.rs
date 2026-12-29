//! Shared session and model management commands for frontends.
//!
//! Spec: AGT-API-09

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_command_contract::{
    inject_command_spec, model_catalog_output, model_command_spec, new_command_spec,
    new_session_arguments,
};
use rcode_protocol::{
    session_metadata_keys, ActivityStatus, AgentId, CommandContext, CommandFeedback,
    CommandInvocation, CommandKind, CommandOutput, CommandRegistry, CommandSpec, InjectionRequest,
    InjectionRole, InjectionTarget, ModelFieldPatch, ModelSpec, OperationContext, OperationId,
    OperationResult, PendingInjection, ProviderRegistry, SessionController, SessionId, SessionMeta,
    SessionModelPatch, SharedCommand, StoreModelPatchOutcome,
};
use serde_json::Map;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, OnceLock};

pub(crate) fn register(registry: &CommandRegistry) -> CoreResult<()> {
    registry.register(Arc::new(NewCommand::new()))?;
    registry.register(Arc::new(ModelCommand::new()))?;
    registry.register(Arc::new(InjectCommand::new()))?;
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
    failure_reason: Option<String>,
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
        failure_reason.as_deref(),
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
            error = %error.diagnostic(),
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
            error = %error.diagnostic(),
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
    spec: &CommandSpec,
    invocation: &CommandInvocation,
    session_id: &SessionId,
    session: &SessionMeta,
) -> Result<(SessionModelPatch, String), CommandOutput> {
    match invocation.arguments.first().map(|argument| argument.name.as_str()) {
        Some("action") => match argument_value(invocation, "action") {
            Some("reset") if invocation.arguments.len() == 1 => Ok((
                SessionModelPatch {
                    primary: ModelFieldPatch::Clear,
                    fallbacks: ModelFieldPatch::Clear,
                },
                format!(
                    "reset model overrides for session {}; copied current defaults",
                    session_id.0
                ),
            )),
            Some("fallbacks") if invocation.arguments.len() == 2 => {
                let Some(raw_fallbacks) = argument_value(invocation, "fallback_specs") else {
                    return Err(command_output(spec.usage(), true));
                };
                match raw_fallbacks {
                    "clear" => Ok((
                        SessionModelPatch {
                            primary: ModelFieldPatch::Preserve,
                            fallbacks: ModelFieldPatch::Set(Vec::new()),
                        },
                        format!("cleared model fallbacks for session {}", session_id.0),
                    )),
                    "reset" => Ok((
                        SessionModelPatch {
                            primary: ModelFieldPatch::Preserve,
                            fallbacks: ModelFieldPatch::Clear,
                        },
                        format!(
                            "reset model fallbacks for session {}; copied current defaults",
                            session_id.0
                        ),
                    )),
                    _ => {
                        let fallback_specs = match resolve_model_list(session, raw_fallbacks) {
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
                                fallbacks: if raw_fallbacks.split(',').any(|item| item.starts_with('@')) {
                                    ModelFieldPatch::SetResolved(fallback_specs)
                                } else {
                                    ModelFieldPatch::Set(fallback_specs)
                                },
                            },
                            format!("updated model fallbacks for session {}", session_id.0),
                        ))
                    }
                }
            }
            _ => Err(command_output(spec.usage(), true)),
        },
        Some("model") => {
            if invocation
                .arguments
                .iter()
                .skip(1)
                .any(|argument| argument.name != "fallback")
            {
                return Err(command_output(spec.usage(), true));
            }
            let Some(primary_raw) = argument_value(invocation, "model") else {
                return Err(command_output(spec.usage(), true));
            };
            let mut primary_models = match resolve_model_selection(session, primary_raw) {
                Ok(specs) => specs,
                Err(error) => {
                    return Err(command_output(
                        format!("invalid model specification: {error}"),
                        true,
                    ));
                }
            };
            let primary = primary_models.remove(0);
            let mut fallback_specs = primary_models;
            for argument in invocation
                .arguments
                .iter()
                .filter(|argument| argument.name == "fallback")
            {
                match resolve_model_selection(session, &argument.value) {
                    Ok(specs) => fallback_specs.extend(specs),
                    Err(error) => {
                        return Err(command_output(
                            format!("invalid model specification: {error}"),
                            true,
                        ));
                    }
                }
            }
            if primary_raw.starts_with('@') || invocation.arguments.iter().any(|argument| {
                argument.name == "fallback" && argument.value.starts_with('@')
            }) {
                dedupe_models(&mut fallback_specs);
                fallback_specs.retain(|spec| spec != &primary);
            }
            let fallbacks = if primary_raw.starts_with('@') && invocation.arguments.len() == 1 {
                ModelFieldPatch::Prepend(fallback_specs)
            } else if primary_raw.starts_with('@') || invocation.arguments.iter().any(|argument| {
                argument.name == "fallback" && argument.value.starts_with('@')
            }) {
                ModelFieldPatch::SetResolved(fallback_specs)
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
        _ => Err(command_output(spec.usage(), true)),
    }
}

// Spec: AGT-API-09, PROTO-API-01
fn resolve_model_list(session: &SessionMeta, raw: &str) -> CoreResult<Vec<ModelSpec>> {
    if raw.trim().is_empty() {
        return Ok(Vec::new());
    }
    let uses_alias = raw.split(',').any(|item| item.starts_with('@'));
    let mut models = Vec::new();
    for item in raw.split(',') {
        if item.trim().is_empty() {
            return Err(CoreError::Config("model list contains an empty item".to_string()));
        }
        models.extend(resolve_model_selection(session, item)?);
    }
    if uses_alias {
        dedupe_models(&mut models);
    }
    Ok(models)
}

// Spec: AGT-API-09, PROTO-API-01
fn resolve_model_selection(session: &SessionMeta, selection: &str) -> CoreResult<Vec<ModelSpec>> {
    if !selection.starts_with('@') {
        return ModelSpec::parse(selection).map(|model| vec![model]);
    }
    crate::config_bindings::session_model_presets(session)?.resolve(selection)
}

fn dedupe_models(models: &mut Vec<ModelSpec>) {
    let mut index = 0;
    while index < models.len() {
        if models[..index].contains(&models[index]) {
            models.remove(index);
        } else {
            index += 1;
        }
    }
}

#[cfg(test)]
mod preset_selection_tests {
    use super::*;

    #[test]
    fn deduplicates_models_in_first_occurrence_order() {
        let mut models = vec![
            ModelSpec::parse("p/a:default").unwrap(),
            ModelSpec::parse("p/b:high").unwrap(),
            ModelSpec::parse("p/a:default").unwrap(),
        ];
        dedupe_models(&mut models);
        assert_eq!(ModelSpec::format_list(&models), "p/a:default,p/b:high");
    }

    #[test]
    fn fallback_list_expands_presets_in_order_and_rejects_unknown() {
        let mut session = SessionMeta {
            session_id: SessionId::new("test"),
            title: None,
            directory: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        session.extra.insert(session_metadata_keys::SESSION_SETTINGS.to_string(), serde_json::json!({
            "agent_runtime.model_presets": { "fast": ["p/a:default", "p/b:high"] }
        }));
        let models = resolve_model_list(&session, "@fast,p/c:default").unwrap();
        assert_eq!(ModelSpec::format_list(&models), "p/a:default,p/b:high,p/c:default");
        assert!(resolve_model_list(&session, "@missing").is_err());
        assert!(resolve_model_list(&session, "@fast,").is_err());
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
        let (title, directory, role) = new_session_arguments(invocation);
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
                            role,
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
        let failure_reason = result.as_ref().err().map(|error| error.to_string());
        complete_action(
            scope,
            &owner_scope,
            operation,
            crate::runtime::SessionOperationAction::Create,
            status,
            session_id,
            summary_session_id,
            failure_reason,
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
            return Ok(command_output(model_info(&self.spec, &session), false));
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
                Some("no session is focused".to_string()),
            )
            .await;
            return Ok(command_output("no session is focused", true));
        };
        let controller = match scope.require_service::<dyn SessionController>() {
            Ok(controller) => controller,
            Err(error) => {
                complete_action(scope, scope, operation, crate::runtime::SessionOperationAction::UpdateModel,
                    error_activity_status(&error), Some(session_id), None, Some(error.to_string())).await;
                return Err(error);
            }
        };
        let sessions = match controller.list_active_sessions().await {
            Ok(sessions) => sessions,
            Err(error) => {
                complete_action(scope, scope, operation, crate::runtime::SessionOperationAction::UpdateModel,
                    error_activity_status(&error), Some(session_id), None, Some(error.to_string())).await;
                return Err(error);
            }
        };
        let session = sessions.into_iter().find(|session| session.session_id == session_id);
        let Some(session) = session else {
            complete_action(
                scope, scope, operation, crate::runtime::SessionOperationAction::UpdateModel,
                ActivityStatus::Failed, Some(session_id), None,
                Some("session is not active".to_string()),
            ).await;
            return Ok(command_output("session is not active", true));
        };
        let (patch, confirmation) = match model_patch(&self.spec, invocation, &session_id, &session) {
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
                    Some(output.content.clone()),
                )
                .await;
                return Ok(output);
            }
        };

        let (patch_result, scope_slot) = with_command_scope(
            operation.operation_id(),
            controller.patch_session_model(operation.nested(), &session_id, patch),
        ).await;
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
                    None,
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
                    Some(error.to_string()),
                )
                .await;
                Err(error)
            }
        }
    }
}

fn model_info(spec: &CommandSpec, session: &SessionMeta) -> String {
    let model = session.metadata.get(session_metadata_keys::MODEL);
    let fallbacks = session.metadata.get(session_metadata_keys::MODEL_FALLBACKS);
    let model_label = model.map_or("(unset)", String::as_str);
    let fallbacks_label = match fallbacks.map(String::as_str) {
        Some("") => "(empty)",
        Some(value) => value,
        None => "(unset)",
    };
    format!(
        "session {} model: {}\nsession {} model_fallbacks: {}\nusage: {}",
        session.session_id.0,
        model_label,
        session.session_id.0,
        fallbacks_label,
        spec.usage()
    )
}

/// Parsed `/inject` action shape after strict Protocol grammar parsing.
enum InjectAction {
    List,
    Enqueue {
        role: InjectionRole,
        content: String,
        timeout_ms: Option<u64>,
    },
    Pop {
        role: InjectionRole,
    },
    Remove {
        id: String,
    },
}

struct ParsedInjectInvocation {
    execution_id: Option<String>,
    action: InjectAction,
}

fn injection_role(value: &str) -> Option<InjectionRole> {
    match value {
        "user" => Some(InjectionRole::User),
        "system" => Some(InjectionRole::System),
        _ => None,
    }
}

fn injection_role_label(role: InjectionRole) -> &'static str {
    match role {
        InjectionRole::User => "user",
        InjectionRole::System => "system",
    }
}

/// Validates the decoded `--timeout` option as an unsigned decimal millisecond count.
///
/// Spec: CMD-API-01, AGT-API-09
fn parse_injection_timeout(invocation: &CommandInvocation) -> Result<Option<u64>, &'static str> {
    const INVALID_TIMEOUT: &str =
        "invalid timeout; expected a nonnegative decimal millisecond count";
    let mut timeout_ms = None;
    for option in &invocation.options {
        if option.name != "timeout" {
            return Err(INVALID_TIMEOUT);
        }
        let value = option.value.as_deref().ok_or(INVALID_TIMEOUT)?;
        if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(INVALID_TIMEOUT);
        }
        let parsed = value.parse::<u64>().map_err(|_| INVALID_TIMEOUT)?;
        if timeout_ms.replace(parsed).is_some() {
            return Err(INVALID_TIMEOUT);
        }
    }
    Ok(timeout_ms)
}

fn parse_inject_invocation(
    invocation: &CommandInvocation,
) -> Result<ParsedInjectInvocation, &'static str> {
    let execution_id = argument_value(invocation, "execution_id").map(str::to_string);
    let action = match argument_value(invocation, "action") {
        Some("list") => InjectAction::List,
        Some("pop") => {
            let role = argument_value(invocation, "role")
                .and_then(injection_role)
                .ok_or("invalid injection role")?;
            InjectAction::Pop { role }
        }
        Some("remove") => {
            let id = argument_value(invocation, "id").unwrap_or("");
            if id.trim().is_empty() {
                return Err("injection entry id must not be blank");
            }
            InjectAction::Remove { id: id.to_string() }
        }
        Some(_) => return Err("invalid injection action"),
        None => match argument_value(invocation, "role") {
            Some(raw_role) => {
                let role = injection_role(raw_role).ok_or("invalid injection role")?;
                let content = argument_value(invocation, "text").unwrap_or("");
                if content.trim().is_empty() {
                    return Err("injection text must not be blank");
                }
                let timeout_ms = parse_injection_timeout(invocation)?;
                InjectAction::Enqueue {
                    role,
                    content: content.to_string(),
                    timeout_ms,
                }
            }
            None => InjectAction::List,
        },
    };
    Ok(ParsedInjectInvocation {
        execution_id,
        action,
    })
}

/// Classifies bare/list forms as queries and enqueue/pop/remove forms as actions.
///
/// Spec: AGT-API-09
fn inject_invocation_is_query(invocation: &CommandInvocation) -> bool {
    match argument_value(invocation, "action") {
        Some("list") => true,
        Some(_) => false,
        None => argument_value(invocation, "role").is_none(),
    }
}

fn inject_activity_kind(invocation: &CommandInvocation) -> &'static str {
    match argument_value(invocation, "action") {
        Some("pop") => "turn.injection.pop",
        Some("remove") => "turn.injection.remove",
        Some("list") => "turn.injection.list",
        _ => "turn.injection.enqueue",
    }
}

enum InjectTargetLookupError {
    Missing,
    Controller(CoreError),
}

/// Resolves the root execution by default or an exact live execution in the focused session.
///
/// Spec: PROTO-API-06, AGT-API-09
async fn resolve_inject_target(
    controller: &dyn SessionController,
    session_id: &SessionId,
    execution_id: Option<&str>,
) -> Result<InjectionTarget, InjectTargetLookupError> {
    let targets = controller
        .list_injection_targets(session_id)
        .await
        .map_err(InjectTargetLookupError::Controller)?;
    match execution_id {
        Some(execution_id) => targets
            .into_iter()
            .find(|target| {
                &target.session_id == session_id
                    && target.execution_id.as_str() == execution_id
            })
            .ok_or(InjectTargetLookupError::Missing),
        None => {
            let root_agent = AgentId::new(format!("{}.agent-0", session_id.0));
            targets
                .into_iter()
                .find(|target| {
                    &target.session_id == session_id && target.agent_id == root_agent
                })
                .ok_or(InjectTargetLookupError::Missing)
        }
    }
}

fn injection_list_text(entries: &[PendingInjection]) -> String {
    if entries.is_empty() {
        return "no pending injections".to_string();
    }
    let mut lines = vec![format!("pending injections: {}", entries.len())];
    for entry in entries {
        let mut details = vec![injection_role_label(entry.role).to_string()];
        if let Some(timeout_ms) = entry.timeout_ms {
            details.push(format!("timeout {timeout_ms} ms"));
        }
        lines.push(format!(
            "- {} [{}]: {}",
            entry.id,
            details.join(", "),
            entry.content
        ));
    }
    lines.join("\n")
}

/// Publishes the single outer activity completion for an admitted `/inject` action without
/// publishing an `operation.message`.
///
/// Spec: PROTO-API-12, AGT-API-09
async fn complete_inject_action(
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
            &rcode_protocol::topics::ACTIVITY_COMPLETED,
            scope,
            crate::SOURCE,
            None,
            event,
        )
        .await
    {
        tracing::warn!(
            topic = rcode_protocol::topics::ACTIVITY_COMPLETED.name(),
            error = %error.diagnostic(),
            "failed to publish agent runtime injection activity completion"
        );
    }
}

enum InjectActionFailure {
    Feedback(&'static str),
    Core(CoreError),
}

fn inject_core_failure(error: CoreError, feedback: &'static str) -> InjectActionFailure {
    if matches!(&error, CoreError::Cancelled) {
        InjectActionFailure::Core(error)
    } else {
        InjectActionFailure::Feedback(feedback)
    }
}

/// Returns the exact live session scope for an injection action's outer completion, falling back
/// to the request scope only when no exact live target/session scope is available.
///
/// Spec: PROTO-API-12, AGT-API-09
async fn injection_action_scope(
    scope: &Scope,
    controller: Option<&dyn SessionController>,
    session_id: Option<&SessionId>,
    target: Option<&InjectionTarget>,
) -> Scope {
    let Some(binding) = scope.service::<crate::runtime::RuntimeServiceBinding>() else {
        return scope.clone();
    };
    if let Some(target) = target {
        if let Some(session_scope) = binding.injection_completion_scope(target) {
            return session_scope;
        }
    }
    if let (Some(controller), Some(session_id)) = (controller, session_id) {
        if let Ok(root_target) = resolve_inject_target(controller, session_id, None).await {
            if let Some(session_scope) = binding.injection_completion_scope(&root_target) {
                return session_scope;
            }
        }
    }
    scope.clone()
}

async fn perform_inject_action(
    controller: &dyn SessionController,
    operation: OperationContext,
    target: &InjectionTarget,
    action: InjectAction,
) -> Result<(ActivityStatus, String), InjectActionFailure> {
    match action {
        InjectAction::Enqueue {
            role,
            content,
            timeout_ms,
        } => {
            let request = InjectionRequest {
                role,
                content,
                timeout_ms,
            };
            let receipt = controller
                .enqueue_injection(operation, target, request)
                .await
                .map_err(|error| inject_core_failure(error, "injection operation failed"))?
                .outcome;
            let mut confirmation = format!(
                "queued injection {} as {}",
                receipt.id,
                injection_role_label(receipt.role)
            );
            if let Some(timeout_ms) = receipt.timeout_ms {
                confirmation.push_str(&format!(" with timeout {timeout_ms} ms"));
            }
            Ok((ActivityStatus::Succeeded, confirmation))
        }
        InjectAction::Pop { role } => {
            let withdrawn = controller
                .pop_injection(operation, target, role)
                .await
                .map_err(|error| inject_core_failure(error, "injection operation failed"))?
                .outcome;
            match withdrawn {
                Some(entry) => Ok((
                    ActivityStatus::Succeeded,
                    format!(
                        "withdrew injection {} as {}",
                        entry.id,
                        injection_role_label(entry.role)
                    ),
                )),
                None => Ok((
                    ActivityStatus::NoOp,
                    format!(
                        "no pending {} injection to withdraw",
                        injection_role_label(role)
                    ),
                )),
            }
        }
        InjectAction::Remove { id } => {
            let removed = controller
                .remove_injection(operation, target, &id)
                .await
                .map_err(|error| inject_core_failure(error, "injection operation failed"))?
                .outcome;
            match removed {
                Some(entry) => Ok((
                    ActivityStatus::Succeeded,
                    format!(
                        "withdrew injection {} as {}",
                        entry.id,
                        injection_role_label(entry.role)
                    ),
                )),
                None => Ok((
                    ActivityStatus::NoOp,
                    "no pending injection matches that id".to_string(),
                )),
            }
        }
        InjectAction::List => Err(InjectActionFailure::Feedback(
            "invalid injection action",
        )),
    }
}

struct InjectCommand {
    spec: CommandSpec,
}

impl InjectCommand {
    fn new() -> Self {
        Self {
            spec: inject_command_spec(),
        }
    }

    async fn execute_query(
        &self,
        scope: &Scope,
        ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        let Some(session_id) = ctx.session_id.clone() else {
            return Ok(command_output("no session is focused", true));
        };
        let parsed = match parse_inject_invocation(invocation) {
            Ok(parsed) => parsed,
            Err(message) => return Ok(command_output(message, true)),
        };
        let controller = scope.require_service::<dyn SessionController>()?;
        let target = match resolve_inject_target(
            &*controller,
            &session_id,
            parsed.execution_id.as_deref(),
        )
        .await
        {
            Ok(target) => target,
            Err(InjectTargetLookupError::Missing) => {
                return Ok(command_output("no live execution matches the target", true))
            }
            Err(InjectTargetLookupError::Controller(error)) => {
                if matches!(&error, CoreError::Cancelled) {
                    return Err(error);
                }
                return Ok(command_output("no live execution matches the target", true));
            }
        };
        let entries = match controller.list_injections(&target).await {
            Ok(entries) => entries,
            Err(error) => {
                if matches!(&error, CoreError::Cancelled) {
                    return Err(error);
                }
                return Ok(command_output("no live execution matches the target", true));
            }
        };
        Ok(command_output(injection_list_text(&entries), false))
    }
}

#[async_trait]
impl SharedCommand for InjectCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, invocation: &CommandInvocation) -> CommandKind {
        if inject_invocation_is_query(invocation) {
            CommandKind::Query
        } else {
            CommandKind::Action
        }
    }

    /// `/inject` actions complete their outer activity without any `operation.message`.
    fn feedback(&self) -> CommandFeedback {
        CommandFeedback::Direct
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        if inject_invocation_is_query(invocation) {
            return self.execute_query(scope, ctx, invocation).await;
        }

        let operation = require_operation(operation)?;
        let activity_kind = inject_activity_kind(invocation);
        let session_id = ctx.session_id.clone();
        let parsed = match parse_inject_invocation(invocation) {
            Ok(parsed) => parsed,
            Err(message) => {
                let completion_scope = match session_id.as_ref() {
                    Some(session_id) => {
                        let controller = scope
                            .require_service::<dyn SessionController>()
                            .ok();
                        injection_action_scope(
                            scope,
                            controller.as_ref().map(|controller| &**controller),
                            Some(session_id),
                            None,
                        )
                        .await
                    }
                    None => scope.clone(),
                };
                complete_inject_action(
                    &completion_scope,
                    operation,
                    activity_kind,
                    ActivityStatus::Failed,
                    session_id,
                )
                .await;
                return Ok(command_output(message, true));
            }
        };
        let Some(session_id) = session_id else {
            complete_inject_action(
                scope,
                operation,
                activity_kind,
                ActivityStatus::Failed,
                None,
            )
            .await;
            return Ok(command_output("no session is focused", true));
        };
        let controller = match scope.require_service::<dyn SessionController>() {
            Ok(controller) => controller,
            Err(error) => {
                let status = error_activity_status(&error);
                complete_inject_action(
                    scope,
                    operation,
                    activity_kind,
                    status,
                    Some(session_id),
                )
                .await;
                return Err(error);
            }
        };
        let ParsedInjectInvocation {
            execution_id,
            action,
        } = parsed;
        let target = match resolve_inject_target(
            &*controller,
            &session_id,
            execution_id.as_deref(),
        )
        .await
        {
            Ok(target) => target,
            Err(InjectTargetLookupError::Missing) => {
                let completion_scope = injection_action_scope(
                    scope,
                    Some(&*controller),
                    Some(&session_id),
                    None,
                )
                .await;
                complete_inject_action(
                    &completion_scope,
                    operation,
                    activity_kind,
                    ActivityStatus::Failed,
                    Some(session_id),
                )
                .await;
                return Ok(command_output("no live execution matches the target", true));
            }
            Err(InjectTargetLookupError::Controller(error)) => {
                let completion_scope = injection_action_scope(
                    scope,
                    Some(&*controller),
                    Some(&session_id),
                    None,
                )
                .await;
                if matches!(&error, CoreError::Cancelled) {
                    complete_inject_action(
                        &completion_scope,
                        operation,
                        activity_kind,
                        ActivityStatus::Cancelled,
                        Some(session_id),
                    )
                    .await;
                    return Err(error);
                }
                complete_inject_action(
                    &completion_scope,
                    operation,
                    activity_kind,
                    ActivityStatus::Failed,
                    Some(session_id),
                )
                .await;
                return Ok(command_output("no live execution matches the target", true));
            }
        };
        let completion_scope = injection_action_scope(
            scope,
            Some(&*controller),
            Some(&session_id),
            Some(&target),
        )
        .await;
        let nested = operation.nested();
        let outcome = perform_inject_action(&*controller, nested, &target, action).await;
        match outcome {
            Ok((status, content)) => {
                complete_inject_action(
                    &completion_scope,
                    operation,
                    activity_kind,
                    status,
                    Some(session_id),
                )
                .await;
                Ok(command_output(content, false))
            }
            Err(InjectActionFailure::Feedback(message)) => {
                complete_inject_action(
                    &completion_scope,
                    operation,
                    activity_kind,
                    ActivityStatus::Failed,
                    Some(session_id),
                )
                .await;
                Ok(command_output(message, true))
            }
            Err(InjectActionFailure::Core(error)) => {
                let status = error_activity_status(&error);
                complete_inject_action(
                    &completion_scope,
                    operation,
                    activity_kind,
                    status,
                    Some(session_id),
                )
                .await;
                Err(error)
            }
        }
    }
}
