//! Shared `/config` command implementation for transport-independent callers.
//!
//! Spec: CCM-API-01..04

#![forbid(unsafe_code)]

mod completion;
mod presentation;

#[cfg(test)]
mod tests;

use async_trait::async_trait;
use rcode_command_contract::config_command_spec;
use rcode_config_contract::{ConfigEditor, SaveConfirmation, SaveOutcome};
use rcode_core::{CoreResult, Extension, Scope};
use rcode_protocol::{
    CallerCommand, CallerCommandResult, CommandCaller, CommandConfirmation, CommandContext,
    CommandHistory, CommandInputContext, CommandInputSource, CommandInvocation, CommandOutput, CommandRawSyntaxSource,
    CommandRegistry, CommandSpec, CommandTerminal, OperationContext, OperationId,
    OperationReloader,
};
use std::sync::Arc;

const EXTENSION_NAME: &str = "config_command";

struct ConfigCommandExtension;

#[async_trait]
impl Extension for ConfigCommandExtension {
    fn name(&self) -> &str {
        EXTENSION_NAME
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.get_or_init_service(|| Arc::new(CommandRegistry::new()));
        registry.register_caller(Arc::new(ConfigCommand::new()))
    }
}

/// Factory used by extension discovery (`CCM-API-01`).
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(ConfigCommandExtension))
}

/// One caller-bound `/config` handler. Its only continuation is the caller-owned save token.
struct ConfigCommand {
    spec: CommandSpec,
}

impl ConfigCommand {
    fn new() -> Self {
        Self {
            spec: config_command_spec(),
        }
    }
}

#[async_trait]
impl CallerCommand for ConfigCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn checkpoint_sources(&self, scope: &Scope) -> Vec<CommandInputSource> {
        completion::checkpoint_sources(scope)
    }

    async fn input_sources(&self, scope: &Scope) -> Vec<CommandInputSource> {
        completion::input_sources(scope).await
    }

    fn checkpoint_raw_syntax_sources(&self, scope: &Scope) -> Vec<CommandRawSyntaxSource> {
        completion::checkpoint_raw_syntax_sources(scope)
    }

    async fn raw_syntax_sources(&self, scope: &Scope) -> Vec<CommandRawSyntaxSource> {
        completion::raw_syntax_sources(scope).await
    }

    fn checkpoint_sources_for_input(&self, scope: &Scope, context: &CommandInputContext) -> Vec<CommandInputSource> {
        completion::checkpoint_sources_for_input(scope, context)
    }

    async fn input_sources_for_input(&self, scope: &Scope, context: &CommandInputContext) -> Vec<CommandInputSource> {
        completion::input_sources_for_input(scope, context).await
    }

    fn checkpoint_raw_syntax_sources_for_input(&self, scope: &Scope, context: &CommandInputContext) -> Vec<CommandRawSyntaxSource> {
        completion::checkpoint_raw_for_input(scope, context)
    }

    async fn raw_syntax_sources_for_input(&self, scope: &Scope, context: &CommandInputContext) -> Vec<CommandRawSyntaxSource> {
        completion::raw_for_input(scope, context).await
    }

    fn refine_history(
        &self,
        input: &str,
        sources: &[CommandInputSource],
        eligibility: CommandHistory,
    ) -> CommandHistory {
        completion::refine_history(&self.spec, input, sources, eligibility)
    }

    fn confirmation(&self, invocation: &CommandInvocation) -> CommandConfirmation {
        if invocation.command_name != self.spec.name
            || argument(invocation, "action").map(|argument| argument.value.as_str())
                != Some("save")
        {
            return CommandConfirmation::None;
        }
        match argument(invocation, "confirm").map(|argument| argument.value.as_str()) {
            None => CommandConfirmation::Preview,
            Some("confirm") => CommandConfirmation::Confirm,
            Some(_) => CommandConfirmation::None,
        }
    }

    fn terminal(&self, invocation: &CommandInvocation) -> CommandTerminal {
        if invocation.command_name == self.spec.name
            && argument(invocation, "action").map(|argument| argument.value.as_str())
                == Some("reload")
        {
            CommandTerminal::Reload
        } else {
            CommandTerminal::None
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        caller: &mut CommandCaller,
        operation: Option<OperationContext>,
        _ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        let action = if invocation.command_name == self.spec.name {
            argument(invocation, "action").map(|argument| argument.value.as_str())
        } else {
            None
        };
        if action == Some("reload") {
            return Ok(caller_result(reload(scope, operation).await));
        }
        let confirmation = self.confirmation(invocation);
        if confirmation != CommandConfirmation::Confirm {
            caller.discard_confirmation();
        }
        let result = if invocation.command_name != self.spec.name {
            presentation::usage(&self.spec).with_operation_id(None)
        } else {
            match action {
                None => presentation::show(scope, None, presentation::ShowFilters::default())
                    .await
                    .with_operation_id(None),
                Some("show") => {
                    let Some(filters) =
                        presentation::ShowFilters::from_invocation(invocation)
                    else {
                        return Ok(caller_result(
                            presentation::usage(&self.spec).with_operation_id(None),
                        ));
                    };
                    presentation::show(
                        scope,
                        argument(invocation, "path").map(|argument| argument.value.as_str()),
                        filters,
                    )
                    .await
                    .with_operation_id(None)
                }
                Some("status") => presentation::status(scope).await.with_operation_id(None),
                Some("set") => {
                    let (Some(path), Some(value)) = (
                        argument(invocation, "path"),
                        argument(invocation, "value"),
                    ) else {
                        return Ok(caller_result(
                            presentation::usage(&self.spec).with_operation_id(None),
                        ));
                    };
                    let Some(editor) = scope.service::<dyn ConfigEditor>() else {
                        return Ok(caller_result(
                            presentation::unavailable().with_operation_id(None),
                        ));
                    };
                    let source = caller.source();
                    let reply = editor
                        .set(path.value.clone(), value.value.clone(), source)
                        .await;
                    let operation_id = reply.operation_id;
                    match reply.outcome {
                        Ok(_) => presentation::change_submitted(),
                        Err(error) => {
                            let field =
                                presentation::canonical_editor_field(&path.value);
                            presentation::editor_error(
                                &error,
                                presentation::EditorAction::Set,
                                field.as_deref(),
                            )
                        }
                    }
                    .with_operation_id(operation_id)
                }
                Some("unset") => {
                    let Some(path) = argument(invocation, "path") else {
                        return Ok(caller_result(
                            presentation::usage(&self.spec).with_operation_id(None),
                        ));
                    };
                    let Some(editor) = scope.service::<dyn ConfigEditor>() else {
                        return Ok(caller_result(
                            presentation::unavailable().with_operation_id(None),
                        ));
                    };
                    let source = caller.source();
                    let reply = editor.unset(path.value.clone(), source).await;
                    let operation_id = reply.operation_id;
                    match reply.outcome {
                        Ok(_) => presentation::change_submitted(),
                        Err(error) => {
                            let field =
                                presentation::canonical_editor_field(&path.value);
                            presentation::editor_error(
                                &error,
                                presentation::EditorAction::Unset,
                                field.as_deref(),
                            )
                        }
                    }
                    .with_operation_id(operation_id)
                }
                Some("save") => save(scope, caller, confirmation, &self.spec).await,
                Some(_) => presentation::usage(&self.spec).with_operation_id(None),
            }
        };
        Ok(caller_result(result))
    }
}
struct PendingConfirmation {
    token: SaveConfirmation,
}

async fn reload(scope: &Scope, operation: Option<OperationContext>) -> CommandResult {
    let Some(reloader) = scope.service::<dyn OperationReloader>() else {
        return presentation::reload_unavailable().with_operation_id(None);
    };
    let Some(operation) = operation else {
        return presentation::reload_unavailable().with_operation_id(None);
    };
    let operation_id = operation.operation_id().clone();
    match reloader.reload_operation(operation).await {
        Ok(result) => {
            presentation::reload_submitted().with_operation_id(Some(result.operation_id))
        }
        Err(error) => presentation::reload_error(&error).with_operation_id(Some(operation_id)),
    }
}

async fn save(
    scope: &Scope,
    caller: &mut CommandCaller,
    confirmation: CommandConfirmation,
    spec: &CommandSpec,
) -> CommandResult {
    match confirmation {
        CommandConfirmation::Confirm => {
            let Some(pending) = caller.take_confirmation::<PendingConfirmation>() else {
                return presentation::no_pending_confirmation().with_operation_id(None);
            };
            let Some(editor) = scope.service::<dyn ConfigEditor>() else {
                return presentation::unavailable().with_operation_id(None);
            };
            let source = caller.source();
            let reply = editor.save(Some(pending.token), source).await;
            let operation_id = reply.operation_id;
            return match reply.outcome {
                Ok(SaveOutcome::Saved {
                    entry_count,
                    saved_but_masked,
                }) => presentation::saved(entry_count, saved_but_masked),
                Ok(SaveOutcome::NoEntries) => presentation::no_entries(),
                Ok(SaveOutcome::ConfirmationRequired { .. }) => {
                    presentation::invalid_confirmation()
                }
                Err(error) => {
                    presentation::editor_error(&error, presentation::EditorAction::Save, None)
                }
            }
            .with_operation_id(operation_id);
        }
        CommandConfirmation::None => {
            return presentation::usage(spec).with_operation_id(None);
        }
        CommandConfirmation::Preview => {}
    }

    let Some(editor) = scope.service::<dyn ConfigEditor>() else {
        return presentation::unavailable().with_operation_id(None);
    };
    let source = caller.source();
    let reply = editor.save(None, source).await;
    let operation_id = reply.operation_id;
    match reply.outcome {
        Ok(SaveOutcome::Saved {
            entry_count,
            saved_but_masked,
        }) => presentation::saved(entry_count, saved_but_masked),
        Ok(SaveOutcome::NoEntries) => presentation::no_entries(),
        Ok(SaveOutcome::ConfirmationRequired {
            token,
            warnings,
            paths,
            masked_paths,
        }) => {
            caller.set_confirmation(PendingConfirmation { token });
            presentation::save_confirmation(&warnings, &paths, &masked_paths)
        }
        Err(error) => {
            presentation::editor_error(&error, presentation::EditorAction::Save, None)
        }
    }
    .with_operation_id(operation_id)
}

fn caller_result(result: CommandResult) -> CallerCommandResult {
    CallerCommandResult {
        operation_id: result.operation_id,
        output: CommandOutput::presented(
            result.rendered.presentation,
            result.rendered.is_error,
        ),
    }
}

fn argument<'a>(
    invocation: &'a CommandInvocation,
    name: &str,
) -> Option<&'a rcode_protocol::CommandArgument> {
    invocation.arguments.iter().find(|argument| argument.name == name)
}


impl presentation::Rendered {
    fn with_operation_id(self, operation_id: Option<OperationId>) -> CommandResult {
        CommandResult {
            operation_id,
            rendered: self,
        }
    }
}

struct CommandResult {
    operation_id: Option<OperationId>,
    rendered: presentation::Rendered,
}
