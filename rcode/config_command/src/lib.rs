//! Shared `/config` command implementation for transport-independent callers.
//!
//! Spec: CCM-API-01..04

#![forbid(unsafe_code)]

mod completion;
mod presentation;

#[cfg(test)]
mod tests;

use async_trait::async_trait;
use rcode_config_contract::{ConfigEditor, SaveConfirmation, SaveOutcome};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    parse_command, CallerCommand, CallerCommandResult, CommandCaller, CommandContext,
    CommandInvocation, CommandOutput, CommandRegistry, CommandSpec, OperationId,
};
use std::sync::Arc;

pub use completion::{safe_completion_paths, ConfigCompletionPaths, CONFIG_PATH_CANDIDATES};
pub use rcode_command_contract::config_command_spec;

/// Registers the shared caller-bound `/config` handler in a composition's root registry.
pub fn register_config_command(registry: &CommandRegistry) -> CoreResult<()> {
    registry.register_caller(Arc::new(ConfigCommand::new()))
}

/// Builds a caller-visible registry snapshot, adding the shared fallback if `/config` is unclaimed.
///
/// The returned registry is an independent snapshot, so its `/help`, listing, completion, and
/// preparation surfaces all use the same command set.
pub fn command_registry(registry: Option<&CommandRegistry>) -> CoreResult<CommandRegistry> {
    let effective = registry.map_or_else(CommandRegistry::new, CommandRegistry::snapshot);
    if effective.get("/config").is_none() {
        register_config_command(&effective)?;
    }
    Ok(effective)
}

/// One caller-bound `/config` handler. Its only continuation is the caller-owned save token.
pub struct ConfigCommand {
    spec: CommandSpec,
}

impl ConfigCommand {
    pub fn new() -> Self {
        Self {
            spec: config_command_spec(),
        }
    }
}

impl Default for ConfigCommand {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl CallerCommand for ConfigCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn execute(
        &self,
        scope: &Scope,
        caller: &mut CommandCaller,
        _ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        if invocation.command_name == "/config" {
            let is_save_confirmation = argument(invocation, "action")
                .is_some_and(|argument| argument.value == "save")
                && argument(invocation, "confirm")
                    .is_some_and(|argument| argument.value == "confirm");
            if !is_save_confirmation {
                discard_confirmation(caller);
            }
        }
        let result = if invocation.command_name != "/config" {
            presentation::usage().with_operation_id(None)
        } else {
            match argument(invocation, "action").map(|argument| argument.value.as_str()) {
                None => presentation::show(scope, None).await.with_operation_id(None),
                Some("show") => presentation::show(
                    scope,
                    argument(invocation, "path").map(|argument| argument.value.as_str()),
                )
                .await
                .with_operation_id(None),
                Some("status") => presentation::status(scope).await.with_operation_id(None),
                Some("set") => {
                    let (Some(path), Some(value)) = (
                        argument(invocation, "path"),
                        argument(invocation, "value"),
                    ) else {
                        return Ok(caller_result(
                            presentation::usage().with_operation_id(None),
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
                        Err(error) => presentation::editor_error(&error),
                    }
                    .with_operation_id(operation_id)
                }
                Some("unset") => {
                    let Some(path) = argument(invocation, "path") else {
                        return Ok(caller_result(
                            presentation::usage().with_operation_id(None),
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
                        Err(error) => presentation::editor_error(&error),
                    }
                    .with_operation_id(operation_id)
                }
                Some("save") => {
                    let confirm = argument(invocation, "confirm")
                        .is_some_and(|argument| argument.value == "confirm");
                    save(scope, caller, confirm).await
                }
                Some(_) => presentation::usage().with_operation_id(None),
            }
        };
        Ok(caller_result(result))
}

}
struct PendingConfirmation {
    token: SaveConfirmation,
}

async fn save(
    scope: &Scope,
    caller: &mut CommandCaller,
    confirm: bool,
) -> CommandResult {
    if confirm {
        let Some(pending) = caller.take::<PendingConfirmation>() else {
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
            Ok(SaveOutcome::ConfirmationRequired { .. }) => presentation::invalid_confirmation(),
            Err(error) => presentation::editor_error(&error),
        }
        .with_operation_id(operation_id);
    }

    // A fresh plan supersedes this caller's prior continuation, including when the service is
    // absent or preflight fails.
    discard_confirmation(caller);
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
        Ok(SaveOutcome::ConfirmationRequired { token, warnings }) => {
            caller.insert(PendingConfirmation { token });
            presentation::save_confirmation(&warnings)
        }
        Err(error) => presentation::editor_error(&error),
    }
    .with_operation_id(operation_id)

}
/// Reports whether this caller owns an unconsumed save confirmation.
pub fn has_pending_confirmation(caller: &mut CommandCaller) -> bool {
    let Some(pending) = caller.take::<PendingConfirmation>() else {
        return false;
    };
    caller.insert(pending);
    true
}

/// Discards only this caller's pending save confirmation.
pub fn discard_confirmation(caller: &mut CommandCaller) {
    drop(caller.take::<PendingConfirmation>());
}

/// Returns true only for a strictly parsed `/config save confirm` invocation.
pub fn is_save_confirmation(input: &str) -> bool {
    parsed_save_action(input).is_some_and(|(confirm, _)| confirm)
}

/// Returns true only for a strictly parsed `/config save` preview invocation.
pub fn is_save_preview(input: &str) -> bool {
    parsed_save_action(input).is_some_and(|(confirm, _)| !confirm)
}

fn parsed_save_action(input: &str) -> Option<(bool, CommandInvocation)> {
    let spec = config_command_spec();
    let invocation = parse_command(input, std::slice::from_ref(&spec)).ok()?;
    if invocation.command_name != "/config"
        || argument(&invocation, "action").map(|argument| argument.value.as_str()) != Some("save")
    {
        return None;
    }
    let confirm = argument(&invocation, "confirm").is_some();
    Some((confirm, invocation))
}

/// The value-free label used by configuration status and reload notices.
pub fn override_hint_label(hint: rcode_config_contract::OverrideHint) -> &'static str {
    match hint {
        rcode_config_contract::OverrideHint::None => "none",
        rcode_config_contract::OverrideHint::Present => "present",
        rcode_config_contract::OverrideHint::Unknown => "unknown",
    }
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
