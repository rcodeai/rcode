//! Shared `/config` command implementation for transport-independent callers.
//!
//! Spec: CCM-API-01..04

#![forbid(unsafe_code)]

mod completion;
mod presentation;
mod workspace;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod w10_tests;

use async_trait::async_trait;
use rcode_command_contract::config_command_spec;
use rcode_config_contract::{
    ConfigEditor, ConfigScope, ProjectEditOutcome, ProjectFile, ProjectSaveOutcome, ProjectTarget,
    SaveConfirmation, SaveOutcome,
};
use rcode_core::{CoreResult, Extension, Scope};
use rcode_protocol::{
    CallerCommand, CallerCommandResult, CommandCaller, CommandConfirmation, CommandContext,
    CommandHistory, CommandInputContext, CommandInputSource, CommandInvocation, CommandOutput, CommandRawSyntaxSource,
    CommandRegistry, CommandSpec, CommandTerminal, OperationContext, OperationId,
    OperationReloader, SessionId,
};
use std::path::PathBuf;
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
        ctx: &CommandContext,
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
                    let (Some(filters), Some(workspace_scope)) = (
                        presentation::ShowFilters::from_invocation(invocation),
                        workspace_scope_option(invocation),
                    ) else {
                        return Ok(caller_result(
                            presentation::usage(&self.spec).with_operation_id(None),
                        ));
                    };
                    show_with_scope(
                        scope,
                        ctx,
                        argument(invocation, "path").map(|argument| argument.value.as_str()),
                        filters,
                        workspace_scope,
                    )
                    .await
                    .with_operation_id(None)
                }
                Some("status") => {
                    let Some(workspace_scope) = workspace_scope_option(invocation) else {
                        return Ok(caller_result(
                            presentation::usage(&self.spec).with_operation_id(None),
                        ));
                    };
                    status_with_scope(scope, ctx, workspace_scope)
                        .await
                        .with_operation_id(None)
                }
                Some("set") => {
                    let (Some(path), Some(value), Some(target)) = (
                        argument(invocation, "path"),
                        argument(invocation, "value"),
                        project_target_option(invocation),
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
                    if let Some(file) = target {
                        let Some(canonical_cwd) =
                            workspace::active_workspace_cwd(scope, ctx.session_id.as_ref()).await
                        else {
                            return Ok(caller_result(
                                presentation::unavailable().with_operation_id(None),
                            ));
                        };
                        let target = ProjectTarget {
                            canonical_cwd,
                            file,
                        };
                        let reply = editor
                            .set_project(path.value.clone(), value.value.clone(), target, source)
                            .await;
                        let operation_id = reply.operation_id;
                        match reply.outcome {
                            Ok(ProjectEditOutcome { .. }) => presentation::change_submitted(),
                            Err(error) => {
                                let field = presentation::canonical_editor_field(&path.value);
                                presentation::editor_error(
                                    &error,
                                    presentation::EditorAction::Set,
                                    field.as_deref(),
                                )
                            }
                        }
                        .with_operation_id(operation_id)
                    } else {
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
                }
                Some("unset") => {
                    let (Some(path), Some(target)) = (
                        argument(invocation, "path"),
                        project_target_option(invocation),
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
                    if let Some(file) = target {
                        let Some(canonical_cwd) =
                            workspace::active_workspace_cwd(scope, ctx.session_id.as_ref()).await
                        else {
                            return Ok(caller_result(
                                presentation::unavailable().with_operation_id(None),
                            ));
                        };
                        let target = ProjectTarget {
                            canonical_cwd,
                            file,
                        };
                        let reply = editor.unset_project(path.value.clone(), target, source).await;
                        let operation_id = reply.operation_id;
                        match reply.outcome {
                            Ok(ProjectEditOutcome { .. }) => presentation::change_submitted(),
                            Err(error) => {
                                let field = presentation::canonical_editor_field(&path.value);
                                presentation::editor_error(
                                    &error,
                                    presentation::EditorAction::Unset,
                                    field.as_deref(),
                                )
                            }
                        }
                        .with_operation_id(operation_id)
                    } else {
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
                }
                Some("save") => save(scope, caller, ctx, invocation, confirmation, &self.spec).await,
                Some(_) => presentation::usage(&self.spec).with_operation_id(None),
            }
        };
        Ok(caller_result(result))
    }
}

enum PendingConfirmation {
    Root { token: SaveConfirmation },
    Project {
        token: SaveConfirmation,
        session_id: SessionId,
        canonical_cwd: PathBuf,
        file: ProjectFile,
    },
}

fn option_value<'a>(invocation: &'a CommandInvocation, name: &str) -> Option<&'a str> {
    invocation
        .options
        .iter()
        .find(|option| option.name == name)
        .and_then(|option| option.value.as_deref())
}

fn workspace_scope_option(invocation: &CommandInvocation) -> Option<bool> {
    match option_value(invocation, "scope") {
        None | Some("global") => Some(false),
        Some("workspace") => Some(true),
        Some(_) => None,
    }
}

fn project_target_option(invocation: &CommandInvocation) -> Option<Option<ProjectFile>> {
    match option_value(invocation, "target") {
        None => Some(None),
        Some("project-shared") => Some(Some(ProjectFile::Shared)),
        Some("project-local") => Some(Some(ProjectFile::Local)),
        Some(_) => None,
    }
}

async fn show_with_scope(
    scope: &Scope,
    ctx: &CommandContext,
    path: Option<&str>,
    filters: presentation::ShowFilters,
    workspace_scope: bool,
) -> presentation::Rendered {
    if !workspace_scope {
        return presentation::show(scope, path, filters).await;
    }
    if scope.service::<dyn ConfigEditor>().is_none() {
        return presentation::unavailable();
    }
    let Some(canonical_cwd) =
        workspace::active_workspace_cwd(scope, ctx.session_id.as_ref()).await
    else {
        return presentation::unavailable();
    };
    presentation::show_scoped(
        scope,
        path,
        filters,
        ConfigScope::Workspace { canonical_cwd },
    )
    .await
}

async fn status_with_scope(
    scope: &Scope,
    ctx: &CommandContext,
    workspace_scope: bool,
) -> presentation::Rendered {
    if !workspace_scope {
        return presentation::status(scope).await;
    }
    if scope.service::<dyn ConfigEditor>().is_none() {
        return presentation::unavailable();
    }
    let Some(canonical_cwd) =
        workspace::active_workspace_cwd(scope, ctx.session_id.as_ref()).await
    else {
        return presentation::unavailable();
    };
    presentation::status_scoped(scope, ConfigScope::Workspace { canonical_cwd }).await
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
    ctx: &CommandContext,
    invocation: &CommandInvocation,
    confirmation: CommandConfirmation,
    spec: &CommandSpec,
) -> CommandResult {
    let Some(target_file) = project_target_option(invocation) else {
        return presentation::usage(spec).with_operation_id(None);
    };
    match confirmation {
        CommandConfirmation::Confirm => {
            let Some(editor) = scope.service::<dyn ConfigEditor>() else {
                return presentation::unavailable().with_operation_id(None);
            };
            let preflight_cwd = if target_file.is_some() {
                workspace::active_workspace_cwd(scope, ctx.session_id.as_ref()).await
            } else {
                None
            };
            let current_session = ctx.session_id.clone();
            let pending = caller.take_confirmation_if::<PendingConfirmation>(|pending| {
                match pending {
                    PendingConfirmation::Root { .. } => target_file.is_none(),
                    PendingConfirmation::Project {
                        session_id,
                        canonical_cwd,
                        file,
                        ..
                    } => {
                        target_file == Some(*file)
                            && current_session.as_ref() == Some(session_id)
                            && preflight_cwd.as_ref() == Some(canonical_cwd)
                    }
                }
            });
            let Some(pending) = pending else {
                return if caller.has_confirmation() {
                    presentation::stale_confirmation()
                } else {
                    presentation::no_pending_confirmation()
                }
                .with_operation_id(None);
            };
            let source = caller.source();
            return match pending {
                PendingConfirmation::Root { token } => {
                    let reply = editor.save(Some(token), source).await;
                    let operation_id = reply.operation_id;
                    match reply.outcome {
                        Ok(SaveOutcome::Saved {
                            entry_count,
                            saved_but_masked,
                        }) => presentation::saved(entry_count, saved_but_masked),
                        Ok(SaveOutcome::NoEntries) => presentation::no_entries(),
                        Ok(SaveOutcome::ConfirmationRequired { .. }) => {
                            presentation::invalid_confirmation()
                        }
                        Err(error) => presentation::editor_error(
                            &error,
                            presentation::EditorAction::Save,
                            None,
                        ),
                    }
                    .with_operation_id(operation_id)
                }
                PendingConfirmation::Project {
                    token,
                    canonical_cwd,
                    file,
                    ..
                } => {
                    let target = ProjectTarget {
                        canonical_cwd,
                        file,
                    };
                    let reply = editor.save_project(Some(token), target, source).await;
                    project_save_result(file, reply.outcome, reply.operation_id)
                }
            };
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
    if let Some(file) = target_file {
        let Some(canonical_cwd) =
            workspace::active_workspace_cwd(scope, ctx.session_id.as_ref()).await
        else {
            return presentation::unavailable().with_operation_id(None);
        };
        let target = ProjectTarget {
            canonical_cwd: canonical_cwd.clone(),
            file,
        };
        let reply = editor.save_project(None, target, source).await;
        let operation_id = reply.operation_id;
        return match reply.outcome {
            Ok(ProjectSaveOutcome::ConfirmationRequired {
                token,
                warnings,
                paths,
                masked_paths,
            }) => {
                let Some(session_id) = ctx.session_id.clone() else {
                    return presentation::unavailable().with_operation_id(None);
                };
                caller.set_confirmation(PendingConfirmation::Project {
                    token,
                    session_id,
                    canonical_cwd,
                    file,
                });
                presentation::save_confirmation(&warnings, &paths, &masked_paths, Some(file))
                    .with_operation_id(operation_id)
            }
            other => project_save_rendered(file, other).with_operation_id(operation_id),
        };
    }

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
            caller.set_confirmation(PendingConfirmation::Root { token });
            presentation::save_confirmation(&warnings, &paths, &masked_paths, None)
        }
        Err(error) => {
            presentation::editor_error(&error, presentation::EditorAction::Save, None)
        }
    }
    .with_operation_id(operation_id)
}

fn project_save_result(
    file: ProjectFile,
    outcome: Result<ProjectSaveOutcome, rcode_config_contract::EditorError>,
    operation_id: Option<OperationId>,
) -> CommandResult {
    project_save_rendered(file, outcome).with_operation_id(operation_id)
}

fn project_save_rendered(
    file: ProjectFile,
    outcome: Result<ProjectSaveOutcome, rcode_config_contract::EditorError>,
) -> presentation::Rendered {
    match outcome {
        Ok(ProjectSaveOutcome::Saved {
            entry_count,
            saved_but_masked,
            revision,
        }) => presentation::project_saved(file, entry_count, saved_but_masked, revision),
        Ok(ProjectSaveOutcome::SavedUnpublished {
            entry_count,
            saved_but_masked,
        }) => presentation::project_saved_unpublished(file, entry_count, saved_but_masked),
        Ok(ProjectSaveOutcome::NoEntries) => presentation::no_entries(),
        Ok(ProjectSaveOutcome::ConfirmationRequired { .. }) => {
            presentation::invalid_confirmation()
        }
        Err(error) => {
            presentation::editor_error(&error, presentation::EditorAction::Save, None)
        }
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
