//! Optional root configuration editor service (`CFG-API-09`, `CQC-API-03`).
use super::{transaction, LoaderCore, ReloadPermit};
use rcode_config_contract::{
    ConfigEditor, ConfigScope, EditOutcome, EditorError, EditorFuture, EditorMutationFuture,
    EditorReply, EditorStatus, Inspection, ProjectEditOutcome, ProjectSaveOutcome,
    ProjectTarget, SaveConfirmation, SaveOutcome, SafePathCandidate,
};
pub(crate) use crate::workspace::editor::ProjectVfsStageError;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    operation_message_kinds, topics, ActivityStatus, OperationContext, OperationIdIssuer,
    OperationSource, WorkspaceScopes,
};
use std::future::Future;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::OwnedMutexGuard;

struct EditorService {
    // The root Services registry owns this service. A weak LoaderCore reference avoids adding
    // another strong edge from that registry back into LoaderCore's retained root Scope.
    core: Weak<LoaderCore>,
}

impl EditorService {
    fn core_and_scope(&self) -> Result<(Arc<LoaderCore>, Scope), EditorError> {
        let core = self.core.upgrade().ok_or(EditorError::SourceUnavailable)?;
        let (sealed, scope) = {
            let state = super::lock(&core.state);
            (state.reload_gate_closed, state.scope.clone())
        };
        if sealed {
            return Err(EditorError::Cancelled);
        }
        let scope = scope.ok_or(EditorError::Cancelled)?;
        Ok((core, scope))
    }
}

/// Registers the single optional root editor service (`CFG-API-09`).
pub(super) fn register_editor(scope: &Scope, core: Arc<LoaderCore>) -> CoreResult<()> {
    let service: Arc<dyn ConfigEditor> = Arc::new(EditorService {
        core: Arc::downgrade(&core),
    });
    scope.register_service::<dyn ConfigEditor>(service)
}

/// Rejects editor work after Core has latched an observer panic or root cancellation.
pub(super) fn preflight_terminal(scope: &Scope) -> Result<(), EditorError> {
    if let Some(CoreError::ConfigObserverPanicked {
        observer_id,
        version,
    }) = scope.config_store().terminal_error()
    {
        return Err(EditorError::TerminalObserverPanic {
            observer_id,
            effective_version: version,
        });
    }
    if scope.cancellation().is_cancelled() {
        return Err(EditorError::Cancelled);
    }
    Ok(())
}

/// Enters Loader quiescence tracking before preflight or source-serialization waiting, then
/// repeats the terminal check after obtaining the one transaction guard (`CFG-API-07`).
pub(super) async fn enter_locked_transaction(
    core: &LoaderCore,
    scope: &Scope,
) -> Result<(ReloadPermit, OwnedMutexGuard<()>), EditorError> {
    let permit = core
        .admit_programmatic_reload()
        .ok_or(EditorError::Cancelled)?;
    preflight_terminal(scope)?;
    let transaction = Arc::clone(&core.transaction).lock_owned().await;
    preflight_terminal(scope)?;
    Ok((permit, transaction))
}

async fn enter_editor(
    core: &LoaderCore,
    scope: &Scope,
) -> Result<(ReloadPermit, OwnedMutexGuard<()>), EditorError> {
    enter_locked_transaction(core, scope).await
}

fn issue_operation(
    scope: &Scope,
    source: OperationSource,
) -> Result<OperationContext, EditorError> {
    scope
        .require_service::<OperationIdIssuer>()
        .map_err(|_| EditorError::SaveFailed)?
        .issue()
        .map(|id| OperationContext::new(id).with_source(source))
        .map_err(|_| EditorError::SaveFailed)
}
fn unadmitted<T>(outcome: Result<T, EditorError>) -> EditorReply<T> {
    EditorReply {
        operation_id: None,
        outcome,
    }
}
async fn publish_override_conflicts(
    scope: &Scope,
    conflicts: Arc<Mutex<Vec<String>>>,
) {
    let paths = std::mem::take(&mut *super::lock(conflicts.as_ref()));
    if !paths.is_empty() {
        super::override_warning::publish(scope, paths).await;
    }
}


/// Parses exactly one TOML value expression, then rejects executable strings at every depth.
pub(super) fn parse_toml_value(raw: &str) -> Result<toml::Value, EditorError> {
    let expression = raw
        .parse::<toml_edit::Value>()
        .map_err(|_| EditorError::InvalidInput)?;
    let source = format!("value = {expression}");
    let mut document = toml::from_str::<toml::Value>(&source)
        .map_err(|_| EditorError::InvalidInput)?;
    let toml::Value::Table(table) = &mut document else {
        return Err(EditorError::InvalidInput);
    };
    let value = table.remove("value").ok_or(EditorError::InvalidInput)?;
    if contains_executable_string(&value) {
        return Err(EditorError::InvalidInput);
    }
    Ok(value)
}

pub(super) fn contains_executable_string(value: &toml::Value) -> bool {
    match value {
        toml::Value::String(value) => value.starts_with('!'),
        toml::Value::Array(values) => values.iter().any(contains_executable_string),
        toml::Value::Table(values) => values.values().any(contains_executable_string),
        _ => false,
    }
}

fn edit_activity_status(result: &Result<EditOutcome, EditorError>) -> ActivityStatus {
    match result {
        Ok(outcome) => match outcome.reload.status {
            super::ConfigReloadStatus::Applied => ActivityStatus::Succeeded,
            super::ConfigReloadStatus::Partial => ActivityStatus::Partial,
            super::ConfigReloadStatus::Unchanged => ActivityStatus::NoOp,
        },
        Err(EditorError::Cancelled) => ActivityStatus::Cancelled,
        Err(_) => ActivityStatus::Failed,
    }
}

fn save_activity_status(result: &Result<SaveOutcome, EditorError>) -> ActivityStatus {
    match result {
        Ok(SaveOutcome::Saved { .. }) => ActivityStatus::Succeeded,
        Ok(SaveOutcome::NoEntries | SaveOutcome::ConfirmationRequired { .. }) => {
            ActivityStatus::NoOp
        }
        Err(EditorError::Cancelled) => ActivityStatus::Cancelled,
        Err(_) => ActivityStatus::Failed,
    }
}
fn editor_failure_summary(action: &str, error: &EditorError) -> String {
    match error {
        EditorError::ValidationRejected(diagnostic) => {
            format!("Configuration {action} failed: {diagnostic}")
        }
        EditorError::InvalidPath => format!(
            "Configuration {action} failed: the field path cannot be edited; choose a configurable field path"
        ),
        EditorError::InvalidInput => format!(
            "Configuration {action} failed: the input must be one valid TOML value without executable command values"
        ),
        EditorError::SourceUnavailable if action == "save" => format!(
            "Configuration {action} failed: the active TOML file is unavailable; select a readable configuration file before saving"
        ),
        EditorError::SourceUnavailable => format!(
            "Configuration {action} failed: the configuration source is unavailable; ensure the active TOML file is readable"
        ),
        EditorError::Conflict if action == "save" => format!(
            "Configuration {action} failed: the active TOML file changed on disk; review it and save again"
        ),
        EditorError::Conflict => format!(
            "Configuration {action} failed: the configuration changed while the edit was being applied; retry the edit"
        ),
        EditorError::InvalidConfirmation => format!(
            "Configuration {action} failed: the save confirmation is no longer valid; create a fresh save preview and confirm it"
        ),
        EditorError::SaveFailed if action == "save" => format!(
            "Configuration {action} failed: the active TOML file could not be saved; check the file and retry"
        ),
        EditorError::SaveFailed => format!(
            "Configuration {action} failed unexpectedly; retry the edit or restart the application"
        ),
        EditorError::Cancelled => {
            format!("Configuration {action} cancelled; no configuration changes were applied")
        }
        EditorError::TerminalObserverPanic { .. } => format!(
            "Configuration {action} failed; commit status unknown; restart the application before further configuration changes"
        ),
    }
}

fn edit_message(result: &Result<EditOutcome, EditorError>, _scope: &Scope) -> String {
    match result {
        Ok(outcome) => {
            let result = match outcome.reload.status {
                super::ConfigReloadStatus::Applied => "applied",
                super::ConfigReloadStatus::Partial => "partially applied",
                super::ConfigReloadStatus::Unchanged => "unchanged",
            };
            format!(
                "Configuration edit {result}; version {}; {} restart-required paths pending",
                outcome.reload.version,
                outcome.reload.pending_paths.len()
            )
        }
        Err(error) => editor_failure_summary("edit", error),
    }
}

fn save_message(result: &Result<SaveOutcome, EditorError>, scope: &Scope) -> String {
    let version = scope.config().version();
    match result {
        Ok(SaveOutcome::Saved {
            entry_count,
            saved_but_masked,
        }) => format!(
            "Configuration save succeeded; {entry_count} entries saved, {saved_but_masked} remain masked; effective version {version}"
        ),
        Ok(SaveOutcome::NoEntries) => {
            format!("Configuration save unchanged; 0 entries; effective version {version}")
        }
        Ok(SaveOutcome::ConfirmationRequired { .. }) => {
            format!("Configuration save requires confirmation; effective version {version}")
        }
        Err(error) => editor_failure_summary("save", error),
    }
}

fn project_notice_scope(scope: &Scope, target: &ProjectTarget) -> Option<Scope> {
    let canonical_cwd = target.canonical_cwd.to_str()?;
    scope
        .service::<dyn WorkspaceScopes>()?
        .workspace_for_directory(canonical_cwd)
}

/// Runs an admitted operation under its single outer completion authority.
#[allow(clippy::too_many_arguments)]
async fn settle_action<T, F, C, M, A, AF>(
    scope: Scope,
    notice_scope: Option<Scope>,
    operation: OperationContext,
    activity_kind: &'static str,
    message_kind: &'static str,
    permit: ReloadPermit,
    transaction: OwnedMutexGuard<()>,
    work: F,
    classify: C,
    summarize: M,
    after_release: A,
) -> Result<T, EditorError>
where
    T: Send + 'static,
    F: Future<Output = Result<T, EditorError>> + Send + 'static,
    C: FnOnce(&Result<T, EditorError>) -> ActivityStatus + Send + 'static,
    M: FnOnce(&Result<T, EditorError>, &Scope) -> String + Send + 'static,
    A: FnOnce(Scope) -> AF + Send + 'static,
    AF: Future<Output = ()> + Send + 'static,
{
    let worker_scope = scope.clone();
    let guarded_work = async move {
        preflight_terminal(&worker_scope)?;
        work.await
    };
    let work = tokio::spawn(guarded_work);
    let result = match work.await {
        Ok(result) => result,
        Err(error) if error.is_cancelled() => Err(EditorError::Cancelled),
        Err(_) => Err(EditorError::SaveFailed),
    };
    let status = classify(&result);
    let content = summarize(&result, &scope);
    drop(transaction);
    after_release(scope.clone()).await;
    if let Some(completion) = operation.take_completion() {
        // CFG-API-04, CFG-API-09, PROTO-API-12: message kind is independent of activity kind.
        let (message, event) = completion.into_message_and_event(
            activity_kind.to_string(),
            status,
            None,
            message_kind,
            content,
        );
        // CFG-ACC-31, CTR-EVT-02/03: project targets publish only on the captured Workspace
        // Scope; unbound targets consume completion above without root/global fallback.
        if let Some(notice_scope) = &notice_scope {
            super::publish_operation_message(notice_scope, message).await;
            if notice_scope
                .event_bus()
                .publish(
                    &topics::ACTIVITY_COMPLETED,
                    notice_scope,
                    "config_loader",
                    None,
                    event,
                )
                .await
                .is_err()
            {
                tracing::warn!("failed to publish configuration editor activity completion");
            }
        }
    }
    drop(permit);
    result
}

/// Spawns one Loader-owned detached settlement task that retains its admission permit and
/// transaction guard for the full lifetime of `work` (`CFG-API-11`). `work` receives the guard
/// so it can drop it only after accepted snapshot capture, before unlocked rendering.
pub(super) async fn detached_task<T, F, Fut>(
    permit: ReloadPermit,
    transaction: OwnedMutexGuard<()>,
    work: F,
) -> Result<T, EditorError>
where
    T: Send + 'static,
    F: FnOnce(OwnedMutexGuard<()>) -> Fut + Send + 'static,
    Fut: Future<Output = T> + Send + 'static,
{
    let result = tokio::spawn(async move {
        let result = work(transaction).await;
        drop(permit);
        result
    })
    .await;
    match result {
        Ok(result) => Ok(result),
        Err(error) if error.is_cancelled() => Err(EditorError::Cancelled),
        Err(_) => Err(EditorError::SaveFailed),
    }
}

/// Detaches the owner task before awaiting admitted work, so caller cancellation cannot release
/// Loader's guards or completion authority.
async fn detached_action<T, F, C, M>(
    scope: Scope,
    operation: OperationContext,
    activity_kind: &'static str,
    message_kind: &'static str,
    permit: ReloadPermit,
    transaction: OwnedMutexGuard<()>,
    work: F,
    classify: C,
    summarize: M,
) -> EditorReply<T>
where
    T: Send + 'static,
    F: Future<Output = Result<T, EditorError>> + Send + 'static,
    C: FnOnce(&Result<T, EditorError>) -> ActivityStatus + Send + 'static,
    M: FnOnce(&Result<T, EditorError>, &Scope) -> String + Send + 'static,
{
    let notice_scope = Some(scope.clone());
    detached_action_after_release(
        scope,
        notice_scope,
        operation,
        activity_kind,
        message_kind,
        permit,
        transaction,
        work,
        classify,
        summarize,
        |_| async {},
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn detached_project_action<T, F, C, M>(
    scope: Scope,
    notice_scope: Option<Scope>,
    operation: OperationContext,
    activity_kind: &'static str,
    message_kind: &'static str,
    permit: ReloadPermit,
    transaction: OwnedMutexGuard<()>,
    work: F,
    classify: C,
    summarize: M,
) -> EditorReply<T>
where
    T: Send + 'static,
    F: Future<Output = Result<T, EditorError>> + Send + 'static,
    C: FnOnce(&Result<T, EditorError>) -> ActivityStatus + Send + 'static,
    M: FnOnce(&Result<T, EditorError>, &Scope) -> String + Send + 'static,
{
    detached_action_after_release(
        scope,
        notice_scope,
        operation,
        activity_kind,
        message_kind,
        permit,
        transaction,
        work,
        classify,
        summarize,
        |_| async {},
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn detached_action_after_release<T, F, C, M, A, AF>(
    scope: Scope,
    notice_scope: Option<Scope>,
    operation: OperationContext,
    activity_kind: &'static str,
    message_kind: &'static str,
    permit: ReloadPermit,
    transaction: OwnedMutexGuard<()>,
    work: F,
    classify: C,
    summarize: M,
    after_release: A,
) -> EditorReply<T>
where
    T: Send + 'static,
    F: Future<Output = Result<T, EditorError>> + Send + 'static,
    C: FnOnce(&Result<T, EditorError>) -> ActivityStatus + Send + 'static,
    M: FnOnce(&Result<T, EditorError>, &Scope) -> String + Send + 'static,
    A: FnOnce(Scope) -> AF + Send + 'static,
    AF: Future<Output = ()> + Send + 'static,
{
    let operation_id = operation.operation_id().clone();
    let outcome = match tokio::spawn(async move {
        settle_action(
            scope,
            notice_scope,
            operation,
            activity_kind,
            message_kind,
            permit,
            transaction,
            work,
            classify,
            summarize,
            after_release,
        )
        .await
    })
    .await
    {
        Ok(result) => result,
        Err(_) => Err(EditorError::SaveFailed),
    };
    EditorReply {
        operation_id: Some(operation_id),
        outcome,
    }
}

/// Detaches `save(None)` planning before any filesystem observation. A preview or empty plan
/// settles without identity/completion; a ready plan becomes an admitted action in this owner.
async fn detached_save_plan(
    core: Arc<LoaderCore>,
    scope: Scope,
    permit: ReloadPermit,
    transaction: OwnedMutexGuard<()>,
    source: OperationSource,
) -> EditorReply<SaveOutcome> {
    let result = tokio::spawn(async move {
        let plan_core = Arc::clone(&core);
        let plan_scope = scope.clone();
        let planning = tokio::spawn(async move {
            preflight_terminal(&plan_scope)?;
            plan_core.plan_editor_save(&plan_scope).await
        })
        .await;
        if let Err(error) = preflight_terminal(&scope) {
            return unadmitted(Err(error));
        }
        let disposition = match planning {
            Ok(Ok(disposition)) => disposition,
            Ok(Err(error)) => return unadmitted(Err(error)),
            Err(error) if error.is_cancelled() => {
                return unadmitted(Err(EditorError::Cancelled));
            }
            Err(_) => return unadmitted(Err(EditorError::SaveFailed)),
        };
        match disposition {
            transaction::SaveDisposition::Reply(outcome) => {
                drop(transaction);
                drop(permit);
                unadmitted(Ok(outcome))
            }
            transaction::SaveDisposition::Ready(plan) => {
                let operation = match issue_operation(&scope, source) {
                    Ok(operation) => operation,
                    Err(error) => return unadmitted(Err(error)),
                };
                let worker_core = Arc::clone(&core);
                let worker_scope = scope.clone();
                detached_action(
                    scope,
                    operation,
                    "config.save",
                    operation_message_kinds::CONFIG_SAVE,
                    permit,
                    transaction,
                    async move {
                        worker_core
                            .publish_editor_save(
                                &worker_scope,
                                transaction::SaveRequest::Ready(plan),
                            )
                            .await
                    },
                    save_activity_status,
                    save_message,
                )
                .await
            }
        }
    })
    .await;
    match result {
        Ok(reply) => reply,
        Err(_) => unadmitted(Err(EditorError::SaveFailed)),
    }
}

fn project_edit_activity_status(result: &Result<ProjectEditOutcome, EditorError>) -> ActivityStatus {
    match result {
        Ok(_) => ActivityStatus::Succeeded,
        Err(EditorError::Cancelled) => ActivityStatus::Cancelled,
        Err(_) => ActivityStatus::Failed,
    }
}

fn project_save_activity_status(result: &Result<ProjectSaveOutcome, EditorError>) -> ActivityStatus {
    match result {
        Ok(ProjectSaveOutcome::Saved { .. }) => ActivityStatus::Succeeded,
        // Durable rename succeeded, but active workspace publication did not commit (CQC-API-03).
        Ok(ProjectSaveOutcome::SavedUnpublished { .. }) => ActivityStatus::Partial,
        Ok(ProjectSaveOutcome::NoEntries | ProjectSaveOutcome::ConfirmationRequired { .. }) => {
            ActivityStatus::NoOp
        }
        Err(EditorError::Cancelled) => ActivityStatus::Cancelled,
        Err(_) => ActivityStatus::Failed,
    }
}

fn project_edit_message(result: &Result<ProjectEditOutcome, EditorError>) -> String {
    match result {
        Ok(outcome) => format!(
            "Project configuration edit applied; workspace revision {}",
            outcome.revision
        ),
        Err(error) => editor_failure_summary("edit", error),
    }
}

fn project_save_message(result: &Result<ProjectSaveOutcome, EditorError>) -> String {
    match result {
        Ok(ProjectSaveOutcome::Saved {
            entry_count,
            saved_but_masked,
            revision,
        }) => format!(
            "Project configuration save succeeded; {entry_count} entries saved, {saved_but_masked} remain masked; workspace revision {revision}"
        ),
        Ok(ProjectSaveOutcome::SavedUnpublished {
            entry_count,
            saved_but_masked,
        }) => format!(
            "Project configuration save persisted {entry_count} entries to disk ({saved_but_masked} remain masked) but published no new workspace revision; do not retry automatically; reconcile with a fresh read first"
        ),
        Ok(ProjectSaveOutcome::NoEntries) => {
            "Project configuration save unchanged; 0 entries".to_string()
        }
        Ok(ProjectSaveOutcome::ConfirmationRequired { .. }) => {
            "Project configuration save requires confirmation".to_string()
        }
        Err(error) => editor_failure_summary("save", error),
    }
}

/// Detaches project `save_project(None)` planning; previews and empty plans carry no identity.
async fn detached_project_save_plan(
    core: Arc<LoaderCore>,
    scope: Scope,
    target: ProjectTarget,
    permit: ReloadPermit,
    transaction: OwnedMutexGuard<()>,
    source: OperationSource,
) -> EditorReply<ProjectSaveOutcome> {
    let result = tokio::spawn(async move {
        let plan_core = Arc::clone(&core);
        let plan_scope = scope.clone();
        let plan_target = target.clone();
        let planning = tokio::spawn(async move {
            preflight_terminal(&plan_scope)?;
            plan_core
                .plan_project_save(&plan_scope, &plan_target, source)
                .await
        })
        .await;
        if let Err(error) = preflight_terminal(&scope) {
            return unadmitted(Err(error));
        }
        let disposition = match planning {
            Ok(Ok(disposition)) => disposition,
            Ok(Err(error)) => return unadmitted(Err(error)),
            Err(error) if error.is_cancelled() => {
                return unadmitted(Err(EditorError::Cancelled));
            }
            Err(_) => return unadmitted(Err(EditorError::SaveFailed)),
        };
        match disposition {
            crate::workspace::editor::ProjectSaveDisposition::Reply(outcome) => {
                drop(transaction);
                drop(permit);
                unadmitted(Ok(outcome))
            }
            crate::workspace::editor::ProjectSaveDisposition::Ready(plan) => {
                let operation = match issue_operation(&scope, source) {
                    Ok(operation) => operation,
                    Err(error) => return unadmitted(Err(error)),
                };
                let notice_scope = project_notice_scope(&scope, &target);
                let worker_core = Arc::clone(&core);
                let worker_scope = scope.clone();
                detached_project_action(
                    scope,
                    notice_scope,
                    operation,
                    "config.save",
                    operation_message_kinds::CONFIG_SAVE,
                    permit,
                    transaction,
                    async move {
                        preflight_terminal(&worker_scope)?;
                        worker_core
                            .publish_project_save(
                                &worker_scope,
                                &target,
                                source,
                                crate::workspace::editor::ProjectSaveRequest::Ready(plan),
                            )
                            .await
                    },
                    project_save_activity_status,
                    |result, _| project_save_message(result),
                )
                .await
            }
        }
    })
    .await;
    match result {
        Ok(reply) => reply,
        Err(_) => unadmitted(Err(EditorError::SaveFailed)),
    }
}

impl ConfigEditor for EditorService {
    fn inspect<'a>(&'a self, path: Option<String>) -> EditorFuture<'a, Inspection> {
        Box::pin(async move {
            let (core, scope) = self.core_and_scope()?;
            preflight_terminal(&scope)?;
            core.inspect_editor(&scope, path).await
        })
    }

    fn status<'a>(&'a self) -> EditorFuture<'a, EditorStatus> {
        Box::pin(async move {
            let (core, scope) = self.core_and_scope()?;
            preflight_terminal(&scope)?;
            core.status_editor(&scope)
        })
    }

    fn complete_path<'a>(
        &'a self,
        prefix: &'a [String],
    ) -> EditorFuture<'a, Vec<SafePathCandidate>> {
        Box::pin(async move {
            let (core, scope) = self.core_and_scope()?;
            preflight_terminal(&scope)?;
            core.complete_editor_path(&scope, prefix).await
        })
    }

    fn set<'a>(
        &'a self,
        path: String,
        raw_toml_value: String,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, EditOutcome> {
        Box::pin(async move {
            let (core, scope) = match self.core_and_scope() {
                Ok(result) => result,
                Err(error) => return unadmitted(Err(error)),
            };
            let (permit, transaction) = match enter_editor(&core, &scope).await {
                Ok(admission) => admission,
                Err(error) => return unadmitted(Err(error)),
            };
            let path = match super::editor_read::parse_editor_path(&path) {
                Ok(path) => path,
                Err(error) => return unadmitted(Err(error)),
            };
            let value = match parse_toml_value(&raw_toml_value) {
                Ok(value) => value,
                Err(error) => return unadmitted(Err(error)),
            };
            let operation = match issue_operation(&scope, source) {
                Ok(operation) => operation,
                Err(error) => return unadmitted(Err(error)),
            };
            let worker_core = Arc::clone(&core);
            let worker_scope = scope.clone();
            let conflicts = Arc::new(Mutex::new(Vec::new()));
            let worker_conflicts = Arc::clone(&conflicts);
            let notice_scope = Some(scope.clone());
            let reply = detached_action_after_release(
                scope,
                notice_scope,
                operation,
                "config.edit",
                operation_message_kinds::CONFIG_SET,
                permit,
                transaction,
                async move {
                    preflight_terminal(&worker_scope)?;
                    worker_core
                        .update_editor(&worker_scope, path, Some(value), worker_conflicts)
                        .await
                },
                edit_activity_status,
                edit_message,
                move |warning_scope| async move {
                    publish_override_conflicts(&warning_scope, conflicts).await;
                },
            )
            .await;
            reply
        })
    }

    fn unset<'a>(
        &'a self,
        path: String,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, EditOutcome> {
        Box::pin(async move {
            let (core, scope) = match self.core_and_scope() {
                Ok(result) => result,
                Err(error) => return unadmitted(Err(error)),
            };
            let (permit, transaction) = match enter_editor(&core, &scope).await {
                Ok(admission) => admission,
                Err(error) => return unadmitted(Err(error)),
            };
            let path = match super::editor_read::parse_editor_path(&path) {
                Ok(path) => path,
                Err(error) => return unadmitted(Err(error)),
            };
            let operation = match issue_operation(&scope, source) {
                Ok(operation) => operation,
                Err(error) => return unadmitted(Err(error)),
            };
            let worker_core = Arc::clone(&core);
            let worker_scope = scope.clone();
            let conflicts = Arc::new(Mutex::new(Vec::new()));
            let worker_conflicts = Arc::clone(&conflicts);
            let notice_scope = Some(scope.clone());
            let reply = detached_action_after_release(
                scope,
                notice_scope,
                operation,
                "config.edit",
                operation_message_kinds::CONFIG_UNSET,
                permit,
                transaction,
                async move {
                    preflight_terminal(&worker_scope)?;
                    worker_core.update_editor(&worker_scope, path, None, worker_conflicts).await
                },
                edit_activity_status,
                edit_message,
                move |warning_scope| async move {
                    publish_override_conflicts(&warning_scope, conflicts).await;
                },
            )
            .await;
            reply
        })
    }

    fn save<'a>(
        &'a self,
        confirmation: Option<SaveConfirmation>,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, SaveOutcome> {
        Box::pin(async move {
            let (core, scope) = match self.core_and_scope() {
                Ok(result) => result,
                Err(error) => return unadmitted(Err(error)),
            };
            let (permit, transaction) = match enter_editor(&core, &scope).await {
                Ok(admission) => admission,
                Err(error) => return unadmitted(Err(error)),
            };
            if let Some(confirmation) = confirmation {
                let operation = match issue_operation(&scope, source) {
                    Ok(operation) => operation,
                    Err(error) => return unadmitted(Err(error)),
                };
                let worker_core = Arc::clone(&core);
                let worker_scope = scope.clone();
                return detached_action(
                    scope,
                    operation,
                    "config.save",
                    operation_message_kinds::CONFIG_SAVE,
                    permit,
                    transaction,
                    async move {
                        preflight_terminal(&worker_scope)?;
                        worker_core
                            .publish_editor_save(
                                &worker_scope,
                                transaction::SaveRequest::Confirm(confirmation),
                            )
                            .await
                    },
                    save_activity_status,
                    save_message,
                )
                .await;
            }

            detached_save_plan(core, scope, permit, transaction, source).await
        })
    }

    fn inspect_scoped<'a>(
        &'a self,
        path: Option<String>,
        scope: ConfigScope,
    ) -> EditorFuture<'a, Inspection> {
        Box::pin(async move {
            let (core, root_scope) = self.core_and_scope()?;
            preflight_terminal(&root_scope)?;
            core.inspect_editor_scoped(&root_scope, path, scope).await
        })
    }

    fn status_scoped<'a>(&'a self, scope: ConfigScope) -> EditorFuture<'a, EditorStatus> {
        Box::pin(async move {
            let (core, root_scope) = self.core_and_scope()?;
            preflight_terminal(&root_scope)?;
            core.status_editor_scoped(&root_scope, scope).await
        })
    }

    fn complete_path_scoped<'a>(
        &'a self,
        prefix: &'a [String],
        scope: ConfigScope,
    ) -> EditorFuture<'a, Vec<SafePathCandidate>> {
        Box::pin(async move {
            let (core, root_scope) = self.core_and_scope()?;
            preflight_terminal(&root_scope)?;
            core.complete_editor_path_scoped(&root_scope, prefix, scope).await
        })
    }

    fn set_project<'a>(
        &'a self,
        path: String,
        raw_toml_value: String,
        target: ProjectTarget,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, ProjectEditOutcome> {
        Box::pin(async move {
            let (core, scope) = match self.core_and_scope() {
                Ok(result) => result,
                Err(error) => return unadmitted(Err(error)),
            };
            let (permit, transaction) = match enter_editor(&core, &scope).await {
                Ok(admission) => admission,
                Err(error) => return unadmitted(Err(error)),
            };
            let path = match super::editor_read::parse_editor_path(&path) {
                Ok(path) => path,
                Err(error) => return unadmitted(Err(error)),
            };
            let value = match parse_toml_value(&raw_toml_value) {
                Ok(value) => value,
                Err(error) => return unadmitted(Err(error)),
            };
            let operation = match issue_operation(&scope, source) {
                Ok(operation) => operation,
                Err(error) => return unadmitted(Err(error)),
            };
            let notice_scope = project_notice_scope(&scope, &target);
            let worker_core = Arc::clone(&core);
            let worker_scope = scope.clone();
            detached_project_action(
                scope,
                notice_scope,
                operation,
                "config.edit",
                operation_message_kinds::CONFIG_SET,
                permit,
                transaction,
                async move {
                    preflight_terminal(&worker_scope)?;
                    worker_core
                        .update_project_editor(&worker_scope, &target, path, Some(value))
                        .await
                },
                project_edit_activity_status,
                |result, _| project_edit_message(result),
            )
            .await
        })
    }

    fn unset_project<'a>(
        &'a self,
        path: String,
        target: ProjectTarget,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, ProjectEditOutcome> {
        Box::pin(async move {
            let (core, scope) = match self.core_and_scope() {
                Ok(result) => result,
                Err(error) => return unadmitted(Err(error)),
            };
            let (permit, transaction) = match enter_editor(&core, &scope).await {
                Ok(admission) => admission,
                Err(error) => return unadmitted(Err(error)),
            };
            let path = match super::editor_read::parse_editor_path(&path) {
                Ok(path) => path,
                Err(error) => return unadmitted(Err(error)),
            };
            let operation = match issue_operation(&scope, source) {
                Ok(operation) => operation,
                Err(error) => return unadmitted(Err(error)),
            };
            let notice_scope = project_notice_scope(&scope, &target);
            let worker_core = Arc::clone(&core);
            let worker_scope = scope.clone();
            detached_project_action(
                scope,
                notice_scope,
                operation,
                "config.edit",
                operation_message_kinds::CONFIG_UNSET,
                permit,
                transaction,
                async move {
                    preflight_terminal(&worker_scope)?;
                    worker_core
                        .update_project_editor(&worker_scope, &target, path, None)
                        .await
                },
                project_edit_activity_status,
                |result, _| project_edit_message(result),
            )
            .await
        })
    }

    fn save_project<'a>(
        &'a self,
        confirmation: Option<SaveConfirmation>,
        target: ProjectTarget,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, ProjectSaveOutcome> {
        Box::pin(async move {
            let (core, scope) = match self.core_and_scope() {
                Ok(result) => result,
                Err(error) => return unadmitted(Err(error)),
            };
            let (permit, transaction) = match enter_editor(&core, &scope).await {
                Ok(admission) => admission,
                Err(error) => return unadmitted(Err(error)),
            };
            if let Some(confirmation) = confirmation {
                let operation = match issue_operation(&scope, source) {
                    Ok(operation) => operation,
                    Err(error) => return unadmitted(Err(error)),
                };
                let notice_scope = project_notice_scope(&scope, &target);
                let worker_core = Arc::clone(&core);
                let worker_scope = scope.clone();
                return detached_project_action(
                    scope,
                    notice_scope,
                    operation,
                    "config.save",
                    operation_message_kinds::CONFIG_SAVE,
                    permit,
                    transaction,
                    async move {
                        preflight_terminal(&worker_scope)?;
                        worker_core
                            .publish_project_save(
                                &worker_scope,
                                &target,
                                source,
                                crate::workspace::editor::ProjectSaveRequest::Confirm(confirmation),
                            )
                            .await
                    },
                    project_save_activity_status,
                    |result, _| project_save_message(result),
                )
                .await;
            }
            detached_project_save_plan(core, scope, target, permit, transaction, source).await
        })
    }
}


#[cfg(test)]
mod tests {
    use super::{detached_action, enter_editor, preflight_terminal, register_editor};
    use crate::{LoaderCore, ReloadPermit};
    use rcode_config_contract::{ConfigEditor, EditorError};
    use rcode_core::{
        ConfigDocument, ConfigReloadOutcome, ConfigReloadStatus, Scope, ScopeFilter,
    };
    use rcode_protocol::{
        topics, ActivityStatus, OperationContext, OperationIdIssuer, OperationSource,
    };
    use std::sync::Arc;

    #[test]
    fn editor_values_require_one_literal_toml_expression() {
        use super::parse_toml_value;

        assert_eq!(
            parse_toml_value("42").expect("integer is a TOML expression"),
            toml::Value::Integer(42)
        );
        assert!(matches!(
            parse_toml_value("42\nextra = 7"),
            Err(EditorError::InvalidInput)
        ));
        assert!(matches!(
            parse_toml_value(r#""!root""#),
            Err(EditorError::InvalidInput)
        ));
        assert!(matches!(
            parse_toml_value(r#"[{ nested = ["!command"] }]"#),
            Err(EditorError::InvalidInput)
        ));
        assert_eq!(
            parse_toml_value(r#"{ nested = '\!literal' }"#)
                .expect("escaped command marker remains literal"),
            toml::Value::Table(
                [(
                    "nested".to_string(),
                    toml::Value::String("\\!literal".to_string())
                )]
                .into_iter()
                .collect()
            )
        );
    }

    #[test]
    fn registered_editor_does_not_retain_loader_core_strongly() {
        let scope = Scope::new_root(ConfigDocument::new());
        let core = Arc::new(LoaderCore::new());
        register_editor(&scope, Arc::clone(&core)).expect("editor registration succeeds");
        assert_eq!(Arc::strong_count(&core), 1);
        assert!(scope.service::<dyn ConfigEditor>().is_some());
    }

    #[tokio::test]
    async fn service_rejects_nested_commands_before_action_admission() {
        let scope = Scope::new_root(ConfigDocument::new());
        let mut activity = scope
            .event_bus()
            .subscribe_observer(
                &topics::ACTIVITY_COMPLETED,
                ScopeFilter::Exact(scope.id()),
            )
            .expect("activity observer subscribes");
        let core = Arc::new(LoaderCore::new());
        crate::lock(&core.state).scope = Some(scope.clone());
        register_editor(&scope, Arc::clone(&core)).expect("editor registration succeeds");
        let editor = scope
            .require_service::<dyn ConfigEditor>()
            .expect("editor service is registered");
        let reply = editor
            .set(
                "foo.bar".to_string(),
                r#"{ nested = ["!command"] }"#.to_string(),
                OperationSource::Internal,
            )
            .await;
        assert!(reply.operation_id.is_none());
        assert!(matches!(reply.outcome, Err(EditorError::InvalidInput)));
        assert_eq!(crate::lock(&core.state).in_flight_reloads, 0);
        assert!(activity
            .drain_observer_snapshot()
            .expect("observer has an event queue")
            .is_empty());
    }

    #[tokio::test]
    async fn post_seal_call_is_cancelled_without_a_retained_scope() {
        let scope = Scope::new_root(ConfigDocument::new());
        let core = Arc::new(LoaderCore::new());
        crate::lock(&core.state).reload_gate_closed = true;
        register_editor(&scope, Arc::clone(&core)).expect("editor registration succeeds");
        let editor = scope
            .require_service::<dyn ConfigEditor>()
            .expect("editor service is registered");
        assert!(matches!(
            editor.status().await,
            Err(EditorError::Cancelled)
        ));
    }

    #[tokio::test]
    async fn force_cancel_while_waiting_for_transaction_is_rechecked() {
        let scope = Scope::new_root(ConfigDocument::new());
        let core = Arc::new(LoaderCore::new());
        let transaction = Arc::clone(&core.transaction).lock_owned().await;
        let waiting_core = Arc::clone(&core);
        let waiting_scope = scope.clone();
        let waiting = tokio::spawn(async move {
            enter_editor(&waiting_core, &waiting_scope).await
        });
        tokio::task::yield_now().await;
        assert_eq!(crate::lock(&core.state).in_flight_reloads, 1);
        scope.request_forced_shutdown();
        drop(transaction);
        assert!(matches!(waiting.await.unwrap(), Err(EditorError::Cancelled)));
        assert_eq!(crate::lock(&core.state).in_flight_reloads, 0);
    }

    #[tokio::test]
    async fn editor_admission_is_drained_and_sealed() {
        let scope = Scope::new_root(ConfigDocument::new());
        let core = Arc::new(LoaderCore::new());
        let (permit, transaction) = enter_editor(&core, &scope)
            .await
            .expect("editor operation is admitted");
        let draining_core = Arc::clone(&core);
        let drain = tokio::spawn(async move { draining_core.drain_observers().await });
        tokio::task::yield_now().await;
        {
            let state = crate::lock(&core.state);
            assert!(state.reload_gate_closed);
            assert_eq!(state.in_flight_reloads, 1);
        }
        drop(transaction);
        drop(permit);
        drain.await.expect("drain task completes");
        assert!(matches!(
            enter_editor(&core, &scope).await,
            Err(EditorError::Cancelled)
        ));
    }

    #[tokio::test]
    async fn terminal_observer_panic_preflight_is_value_free() {
        let (scope, authority) =
            Scope::new_root_with_config_source(ConfigDocument::new());
        scope
            .config_store()
            .register_observer("editor-test-panic", |_, _| panic!("private observer payload"))
            .expect("observer registers before freeze");
        scope
            .config_store()
            .freeze_startup()
            .expect("configuration store freezes");
        let mut candidate = scope.config().document().clone();
        candidate.insert("changed".to_string(), serde_json::Value::Bool(true));
        let error = authority
            .propose_reload(&scope, candidate)
            .await
            .expect_err("observer panic is terminal");
        assert!(matches!(error, rcode_core::CoreError::ConfigObserverPanicked { .. }));
        assert_eq!(
            preflight_terminal(&scope),
            Err(EditorError::TerminalObserverPanic {
                observer_id: "editor-test-panic",
                effective_version: 2,
            })
        );
    }

    #[tokio::test]
    async fn admitted_noop_attempts_one_value_free_activity_completion() {
        let scope = Scope::new_root(ConfigDocument::new());
        let mut events = scope
            .event_bus()
            .subscribe_observer(
                &topics::ACTIVITY_COMPLETED,
                ScopeFilter::Exact(scope.id()),
            )
            .expect("activity observer subscribes");
        let core = LoaderCore::new();
        let permit: ReloadPermit = core
            .admit_programmatic_reload()
            .expect("activity transaction is admitted");
        let transaction = Arc::clone(&core.transaction).lock_owned().await;
        let operation = OperationContext::new(
            OperationIdIssuer::new()
                .issue()
                .expect("operation ID is issued"),
        );
        let operation_id = operation.operation_id().clone();
        let result = detached_action(
            scope.clone(),
            operation,
            "config.edit",
            super::operation_message_kinds::CONFIG_SET,
            permit,
            transaction,
            async {
                Ok(rcode_config_contract::EditOutcome {
                    reload: ConfigReloadOutcome {
                        status: ConfigReloadStatus::Unchanged,
                        version: 1,
                        pending_paths: Vec::new(),
                    },
                })
            },
            super::edit_activity_status,
            super::edit_message,
        )
        .await;
        assert!(result.outcome.is_ok());
        let activity = events
            .drain_observer_snapshot()
            .expect("observer has an event queue");
        assert_eq!(activity.len(), 1);
        assert_eq!(activity[0].payload.kind, "config.edit");
        assert_eq!(activity[0].payload.status, ActivityStatus::NoOp);
        assert_eq!(activity[0].payload.operation_id, operation_id);
        assert!(activity[0].payload.session_id.is_none());
        assert!(activity[0]
            .payload
            .operation_id
            .as_str()
            .starts_with("op-"));
        assert!(events.drain_observer_snapshot().unwrap().is_empty());
    }


    #[tokio::test]
    async fn settled_success_is_not_relabelled_by_later_cancellation() {
        let scope = Scope::new_root(ConfigDocument::new());
        let mut events = scope
            .event_bus()
            .subscribe_observer(
                &topics::ACTIVITY_COMPLETED,
                ScopeFilter::Exact(scope.id()),
            )
            .expect("activity observer subscribes");
        let core = LoaderCore::new();
        let permit = core
            .admit_programmatic_reload()
            .expect("activity transaction is admitted");
        let transaction = Arc::clone(&core.transaction).lock_owned().await;
        let operation = OperationContext::new(
            OperationIdIssuer::new()
                .issue()
                .expect("operation ID is issued"),
        );
        let worker_scope = scope.clone();
        let result = detached_action(
            scope,
            operation,
            "config.edit",
            super::operation_message_kinds::CONFIG_SET,
            permit,
            transaction,
            async move {
                worker_scope.request_forced_shutdown();
                Ok::<(), EditorError>(())
            },
            |_| ActivityStatus::Succeeded,
            |_, _| "Configuration edit succeeded".to_string(),
        )
        .await;
        assert!(result.outcome.is_ok());
        let activity = events
            .drain_observer_snapshot()
            .expect("observer has an event queue");
        assert_eq!(activity.len(), 1);
        assert_eq!(activity[0].payload.status, ActivityStatus::Succeeded);
    }

    #[tokio::test]
    async fn dropping_caller_keeps_editor_guards_until_completion() {
        let scope = Scope::new_root(ConfigDocument::new());
        let mut events = scope
            .event_bus()
            .subscribe_observer(
                &topics::ACTIVITY_COMPLETED,
                ScopeFilter::Exact(scope.id()),
            )
            .expect("activity observer subscribes");
        let mut messages = scope
            .event_bus()
            .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("operation message observer subscribes");
        let core = Arc::new(LoaderCore::new());
        let permit = core
            .admit_programmatic_reload()
            .expect("activity transaction is admitted");
        let transaction = Arc::clone(&core.transaction).lock_owned().await;
        let operation = OperationContext::new(
            OperationIdIssuer::new()
                .issue()
                .expect("operation ID is issued"),
        );
        let (started_sender, started_receiver) = tokio::sync::oneshot::channel();
        let (release_sender, release_receiver) = tokio::sync::oneshot::channel();
        let caller = tokio::spawn(detached_action(
            scope,
            operation,
            "config.edit",
            super::operation_message_kinds::CONFIG_SET,
            permit,
            transaction,
            async move {
                started_sender.send(()).expect("caller is still attached");
                release_receiver
                    .await
                    .map_err(|_| EditorError::Cancelled)?;
                Ok::<(), EditorError>(())
            },
            |_| ActivityStatus::Succeeded,
            |_, _| "Configuration edit succeeded".to_string(),
        ));
        started_receiver
            .await
            .expect("detached owner started the mutation");
        caller.abort();
        let _ = caller.await;
        tokio::task::yield_now().await;
        assert_eq!(crate::lock(&core.state).in_flight_reloads, 1);
        release_sender.send(()).expect("detached owner remains alive");
        core.drain_observers().await;
        let activity = events
            .drain_observer_snapshot()
            .expect("observer has an event queue");
        assert_eq!(activity.len(), 1);
        assert_eq!(activity[0].payload.status, ActivityStatus::Succeeded);
        let published_messages = messages
            .drain_observer_snapshot()
            .expect("observer has an event queue");
        assert_eq!(published_messages.len(), 1);
        assert_eq!(published_messages[0].payload.kind, "config.set");
        assert_eq!(
            published_messages[0].payload.operation_id,
            Some(activity[0].payload.operation_id.clone())
        );
        assert!(messages.drain_observer_snapshot().unwrap().is_empty());
        assert!(events.drain_observer_snapshot().unwrap().is_empty());
        assert!(core.transaction.try_lock().is_ok());
    }

    #[tokio::test]
    async fn admitted_worker_panic_attempts_failure_activity() {
        let scope = Scope::new_root(ConfigDocument::new());
        let mut events = scope
            .event_bus()
            .subscribe_observer(
                &topics::ACTIVITY_COMPLETED,
                ScopeFilter::Exact(scope.id()),
            )
            .expect("activity observer subscribes");
        let core = LoaderCore::new();
        let permit = core
            .admit_programmatic_reload()
            .expect("activity transaction is admitted");
        let transaction = Arc::clone(&core.transaction).lock_owned().await;
        let operation = OperationContext::new(
            OperationIdIssuer::new()
                .issue()
                .expect("operation ID is issued"),
        );
        let result = detached_action(
            scope,
            operation,
            "config.edit",
            super::operation_message_kinds::CONFIG_SET,
            permit,
            transaction,
            async {
                let panic_work: fn() -> Result<(), EditorError> =
                    || panic!("private mutation payload");
                panic_work()
            },
            |_| ActivityStatus::Failed,
            |_, _| "Configuration edit failed".to_string(),
        )
        .await;
        assert_eq!(result.outcome, Err(EditorError::SaveFailed));
        let operation_id = result.operation_id.expect("admitted failure retains its ID");
        let events = events
            .drain_observer_snapshot()
            .expect("observer has an event queue");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].payload.status, ActivityStatus::Failed);
        assert_eq!(events[0].payload.operation_id, operation_id);
        assert!(events[0].payload.session_id.is_none());
    }

    #[derive(Default)]
    struct NoticeWorkspaceScopes {
        directories: std::sync::Mutex<
            std::collections::HashMap<String, Scope>,
        >,
    }

    impl rcode_protocol::WorkspaceScopes for NoticeWorkspaceScopes {
        fn workspace_for_session(
            &self,
            _session_id: &rcode_protocol::SessionId,
            _session_scope: rcode_core::ScopeId,
        ) -> Option<Scope> {
            None
        }

        fn workspace_for_directory(&self, canonical_cwd: &str) -> Option<Scope> {
            self.directories
                .lock()
                .unwrap()
                .get(canonical_cwd)
                .cloned()
        }
    }

    fn notice_project_target(cwd: &str) -> rcode_config_contract::ProjectTarget {
        rcode_config_contract::ProjectTarget {
            canonical_cwd: cwd.into(),
            file: rcode_config_contract::ProjectFile::Shared,
        }
    }

    async fn run_ws_notice_edit(
        root: &Scope,
        notice_scope: Option<Scope>,
        cwd: &str,
    ) -> rcode_config_contract::EditorReply<rcode_config_contract::ProjectEditOutcome> {
        let core = LoaderCore::new();
        let permit = core
            .admit_programmatic_reload()
            .expect("notice action permit is admitted");
        let transaction = std::sync::Arc::clone(&core.transaction)
            .lock_owned()
            .await;
        let operation = OperationContext::new(
            OperationIdIssuer::new()
                .issue()
                .expect("operation ID is issued"),
        );
        let outcome_cwd = std::path::PathBuf::from(cwd);
        super::detached_project_action(
            root.clone(),
            notice_scope,
            operation,
            "config.edit",
            super::operation_message_kinds::CONFIG_SET,
            permit,
            transaction,
            async move {
                Ok(rcode_config_contract::ProjectEditOutcome {
                    canonical_cwd: outcome_cwd,
                    file: rcode_config_contract::ProjectFile::Shared,
                    revision: 42,
                })
            },
            super::project_edit_activity_status,
            |result, _| super::project_edit_message(result),
        )
        .await
    }

    fn notice_observers(
        root: &Scope,
        scope_id: rcode_core::ScopeId,
    ) -> (
        rcode_core::EventReceiver<rcode_protocol::OperationMessage>,
        rcode_core::EventReceiver<rcode_protocol::ActivityCompletedEvent>,
    ) {
        (
            root.event_bus()
                .subscribe_observer(
                    &topics::OPERATION_MESSAGE,
                    ScopeFilter::Exact(scope_id),
                )
                .expect("operation message observer subscribes"),
            root.event_bus()
                .subscribe_observer(
                    &topics::ACTIVITY_COMPLETED,
                    ScopeFilter::Exact(scope_id),
                )
                .expect("activity observer subscribes"),
        )
    }

    /// CFG-ACC-31, CTR-EVT-02/03, PROTO-API-06: bound project notices reach only `ws`.
    #[tokio::test]
    async fn ws_notice_bound_project_pair_routes_only_to_bound_workspace() {
        let root = Scope::new_root(ConfigDocument::new());
        let ws1 = root.fork();
        let ws2 = root.fork();
        let scopes = Arc::new(NoticeWorkspaceScopes::default());
        scopes
            .directories
            .lock()
            .unwrap()
            .insert("/ws-one".to_string(), ws1.clone());
        let service: Arc<dyn rcode_protocol::WorkspaceScopes> = scopes;
        root.register_service::<dyn rcode_protocol::WorkspaceScopes>(service)
            .expect("WorkspaceScopes registers once");

        let (mut root_msg, mut root_act) = notice_observers(&root, root.id());
        let (mut ws1_msg, mut ws1_act) = notice_observers(&root, ws1.id());
        let (mut ws2_msg, mut ws2_act) = notice_observers(&root, ws2.id());

        let target = notice_project_target("/ws-one");
        let notice_scope = super::project_notice_scope(&root, &target);
        assert_eq!(
            notice_scope.as_ref().map(Scope::id),
            Some(ws1.id()),
            "exact canonical target resolves its bound Workspace Scope"
        );
        let reply = run_ws_notice_edit(&root, notice_scope, "/ws-one").await;
        assert!(reply.operation_id.is_some());
        assert_eq!(reply.outcome.unwrap().revision, 42);

        let messages = ws1_msg.drain_observer_snapshot().unwrap();
        let activities = ws1_act.drain_observer_snapshot().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(activities.len(), 1);
        assert_eq!(messages[0].scope_id, ws1.id());
        assert_eq!(activities[0].scope_id, ws1.id());
        assert_eq!(
            messages[0].scope_lineage.as_ref(),
            [root.id(), ws1.id()].as_slice()
        );
        assert_eq!(
            activities[0].scope_lineage.as_ref(),
            [root.id(), ws1.id()].as_slice()
        );
        assert_eq!(messages[0].payload.kind, "config.set");
        assert_eq!(activities[0].payload.status, ActivityStatus::Succeeded);
        assert!(!messages[0].payload.content.contains("/ws-one"));

        for drained in [
            root_msg.drain_observer_snapshot().unwrap().len(),
            root_act.drain_observer_snapshot().unwrap().len(),
            ws2_msg.drain_observer_snapshot().unwrap().len(),
            ws2_act.drain_observer_snapshot().unwrap().len(),
        ] {
            assert_eq!(drained, 0, "root and sibling workspace receive no notice");
        }
    }

    /// CFG-ACC-31 (2): admission captures `ws`; later re-bind never retargets the notice.
    #[tokio::test]
    async fn ws_notice_rebind_never_retargets_captured_admission_scope() {
        let root = Scope::new_root(ConfigDocument::new());
        let retired_ws = root.fork();
        let rebound_ws = root.fork();
        let scopes = Arc::new(NoticeWorkspaceScopes::default());
        scopes
            .directories
            .lock()
            .unwrap()
            .insert("/ws-one".to_string(), retired_ws.clone());
        let service: Arc<dyn rcode_protocol::WorkspaceScopes> = scopes.clone();
        root.register_service::<dyn rcode_protocol::WorkspaceScopes>(service)
            .expect("WorkspaceScopes registers once");

        let target = notice_project_target("/ws-one");
        let captured = super::project_notice_scope(&root, &target);
        assert_eq!(captured.as_ref().map(Scope::id), Some(retired_ws.id()));
        // Last release removes the old entry and re-bind mints a fresh ScopeId before settle.
        scopes
            .directories
            .lock()
            .unwrap()
            .insert("/ws-one".to_string(), rebound_ws.clone());
        assert_eq!(
            super::project_notice_scope(&root, &target).map(|ws| ws.id()),
            Some(rebound_ws.id()),
            "lookup now resolves the rebound generation"
        );

        let (mut old_msg, mut old_act) = notice_observers(&root, retired_ws.id());
        let (mut new_msg, mut new_act) = notice_observers(&root, rebound_ws.id());
        let (mut root_msg, mut root_act) = notice_observers(&root, root.id());
        let reply = run_ws_notice_edit(&root, captured, "/ws-one").await;
        assert!(reply.outcome.is_ok());

        let old_messages = old_msg.drain_observer_snapshot().unwrap();
        let old_activities = old_act.drain_observer_snapshot().unwrap();
        assert_eq!(old_messages.len(), 1);
        assert_eq!(old_activities.len(), 1);
        assert_eq!(old_messages[0].scope_id, retired_ws.id());
        assert_eq!(new_msg.drain_observer_snapshot().unwrap().len(), 0);
        assert_eq!(new_act.drain_observer_snapshot().unwrap().len(), 0);
        assert_eq!(root_msg.drain_observer_snapshot().unwrap().len(), 0);
        assert_eq!(root_act.drain_observer_snapshot().unwrap().len(), 0);
    }

    /// CFG-ACC-31 (3), PROTO-API-12: unbound `None`/absent service skips bus with no fallback.
    #[tokio::test]
    async fn ws_notice_unbound_and_missing_service_skip_without_root_fallback() {
        let root = Scope::new_root(ConfigDocument::new());
        let sibling = root.fork();
        let target = notice_project_target("/unbound");
        assert!(super::project_notice_scope(&root, &target).is_none());
        let (mut root_msg, mut root_act) = notice_observers(&root, root.id());
        let (mut sib_msg, mut sib_act) = notice_observers(&root, sibling.id());

        let missing_reply = run_ws_notice_edit(&root, None, "/unbound").await;
        assert_eq!(missing_reply.outcome.unwrap().revision, 42);

        let scopes = Arc::new(NoticeWorkspaceScopes::default());
        scopes
            .directories
            .lock()
            .unwrap()
            .insert("/other".to_string(), sibling.clone());
        let service: Arc<dyn rcode_protocol::WorkspaceScopes> = scopes;
        root.register_service::<dyn rcode_protocol::WorkspaceScopes>(service)
            .expect("WorkspaceScopes registers once");
        let none_scope = super::project_notice_scope(&root, &target);
        assert!(none_scope.is_none());
        let none_reply = run_ws_notice_edit(&root, none_scope, "/unbound").await;
        assert_eq!(none_reply.outcome.unwrap().revision, 42);

        for drained in [
            root_msg.drain_observer_snapshot().unwrap().len(),
            root_act.drain_observer_snapshot().unwrap().len(),
            sib_msg.drain_observer_snapshot().unwrap().len(),
            sib_act.drain_observer_snapshot().unwrap().len(),
        ] {
            assert_eq!(drained, 0, "unbound target never downgrades to root/global");
        }
    }

    /// CFG-ACC-31 (4), CTR-EVT-02/03: genuinely global mutations stay on root `Scope`.
    #[tokio::test]
    async fn ws_notice_global_action_stays_root_published() {
        let root = Scope::new_root(ConfigDocument::new());
        let ws = root.fork();
        let (mut root_msg, mut root_act) = notice_observers(&root, root.id());
        let (mut ws_msg, mut ws_act) = notice_observers(&root, ws.id());
        let core = LoaderCore::new();
        let permit: ReloadPermit = core.admit_programmatic_reload().unwrap();
        let transaction = std::sync::Arc::clone(&core.transaction)
            .lock_owned()
            .await;
        let operation = OperationContext::new(
            OperationIdIssuer::new().issue().expect("operation ID"),
        );
        let reply = detached_action(
            root.clone(),
            operation,
            "config.edit",
            super::operation_message_kinds::CONFIG_SET,
            permit,
            transaction,
            async {
                Ok(rcode_config_contract::EditOutcome {
                    reload: ConfigReloadOutcome {
                        status: ConfigReloadStatus::Unchanged,
                        version: 1,
                        pending_paths: Vec::new(),
                    },
                })
            },
            super::edit_activity_status,
            super::edit_message,
        )
        .await;
        assert!(reply.outcome.is_ok());
        assert_eq!(root_msg.drain_observer_snapshot().unwrap().len(), 1);
        assert_eq!(root_act.drain_observer_snapshot().unwrap().len(), 1);
        assert_eq!(ws_msg.drain_observer_snapshot().unwrap().len(), 0);
        assert_eq!(ws_act.drain_observer_snapshot().unwrap().len(), 0);
    }

    /// CQC-API-03, CQC-ACC-22: SavedUnpublished has no revision and explicit do-not-retry.
    #[tokio::test]
    async fn ws_notice_saved_unpublished_receipt_status_and_message() {
        let unpublished = Ok(rcode_config_contract::ProjectSaveOutcome::SavedUnpublished {
            entry_count: 3,
            saved_but_masked: 1,
        });
        assert_eq!(
            super::project_save_activity_status(&unpublished),
            ActivityStatus::Partial
        );
        let summary = super::project_save_message(&unpublished);
        assert!(summary.contains("3 entries"));
        assert!(summary.contains("1 remain masked"));
        assert!(summary.contains("no new workspace revision"));
        assert!(summary.contains("do not retry automatically"));
        assert!(!summary.contains("/ws-one"));

        let root = Scope::new_root(ConfigDocument::new());
        let ws = root.fork();
        let (mut ws_msg, mut ws_act) = notice_observers(&root, ws.id());
        let core = LoaderCore::new();
        let permit = core.admit_programmatic_reload().unwrap();
        let transaction = std::sync::Arc::clone(&core.transaction)
            .lock_owned()
            .await;
        let operation = OperationContext::new(
            OperationIdIssuer::new().issue().expect("operation ID"),
        );
        let reply = super::detached_project_action(
            root.clone(),
            Some(ws.clone()),
            operation,
            "config.save",
            super::operation_message_kinds::CONFIG_SAVE,
            permit,
            transaction,
            async move { unpublished },
            super::project_save_activity_status,
            |result, _| super::project_save_message(result),
        )
        .await;
        assert!(matches!(
            reply.outcome,
            Ok(rcode_config_contract::ProjectSaveOutcome::SavedUnpublished { .. })
        ));
        let messages = ws_msg.drain_observer_snapshot().unwrap();
        let activities = ws_act.drain_observer_snapshot().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(activities.len(), 1);
        assert_eq!(messages[0].scope_id, ws.id());
        assert_eq!(activities[0].scope_id, ws.id());
        assert_eq!(messages[0].payload.status, ActivityStatus::Partial);
        assert_eq!(activities[0].payload.status, ActivityStatus::Partial);
        assert_eq!(messages[0].payload.content, summary);
    }
}
