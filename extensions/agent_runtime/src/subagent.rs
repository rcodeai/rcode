//! Hierarchical, tree-supervised `dyn SubagentSpawner` implementation.
//!
//! Each subagent forks an `AgentContext Scope` from its caller, gets its own bounded mailbox, a
//! depth/concurrency-checked slot, a monotonically narrowed tool allowlist, and a workspace policy
//! derived from the trusted parent through `WorkspacePolicy::narrow` (never widened).
//!
//! Spec: AGT-API-05, AGT-ACC-03, AGT-EXC-05, AGT-DEC-03, PROTO-API-06

use crate::config::read_config_snapshot;
use crate::lease::SESSION_LEASE;
use crate::runtime::RuntimeCore;
use crate::turn::TurnOutcome;
use crate::util::{lock_or_recover, now_ms};
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, HookOutcome, Scope};
use rcode_protocol::hooks;
use rcode_protocol::keys;
use rcode_protocol::topics;
use rcode_protocol::{
    AgentContextState, AgentId, AgentMailbox, ContextMode, SubagentCompletedEvent,
    SubagentResult, SubagentResultHookPayload, SubagentSpawnHookPayload, SubagentSpawner,
    SubagentSpec, TurnCompletionStatus, TurnId, TurnState, WorkspacePolicy,
};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

#[async_trait]
impl SubagentSpawner for RuntimeCore {
    async fn run_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        self.spawn_subagent(parent_scope, captured_policy, spec).await
    }

    async fn run_subagents_parallel(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        specs: Vec<SubagentSpec>,
    ) -> CoreResult<Vec<SubagentResult>> {
        // Each run is independent; the shared per-session permit pool enforces the quota.
        // Results are returned in input order.
        let runs = specs
            .into_iter()
            .map(|spec| self.spawn_subagent(parent_scope, captured_policy, spec));
        let results = futures_util::future::join_all(runs).await;
        let mut collected = Vec::with_capacity(results.len());
        for result in results {
            collected.push(result?);
        }
        Ok(collected)
    }
}

impl RuntimeCore {
    async fn spawn_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        let parent = parent_scope
            .get_inherited(&keys::AGENT_CONTEXT)?
            .ok_or_else(|| {
                CoreError::Config(
                    "subagent spawn requires an inherited agent context scope".to_string(),
                )
            })?;
        let session = {
            let sessions = lock_or_recover(&self.sessions);
            sessions.get(&parent.session_id).cloned().ok_or_else(|| {
                CoreError::Config(format!(
                    "subagent spawn rejected: session '{}' is not active",
                    parent.session_id.0
                ))
            })?
        };
        let config = read_config_snapshot(&parent_scope.config())?;
        // Nested work never acquires its own lease: it must run under the spawning turn's handle
        // (`AGT-API-07`, `PROTO-INV-04`).
        let lease = parent_scope
            .get_inherited(&SESSION_LEASE)?
            .ok_or_else(|| {
                CoreError::Config(
                    "subagent spawn requires an active turn session lease".to_string(),
                )
            })?;

        let child_depth = parent.depth.checked_add(1).ok_or(CoreError::LimitExceeded {
            resource: "subagent_depth".to_string(),
            limit: config.max_subagent_depth as usize,
        })?;
        if child_depth > config.max_subagent_depth {
            return Err(CoreError::LimitExceeded {
                resource: "subagent_depth".to_string(),
                limit: config.max_subagent_depth as usize,
            });
        }

        // FailFast gate: hooks may narrow the request or deny the spawn cleanly.
        let mut spawn_payload = SubagentSpawnHookPayload {
            request: spec,
            deny_reason: None,
        };
        let mut spec = match parent_scope
            .hooks()
            .trigger(
                &hooks::AGENT_BEFORE_SUBAGENT_SPAWN,
                parent_scope,
                &mut spawn_payload,
            )
            .await
        {
            Ok(HookOutcome::Continue) => spawn_payload.request,
            Ok(HookOutcome::ShortCircuit) => {
                let reason = spawn_payload
                    .deny_reason
                    .unwrap_or_else(|| "subagent spawn denied by hook".to_string());
                return Err(CoreError::Config(reason));
            }
            Err(error) => return Err(error),
        };

        // Monotonic narrowing: a child can never gain tools its parent could not use.
        let allowed_tools =
            narrow_tool_allowlist(parent.allowed_tools.as_deref(), spec.allowed_tools.take())?;
        // Derive a strictly narrower workspace policy: a supplied captured snapshot is frozen and
        // authoritative; otherwise fall back to the live inherited `parent_scope` policy. Absent
        // both, the child simply has no policy (`AGT-API-05`, `PROTO-INV-02`).
        let child_policy = match captured_policy {
            Some(parent_policy) => narrow_child_workspace_policy(parent_policy)?,
            None => match parent_scope.get_inherited(&keys::WORKSPACE_POLICY)? {
                Some(parent_policy) => narrow_child_workspace_policy(&parent_policy)?,
                None => None,
            },
        };

        // One shared per-session permit pool (`AGT-API-05`, `AGT-ACC-03`, `AGT-DEC-03`).
        // A main-agent spawn waits without holding a permit; a nested spawn must never wait while
        // its parent holds one, so it fails fast when the session quota is saturated.
        if parent_scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let permit = if parent.depth == 0 {
            let mut wakeup = session.quota.subscribe();
            loop {
                if let Some(permit) = session.quota.try_acquire() {
                    if parent_scope.cancellation().is_cancelled() {
                        drop(permit);
                        return Err(CoreError::Cancelled);
                    }
                    break permit;
                }
                tokio::select! {
                    biased;
                    _ = parent_scope.cancellation().cancelled() => {
                        return Err(CoreError::Cancelled)
                    }
                    changed = wakeup.changed() => {
                        if changed.is_err() {
                            return Err(CoreError::Cancelled);
                        }
                    }
                }
            }
        } else {
            let limit = session.quota.limit();
            session.quota.try_acquire().ok_or_else(|| CoreError::LimitExceeded {
                resource: "concurrent_subagents".to_string(),
                limit,
            })?
        };

        let child_agent_id = AgentId::new(format!("agent-{}", Uuid::new_v4()));
        let child_scope = parent_scope.fork();
        let child_mailbox = Arc::new(AgentMailbox::new(config.mailbox_capacity));
        let child_context = AgentContextState {
            session_id: parent.session_id.clone(),
            agent_id: child_agent_id.clone(),
            parent_agent_id: Some(parent.agent_id.clone()),
            depth: child_depth,
            context_mode: spec.context_mode,
            allowed_tools: allowed_tools.clone(),
        };
        child_scope.set_local(&keys::AGENT_CONTEXT, child_context.clone());
        child_scope.set_local(&keys::AGENT_MAILBOX, Arc::clone(&child_mailbox));
        // Carry the same handle explicitly into the child scope; the child never re-acquires it.
        child_scope.set_local(&SESSION_LEASE, Arc::clone(&lease));
        if let Some(policy) = &child_policy {
            child_scope.set_local(&keys::WORKSPACE_POLICY, policy.clone());
        }
        if let Some(artifacts) = parent_scope.get_inherited(&keys::SHARED_ARTIFACTS)? {
            child_scope.set_local(&keys::SHARED_ARTIFACTS, artifacts);
        }

        if matches!(spec.context_mode, ContextMode::ForkedSnapshot) {
            lease
                .fork_messages(&parent.agent_id, &child_agent_id)
                .await?;
        }

        self.register_agent_mailbox(&parent.session_id, &child_agent_id, &child_mailbox);
        self.publish_logged(
            &child_scope,
            &topics::AGENT_SUBAGENT_SPAWNED,
            rcode_protocol::SubagentSpawnedEvent {
                session_id: parent.session_id.clone(),
                parent_agent_id: parent.agent_id.clone(),
                child_agent_id: child_agent_id.clone(),
                depth: child_depth,
                context_mode: spec.context_mode,
                task_summary: task_summary(&spec.task),
            },
        )
        .await;

        let turn_scope = child_scope.fork_pinned();
        let turn_id = TurnId::new(format!("turn-{}", Uuid::new_v4()));
        let provider = spec
            .provider_override
            .clone()
            .unwrap_or_else(|| config.default_provider.clone());
        let model = spec
            .model_override
            .clone()
            .unwrap_or_else(|| config.default_model.clone());
        let system_prompt = spec
            .system_prompt_override
            .clone()
            .or_else(|| config.system_prompt.clone());
        let max_iterations = spec.max_iterations.map_or(config.max_tool_iterations, |requested| {
            requested.clamp(1, config.max_tool_iterations.max(1))
        });
        turn_scope.set_local(
            &keys::TURN_STATE,
            TurnState {
                session_id: parent.session_id.clone(),
                agent_id: child_agent_id.clone(),
                turn_id: turn_id.clone(),
                iteration: 0,
                provider: provider.clone(),
                model: model.clone(),
                started_at_ms: now_ms(),
            },
        );

        let run = self.execute_subagent_turn(
            &turn_scope,
            &session,
            &child_context,
            &config,
            &turn_id,
            &spec.task,
            system_prompt,
            provider,
            model,
            max_iterations,
            &lease,
        );
        let outcome = match spec.timeout_ms {
            Some(timeout_ms) => {
                match tokio::time::timeout(Duration::from_millis(timeout_ms), run).await {
                    Ok(outcome) => outcome,
                    Err(_) => TurnOutcome::failed(format!(
                        "subagent timed out after {timeout_ms}ms"
                    )),
                }
            }
            None => run.await,
        };

        self.unregister_agent_mailbox(&parent.session_id, &child_agent_id);

        let mut result = SubagentResult {
            child_agent_id: child_agent_id.clone(),
            status: outcome.status,
            output: subagent_output(&outcome),
            total_usage: outcome.total_usage,
        };
        let mut payload = SubagentResultHookPayload {
            result: result.clone(),
        };
        if let Err(error) = parent_scope
            .hooks()
            .trigger(
                &hooks::AGENT_AFTER_SUBAGENT_COMPLETE,
                parent_scope,
                &mut payload,
            )
            .await
        {
            tracing::warn!(%error, "agent.after_subagent_complete hook chain failed");
        }
        result = payload.result;

        self.publish_logged(
            &child_scope,
            &topics::AGENT_SUBAGENT_COMPLETED,
            SubagentCompletedEvent {
                session_id: parent.session_id.clone(),
                parent_agent_id: parent.agent_id.clone(),
                child_agent_id,
                status: result.status,
                output: result.output.clone(),
                total_usage: result.total_usage,
            },
        )
        .await;

        drop(permit);
        Ok(result)
    }
}

fn subagent_output(outcome: &TurnOutcome) -> String {
    match outcome.status {
        TurnCompletionStatus::Completed
        | TurnCompletionStatus::ShortCircuited
        | TurnCompletionStatus::MaxIterationsReached => {
            outcome.final_content.clone().unwrap_or_default()
        }
        TurnCompletionStatus::Cancelled | TurnCompletionStatus::Failed => {
            outcome.error.clone().unwrap_or_default()
        }
    }
}

fn task_summary(task: &str) -> String {
    task.chars().take(200).collect()
}

/// Intersects the parent's effective tool allowlist with the request, rejecting widening.
fn narrow_tool_allowlist(
    parent: Option<&[String]>,
    requested: Option<Vec<String>>,
) -> CoreResult<Option<Vec<String>>> {
    match (parent, requested) {
        (None, None) => Ok(None),
        (None, Some(requested)) => Ok(Some(dedupe(requested))),
        (Some(parent), None) => Ok(Some(dedupe(parent.to_vec()))),
        (Some(parent), Some(requested)) => {
            if let Some(widened) = requested
                .iter()
                .find(|name| !parent.iter().any(|allowed| allowed == *name))
            {
                return Err(CoreError::Config(format!(
                    "subagent allowed_tools must be a subset of the parent allowlist; \
                     '{widened}' is not permitted"
                )));
            }
            let mut allowed = Vec::with_capacity(requested.len());
            for name in parent {
                if requested.contains(name) && !allowed.contains(name) {
                    allowed.push(name.clone());
                }
            }
            Ok(Some(allowed))
        }
    }
}

fn dedupe(names: Vec<String>) -> Vec<String> {
    let mut unique = Vec::with_capacity(names.len());
    for name in names {
        if !unique.contains(&name) {
            unique.push(name);
        }
    }
    unique
}

/// Narrows the child policy from the trusted parent via `WorkspacePolicy::narrow`, which appends
/// the parent's own root to the inherited ancestor chain.
///
/// A parent root that normalizes to the current directory (`.`, `./`, or empty) cannot be narrowed
/// in place: `WorkspacePolicy::narrow` rejects a same-current-directory child root as escaping.
/// The trusted parent policy is therefore preserved unchanged (`parent.clone()`) and returned as a
/// concrete `Some` so the caller installs it explicitly on the child scope. This keeps a supplied
/// captured snapshot authoritative instead of falling back to a different live inherited policy,
/// and for the `None` fallback it still preserves the inherited policy explicitly rather than
/// widening it (inheritance never widens; `AGT-API-05`, `AGT-EXC-05`, `PROTO-INV-02`).
fn narrow_child_workspace_policy(
    parent: &WorkspacePolicy,
) -> CoreResult<Option<WorkspacePolicy>> {
    if is_current_directory_root(&parent.workspace_root) {
        return Ok(Some(parent.clone()));
    }
    let requested = WorkspacePolicy {
        ancestor_roots: Arc::from(Vec::<PathBuf>::new()),
        workspace_root: parent.workspace_root.clone(),
        default_timeout_ms: parent.default_timeout_ms,
        max_output_bytes: parent.max_output_bytes,
        allowed_commands: parent.allowed_commands.clone(),
    };
    parent.narrow(&requested).map(Some)
}

fn is_current_directory_root(path: &Path) -> bool {
    path.as_os_str().is_empty()
        || path
            .components()
            .all(|component| matches!(component, Component::CurDir))
}
