//! `TOOL-ACC-04`: subagent completion-status mapping, bounded output, and error-hook behavior.
//!
//! CTR-INV-07: isolated scopes, mock spawner, unique temp dirs, and no global state.

mod common;

use common::{call, caller, execute, init, section_with, SpawnerMock};
use rcode_core::{BoxFuture, ConfigDocument, CoreResult, Extension, HookOutcome, Scope, StateKey};
use rcode_protocol::{
    hooks, AgentId, SubagentResult, SubagentSpawner, TokenUsage, ToolErrorHookPayload,
    TurnCompletionStatus,
};
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use tempfile::TempDir;

const SUBAGENT_ERRORS: StateKey<usize> = StateKey::new("test.subagent.errors");

fn count_subagent_error<'a>(
    scope: &'a Scope,
    _payload: &'a mut ToolErrorHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let _ = scope.update_local(&SUBAGENT_ERRORS, |count| *count += 1);
        Ok(HookOutcome::Continue)
    })
}

fn preset(spawner: &SpawnerMock, status: TurnCompletionStatus, output: impl Into<String>) {
    *spawner.result.lock().expect("spawner result lock") = Some(SubagentResult {
        child_agent_id: AgentId::new("child-1"),
        status,
        output: output.into(),
        total_usage: TokenUsage::default(),
    });
}

async fn setup(
    max_output_bytes: usize,
) -> (TempDir, Scope, Arc<SpawnerMock>, Arc<dyn Extension>) {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({ "max_output_bytes": max_output_bytes }),
    )));
    let spawner = Arc::new(SpawnerMock::default());
    let service: Arc<dyn SubagentSpawner> = spawner.clone();
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, count_subagent_error)
        .expect("on_error hook registration");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;
    (temp, root, spawner, extension)
}

#[tokio::test]
async fn spawn_subagent_forwards_the_captured_policy_snapshot() {
    let (_temp, root, spawner, _extension) = setup(4_096).await;
    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);

    let results = execute(
        &caller,
        vec![call("1", "spawn_subagent", json!({ "task": "delegate" }))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);

    let captured = spawner
        .captured_policy
        .lock()
        .expect("captured policy lock")
        .clone()
        .expect("spawner invoked");
    let captured = captured.expect("Some captured policy forwarded");
    assert_eq!(captured, common::workspace_policy(&root));
}

#[tokio::test]
async fn default_dot_root_config_forwards_the_captured_policy_snapshot() {
    // `ConfigDocument::new()` leaves `tool_runtime` at `ToolRuntimeConfig::default()`:
    // `workspace_root = "."`. `canonicalize(".")` resolves the process CWD without mutating it
    // (CTR-INV-07), so this path is CWD-independent and touches no global state.
    let root = Scope::new_root(ConfigDocument::new());
    let spawner = Arc::new(SpawnerMock::default());
    let service: Arc<dyn SubagentSpawner> = spawner.clone();
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, count_subagent_error)
        .expect("on_error hook registration");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;

    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);

    let results = execute(
        &caller,
        vec![call(
            "1",
            "spawn_subagent",
            json!({ "task": "delegate default dot root" }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);

    let captured = spawner
        .captured_policy
        .lock()
        .expect("captured policy lock")
        .clone()
        .expect("spawner invoked");
    let captured = captured.expect("Some captured policy forwarded");
    assert_eq!(captured.workspace_root, PathBuf::from("."));
    assert_eq!(captured, common::workspace_policy(&root));
}

#[tokio::test]
async fn subagent_statuses_map_to_success_or_error_and_preserve_the_status() {
    let (_temp, root, spawner, _extension) = setup(4_096).await;
    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);

    let cases = [
        (TurnCompletionStatus::Completed, false, "completed"),
        (TurnCompletionStatus::ShortCircuited, false, "short_circuited"),
        (TurnCompletionStatus::Cancelled, true, "cancelled"),
        (TurnCompletionStatus::Failed, true, "failed"),
        (TurnCompletionStatus::MaxIterationsReached, true, "max_iterations_reached"),
    ];

    let mut expected_errors = 0_usize;
    for (index, (status, expects_error, label)) in cases.into_iter().enumerate() {
        preset(&spawner, status, format!("child output {index}"));
        let call_id = format!("call-{index}");
        let results = execute(
            &caller,
            vec![call(
                &call_id,
                "spawn_subagent",
                json!({ "task": "inspect the workspace" }),
            )],
        )
        .await;

        let result = &results[0];
        assert_eq!(result.is_error, expects_error, "{}", result.output);
        assert!(!result.truncated, "{}", result.output);
        assert!(
            result.output.contains(&format!("subagent status: {label}")),
            "{}",
            result.output
        );
        assert!(
            result.output.contains(&format!("child output {index}")),
            "{}",
            result.output
        );

        if expects_error {
            expected_errors += 1;
        }
        assert_eq!(
            caller
                .get_local(&SUBAGENT_ERRORS)
                .expect("error state type")
                .expect("error state recorded"),
            expected_errors,
            "unexpected tool.on_error count after status {status:?}"
        );
    }

    assert_eq!(expected_errors, 3);
}

#[tokio::test]
async fn oversized_subagent_output_is_truncated_for_success_and_error() {
    // 256 is the minimum permitted cap; the mandatory status text must still survive.
    let (_temp, root, spawner, _extension) = setup(256).await;
    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);

    preset(&spawner, TurnCompletionStatus::Completed, "y".repeat(1_000));
    let results = execute(
        &caller,
        vec![call("1", "spawn_subagent", json!({ "task": "large success" }))],
    )
    .await;
    let result = &results[0];
    assert!(!result.is_error, "{}", result.output);
    assert!(result.truncated, "{}", result.output);
    assert_eq!(result.output.len(), 256);
    assert!(
        result.output.contains("subagent status: completed"),
        "{}",
        result.output
    );
    assert_eq!(
        caller
            .get_local(&SUBAGENT_ERRORS)
            .expect("error state type")
            .expect("error state recorded"),
        0
    );

    preset(&spawner, TurnCompletionStatus::Failed, "z".repeat(1_000));
    let results = execute(
        &caller,
        vec![call("2", "spawn_subagent", json!({ "task": "large failure" }))],
    )
    .await;
    let result = &results[0];
    assert!(result.is_error, "{}", result.output);
    assert!(result.truncated, "{}", result.output);
    assert_eq!(result.output.len(), 256);
    assert!(
        result.output.contains("subagent status: failed"),
        "{}",
        result.output
    );
    assert_eq!(
        caller
            .get_local(&SUBAGENT_ERRORS)
            .expect("error state type")
            .expect("error state recorded"),
        1
    );
}
