//! Recovery contract tests for `PROTO-API-06` agent recovery records and helpers.

use rcode_protocol::*;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;

const DIGEST_ONE: &str = "abababababababababababababababababababababababababababababababab";

fn model() -> ModelSpec {
    ModelSpec {
        provider: "openai".to_string(),
        model: "gpt-4o".to_string(),
        thinking_level: Some(ThinkingLevel::High),
    }
}

fn child_anchor(session_id: &SessionId, agent_id: &AgentId) -> TurnDisplayAnchor {
    TurnDisplayAnchor {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: TurnId::new("turn-original"),
        record_id: "child-record-1".to_string(),
        root_record_id: "root-record-0".to_string(),
        parent_record_id: Some("parent-record-0".to_string()),
        parent_agent_id: Some(AgentId::new("agent-parent")),
        kind: TurnDisplayAnchorKind::ExecutionInput,
        root_reply_ordinal: None,
        interval_index: None,
    }
}

fn child_recovery() -> AgentRecovery {
    let session_id = SessionId::new("session-1");
    let agent_id = AgentId::new("agent-child");
    AgentRecovery {
        version: AGENT_RECOVERY_VERSION,
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        launch_kind: AgentLaunchKind::Builtin,
        parent_agent_id: Some(AgentId::new("agent-parent")),
        depth: 1,
        context_mode: ContextMode::SharedWorkspace,
        role: Some("writer".to_string()),
        settings: AgentRecoverySettings {
            system_prompt: Some("write precisely".to_string()),
            models: AgentModelSettings {
                candidates: vec![model()],
            },
            temperature: Some(FiniteTemperature::new(0.25).expect("finite temperature")),
            max_tokens: Some(2048),
            request_timeout_ms: 45_000,
            streaming_timeout_ms: Some(90_000),
            max_retries: 3,
            tool_batch_timeout_ms: 90_000,
        },
        ceiling: AgentRecoveryCeiling {
            allowed_tools: Some(vec!["read_file".to_string(), "write_file".to_string()]),
            max_iterations: 8,
            timeout_ms: Some(60_000),
            workspace_policy: Some(WorkspaceCeiling {
                ancestor_roots: Arc::from([PathBuf::from("/workspace")]),
                base_directory: Some(PathBuf::from("/workspace")),
                workspace_root: PathBuf::from("/workspace/session"),
                default_timeout_ms: 30_000,
                max_output_chars: 65_536,
                allowed_commands: vec!["git".to_string()],
            }),
        },
        mailbox: AgentMailboxSnapshot {
            capacity: 4,
            unread: vec![AgentMailboxMessage {
                message_id: MessageId::new("message-recovery"),
                session_id,
                from: AgentId::new("agent-parent"),
                to: agent_id,
                kind: "note".to_string(),
                body: "continue".to_string(),
            }],
        },
        shared_artifacts: AgentArtifactSnapshot {
            revision: 3,
            entries: vec![ArtifactEntry {
                key: "notes".to_string(),
                author: AgentId::new("agent-parent"),
                content: "draft".to_string(),
                created_at_ms: 10,
            }],
        },
        latest_request_anchor: Some(child_anchor(
            &SessionId::new("session-1"),
            &AgentId::new("agent-child"),
        )),
        history_binding: AgentHistoryBinding {
            message_count: 1,
            digest: DIGEST_ONE.to_string(),
        },
        phase: AgentRecoveryPhase::Prepared,
        retry: AgentRetryState {
            remaining_budget: 1,
            remaining_iterations: 8,
            eligible: true,
            block_reason: None,
            provenance: None,
        },
        retry_links: Vec::new(),
        terminal_outcome: None,
    }
}

#[test]
fn agent_recovery_roundtrips_and_validates_identity() {
    let recovery = child_recovery();
    recovery.validate().expect("valid recovery record");
    recovery
        .validate_for(&SessionId::new("session-1"), &AgentId::new("agent-child"))
        .expect("matching identity validates");

    let encoded = serde_json::to_value(&recovery).expect("serialize recovery");
    assert_eq!(encoded["version"], json!(1));
    assert_eq!(encoded["launch_kind"], json!("builtin"));
    assert_eq!(encoded["settings"]["temperature"], json!(0.25));
    assert_eq!(encoded["settings"]["max_tokens"], json!(2048));
    assert_eq!(encoded["settings"]["request_timeout_ms"], json!(45_000));
    assert_eq!(encoded["settings"]["max_retries"], json!(3));
    assert_eq!(encoded["settings"]["tool_batch_timeout_ms"], json!(90_000));
    assert_eq!(
        encoded["ceiling"]["workspace_policy"]["allowed_commands"],
        json!(["git"])
    );
    assert!(encoded["ceiling"]["workspace_policy"].get("shell").is_none());
    assert!(encoded.get("terminal_outcome").is_none());
    let decoded: AgentRecovery = serde_json::from_value(encoded).expect("deserialize recovery");
    assert_eq!(decoded, recovery);

    assert!(recovery
        .validate_for(&SessionId::new("session-other"), &AgentId::new("agent-child"))
        .is_err());
    assert!(validate_agent_recovery_record(
        &recovery,
        &SessionId::new("session-1"),
        &AgentId::new("agent-child")
    )
    .is_ok());
    assert!(validate_agent_recovery_record(
        &recovery,
        &SessionId::new("session-1"),
        &AgentId::new("agent-other")
    )
    .is_err());
}

#[test]
fn finite_temperature_rejects_non_finite_values_and_roundtrips() {
    assert!(FiniteTemperature::new(f32::NAN).is_err());
    assert!(FiniteTemperature::new(f32::INFINITY).is_err());
    assert!(FiniteTemperature::new(f32::NEG_INFINITY).is_err());
    assert!(FiniteTemperature::optional(Some(f32::NAN)).is_err());
    assert_eq!(FiniteTemperature::optional(None).expect("absent is valid"), None);

    let temperature = FiniteTemperature::new(0.25).expect("finite temperature");
    assert_eq!(temperature.as_f32().to_bits(), 0.25f32.to_bits());
    assert_eq!(temperature.get().to_bits(), 0.25f32.to_bits());
    assert_eq!(temperature, FiniteTemperature::from_f32(0.25).expect("finite"));
    assert_ne!(
        temperature,
        FiniteTemperature::new(0.5).expect("different finite temperature")
    );
    let encoded = serde_json::to_value(temperature).expect("serialize temperature");
    assert_eq!(encoded, json!(0.25));
    let decoded: FiniteTemperature =
        serde_json::from_value(encoded).expect("deserialize finite temperature");
    assert_eq!(decoded, temperature);
    assert!(serde_json::from_value::<FiniteTemperature>(json!("NaN")).is_err());
    assert!(serde_json::from_value::<FiniteTemperature>(json!(null)).is_err());
    assert_eq!(f32::from(temperature).to_bits(), 0.25f32.to_bits());
}

#[test]
fn agent_recovery_rejects_invalid_versions_identities_and_phase_state() {
    let mut recovery = child_recovery();
    recovery.version = AGENT_RECOVERY_VERSION + 1;
    assert!(recovery.validate().is_err());

    let mut recovery = child_recovery();
    recovery.launch_kind = AgentLaunchKind::Root;
    assert!(recovery.validate().is_err(), "child fields cannot form a root launch");

    let mut recovery = child_recovery();
    recovery.retry.remaining_budget = 0;
    assert!(recovery.validate().is_err(), "eligible retry needs budget");

    let mut recovery = child_recovery();
    recovery.phase = AgentRecoveryPhase::ModelDispatching;
    assert!(recovery.validate().is_err(), "in-flight phase cannot be retry eligible");

    let mut recovery = child_recovery();
    recovery.phase = AgentRecoveryPhase::Terminal;
    recovery.retry.eligible = false;
    assert!(recovery.validate().is_err(), "terminal phase requires an outcome");

    let mut recovery = child_recovery();
    recovery.phase = AgentRecoveryPhase::Terminal;
    recovery.terminal_outcome = Some(AgentTerminalOutcome {
        status: TurnCompletionStatus::Completed,
        retryable_interruption: true,
    });
    assert!(recovery.validate().is_err(), "completed cannot be a retryable interruption");

    let mut recovery = child_recovery();
    recovery.phase = AgentRecoveryPhase::Terminal;
    recovery.terminal_outcome = Some(AgentTerminalOutcome {
        status: TurnCompletionStatus::Completed,
        retryable_interruption: false,
    });
    assert!(recovery.validate().is_err(), "completed outcome cannot leave retry eligible");

    let mut recovery = child_recovery();
    recovery.mailbox.unread[0].session_id = SessionId::new("foreign-session");
    assert!(recovery.validate().is_err());

    let mut recovery = child_recovery();
    recovery.history_binding.digest = "NOT-A-DIGEST".to_string();
    assert!(recovery.validate().is_err());

    let mut recovery = child_recovery();
    recovery.settings.request_timeout_ms = 99;
    assert!(recovery.validate().is_err());

    let mut recovery = child_recovery();
    recovery.settings.tool_batch_timeout_ms = 0;
    assert!(recovery.validate().is_err());

    let mut recovery = child_recovery();
    recovery.settings.request_timeout_ms = 100;
    recovery.settings.tool_batch_timeout_ms = 100;
    recovery.settings.max_retries = 0;
    recovery.validate().expect("minimum effective limits are valid");
}

#[test]
fn workspace_ceiling_loads_legacy_records_and_captures_without_shell() {
    let legacy = json!({
        "ancestor_roots": ["/", "/workspace"],
        "base_directory": "/workspace/session",
        "workspace_root": "/workspace/project",
        "default_timeout_ms": 30_000,
        "max_output_chars": 65_536,
        "allowed_commands": ["git", "cargo"]
    });
    let ceiling: WorkspaceCeiling =
        serde_json::from_value(legacy.clone()).expect("old workspace policy decodes as ceiling");
    assert_eq!(
        ceiling.allowed_commands,
        vec!["git".to_string(), "cargo".to_string()],
        "previously stored inert allowlists decode without granting authority"
    );
    let encoded = serde_json::to_value(&ceiling).expect("serialize ceiling");
    assert_eq!(
        encoded, legacy,
        "previously stored legacy fields round-trip under the existing wire keys"
    );

    let live = WorkspacePolicy {
        ancestor_roots: Arc::from([PathBuf::from("/workspace")]),
        base_directory: Some(PathBuf::from("/workspace")),
        workspace_root: PathBuf::from("/workspace/session"),
        default_timeout_ms: 12_000,
        max_output_chars: 1_024,
        shell: ShellPolicy {
            load_profile: false,
            load_bashrc: false,
            default_action: ShellAction::Deny,
            execute_policy: vec![ShellRule {
                kind: ShellOperationKind::External,
                target: "/usr/bin/git".to_string(),
                args: None,
                match_mode: ShellMatch::Exact,
                action: ShellAction::Allow,
            }],
        },
        files: FilePolicy {
            rules: vec![FileRule {
                path: PathBuf::from("notes"),
                operation: Some(FileOperation::Write),
                recursive: true,
                action: FileAction::Allow,
            }],
        },
        virtual_files: Default::default(),
    };
    let captured = WorkspaceCeiling::from(&live);
    assert_eq!(captured.ancestor_roots, live.ancestor_roots);
    assert_eq!(captured.base_directory, live.base_directory);
    assert_eq!(captured.workspace_root, live.workspace_root);
    assert_eq!(captured.default_timeout_ms, live.default_timeout_ms);
    assert_eq!(captured.max_output_chars, live.max_output_chars);
    assert!(
        captured.allowed_commands.is_empty(),
        "new captures write an empty inert list"
    );

    let captured_json = serde_json::to_value(&captured).expect("serialize captured ceiling");
    assert_eq!(
        captured_json,
        json!({
            "ancestor_roots": ["/workspace"],
            "base_directory": "/workspace",
            "workspace_root": "/workspace/session",
            "default_timeout_ms": 12_000,
            "max_output_chars": 1_024,
            "allowed_commands": []
        }),
        "captured ceilings serialize the legacy fields without shell state"
    );
    assert!(captured_json.get("shell").is_none());
    assert!(
        captured_json.get("files").is_none(),
        "captured ceilings never persist file rules"
    );
    assert_eq!(
        serde_json::from_value::<WorkspaceCeiling>(captured_json).expect("ceiling round-trip"),
        captured
    );
}

#[test]
fn workspace_ceiling_missing_legacy_fields_use_safe_defaults() {
    let old_without_allowlist = json!({
        "ancestor_roots": [],
        "workspace_root": ".",
        "default_timeout_ms": 1_000,
        "max_output_chars": 4_096
    });
    let ceiling: WorkspaceCeiling = serde_json::from_value(old_without_allowlist)
        .expect("missing inert allowlist and optional base directory use safe defaults");
    assert!(ceiling.allowed_commands.is_empty());
    assert_eq!(ceiling.base_directory, None);

    let byte_only = json!({
        "ancestor_roots": [],
        "workspace_root": ".",
        "default_timeout_ms": 1_000,
        "max_output_bytes": 4_096
    });
    assert!(serde_json::from_value::<WorkspaceCeiling>(byte_only).is_err());

    for missing_required in [
        json!({
            "default_timeout_ms": 1_000,
            "max_output_chars": 4_096,
            "allowed_commands": []
        }),
        json!({
            "workspace_root": ".",
            "default_timeout_ms": 1_000,
            "max_output_chars": 4_096,
            "allowed_commands": []
        }),
    ] {
        assert!(
            serde_json::from_value::<WorkspaceCeiling>(missing_required).is_err(),
            "missing root or ancestry evidence must fail closed"
        );
    }

    let absent_policy: AgentRecoveryCeiling = serde_json::from_value(json!({
        "max_iterations": 1
    }))
    .expect("missing workspace ceiling decodes to absence");
    assert_eq!(absent_policy.workspace_policy, None);
    assert_eq!(absent_policy.allowed_tools, None);
    assert_eq!(absent_policy.timeout_ms, None);
}

#[test]
fn agent_recovery_settings_require_persisted_effective_limits() {
    let encoded = serde_json::to_value(child_recovery()).expect("serialize recovery");
    let mut legacy = encoded.clone();
    let settings = legacy["settings"]
        .as_object_mut()
        .expect("settings object");
    settings.remove("request_timeout_ms");
    assert!(
        serde_json::from_value::<AgentRecovery>(legacy).is_err(),
        "records without effective request limits fail closed"
    );

    let mut legacy = encoded;
    let settings = legacy["settings"]
        .as_object_mut()
        .expect("settings object");
    settings.remove("tool_batch_timeout_ms");
    assert!(
        serde_json::from_value::<AgentRecovery>(legacy).is_err(),
        "records without effective batch limits fail closed"
    );
}

#[test]
fn recovery_streaming_timeout_and_retry_links_are_backward_compatible_and_validated() {
    let recovery = child_recovery();
    let encoded = serde_json::to_value(&recovery).expect("serialize recovery");
    assert_eq!(encoded["settings"]["streaming_timeout_ms"], json!(90_000));
    assert!(
        encoded.get("retry_links").is_none(),
        "empty retry links are omitted"
    );

    let mut legacy = encoded.clone();
    legacy["settings"]
        .as_object_mut()
        .expect("settings object")
        .remove("streaming_timeout_ms");
    legacy
        .as_object_mut()
        .expect("recovery object")
        .remove("retry_links");
    let decoded: AgentRecovery =
        serde_json::from_value(legacy).expect("legacy recovery without new fields decodes");
    assert_eq!(decoded.settings.streaming_timeout_ms, None);
    assert!(decoded.retry_links.is_empty());
    decoded
        .validate()
        .expect("legacy record inherits its recorded request timeout");
    let reencoded = serde_json::to_value(&decoded).expect("serialize legacy recovery");
    assert!(reencoded["settings"].get("streaming_timeout_ms").is_none());
    assert!(reencoded.get("retry_links").is_none());

    let mut invalid_streaming = child_recovery();
    invalid_streaming.settings.streaming_timeout_ms = Some(99);
    assert!(invalid_streaming.validate().is_err());
    invalid_streaming.settings.streaming_timeout_ms = Some(100);
    invalid_streaming
        .validate()
        .expect("minimum persisted streaming timeout is valid");

    let anchor = child_anchor(&SessionId::new("session-1"), &AgentId::new("agent-child"));
    let link = AgentRetryProvenance {
        original_input_anchor: anchor.clone(),
        attempt_turn_id: TurnId::new("turn-retry-1"),
        attempt_record_id: "child-record-2".to_string(),
        parent_record_id: Some("parent-record-1".to_string()),
        parent_agent_id: Some(AgentId::new("agent-parent")),
    };
    let mut with_link = child_recovery();
    with_link.retry_links.push(link.clone());
    with_link.validate().expect("coherent retry link validates");
    validate_agent_retry_provenance(&with_link, &link).expect("helper validates coherent link");
    let encoded = serde_json::to_value(&with_link).expect("serialize retry link");
    assert_eq!(
        encoded["retry_links"][0]["attempt_record_id"],
        json!("child-record-2")
    );
    assert_eq!(
        serde_json::from_value::<AgentRecovery>(encoded).expect("roundtrip retry link"),
        with_link
    );

    let mut wrong_session = with_link.clone();
    wrong_session.retry_links[0]
        .original_input_anchor
        .session_id = SessionId::new("other-session");
    assert!(wrong_session.validate().is_err());

    let mut wrong_agent = with_link.clone();
    wrong_agent.retry_links[0].original_input_anchor.agent_id = AgentId::new("agent-other");
    assert!(wrong_agent.validate().is_err());

    let mut wrong_kind = with_link.clone();
    wrong_kind.retry_links[0].original_input_anchor.kind = TurnDisplayAnchorKind::FinalReply;
    assert!(wrong_kind.validate().is_err());

    let mut empty_turn = with_link.clone();
    empty_turn.retry_links[0].attempt_turn_id = TurnId::new("");
    assert!(empty_turn.validate().is_err());

    let mut empty_record = with_link.clone();
    empty_record.retry_links[0].attempt_record_id = String::new();
    assert!(empty_record.validate().is_err());

    let mut missing_parent = with_link.clone();
    missing_parent.retry_links[0].parent_record_id = None;
    missing_parent.retry_links[0].parent_agent_id = None;
    assert!(missing_parent.validate().is_err());

    let mut empty_parent_record = with_link.clone();
    empty_parent_record.retry_links[0].parent_record_id = Some(String::new());
    assert!(empty_parent_record.validate().is_err());

    let mut wrong_parent_agent = with_link.clone();
    wrong_parent_agent.retry_links[0].parent_agent_id = Some(AgentId::new("agent-other"));
    assert!(wrong_parent_agent.validate().is_err());

    let mut reused_record_identity = with_link.clone();
    reused_record_identity.retry_links[0].attempt_record_id = anchor.record_id.clone();
    reused_record_identity.retry_links[0].attempt_turn_id = TurnId::new("turn-different");
    assert!(reused_record_identity.validate().is_err());

    let mut duplicate_links = with_link.clone();
    duplicate_links.retry_links.push(link.clone());
    assert!(duplicate_links.validate().is_err());

    let mut next = with_link.clone();
    next.retry_links.push(AgentRetryProvenance {
        attempt_turn_id: TurnId::new("turn-retry-2"),
        attempt_record_id: "child-record-3".to_string(),
        ..link
    });
    next.validate_progress_from(&with_link)
        .expect("appending retry links is monotonic progress");

    let mut dropped = with_link.clone();
    dropped.retry_links.clear();
    assert!(dropped.validate_progress_from(&with_link).is_err());

    let mut rewritten = with_link.clone();
    rewritten.retry_links[0].attempt_record_id = "child-record-rewritten".to_string();
    assert!(rewritten.validate_progress_from(&with_link).is_err());
}

#[test]
fn recovery_retry_freshness_invalidation_preserves_recoverable_state() {
    let mut recovery = child_recovery();
    let settings = recovery.settings.clone();
    let ceiling = recovery.ceiling.clone();
    let mailbox = recovery.mailbox.clone();
    let artifacts = recovery.shared_artifacts.clone();
    let anchor = recovery.latest_request_anchor.clone();
    let binding = recovery.history_binding.clone();

    recovery.invalidate_retry_freshness();
    assert_eq!(recovery.phase, AgentRecoveryPhase::Idle);
    assert!(!recovery.retry.eligible);
    assert_eq!(
        recovery.retry.block_reason,
        Some(AgentRetryBlockReason::UnverifiedFreshness)
    );
    assert_eq!(recovery.settings, settings);
    assert_eq!(recovery.ceiling, ceiling);
    assert_eq!(recovery.mailbox, mailbox);
    assert_eq!(recovery.shared_artifacts, artifacts);
    assert_eq!(recovery.latest_request_anchor, anchor);
    assert_eq!(recovery.history_binding, binding);
    recovery.validate().expect("invalidated record remains valid");

    let mut terminal = child_recovery();
    terminal.phase = AgentRecoveryPhase::Terminal;
    terminal.retry.eligible = false;
    terminal.terminal_outcome = Some(AgentTerminalOutcome {
        status: TurnCompletionStatus::Cancelled,
        retryable_interruption: true,
    });
    terminal.validate().expect("retryable interruption is valid");
    terminal.invalidate_retry_freshness();
    assert_eq!(terminal.phase, AgentRecoveryPhase::Terminal);
    assert!(!terminal.retry.eligible);
    terminal.validate().expect("terminal record remains valid");
}

#[test]
fn recovery_progress_is_monotonic_and_sticky_blocks_hold() {
    let base = child_recovery();
    let mut next = base.clone();
    next.phase = AgentRecoveryPhase::Committed;
    next.retry.remaining_budget = 0;
    next.retry.eligible = false;
    next.retry.block_reason = Some(AgentRetryBlockReason::BudgetExhausted);
    next.history_binding = AgentHistoryBinding {
        message_count: 2,
        digest: "cd".repeat(32),
    };
    next.shared_artifacts = AgentArtifactSnapshot {
        revision: 4,
        entries: vec![
            ArtifactEntry {
                key: "notes".to_string(),
                author: AgentId::new("agent-parent"),
                content: "draft".to_string(),
                created_at_ms: 10,
            },
            ArtifactEntry {
                key: "notes".to_string(),
                author: AgentId::new("agent-parent"),
                content: "final".to_string(),
                created_at_ms: 20,
            },
        ],
    };
    next.validate_progress_from(&base).expect("monotonic progress is valid");

    let mut regressed_budget = next.clone();
    regressed_budget.retry.remaining_budget = 2;
    assert!(regressed_budget.validate_progress_from(&base).is_err());

    let mut new_request = base.clone();
    let mut anchor = child_anchor(
        &SessionId::new("session-1"),
        &AgentId::new("agent-child"),
    );
    anchor.turn_id = TurnId::new("turn-next");
    anchor.record_id = "child-record-2".to_string();
    new_request.latest_request_anchor = Some(anchor);
    new_request.history_binding = AgentHistoryBinding {
        message_count: 2,
        digest: "cd".repeat(32),
    };
    new_request.retry.remaining_budget = 3;
    new_request.validate_progress_from(&base).expect(
        "a new logical request may reset the retry budget while history stays monotonic",
    );

    let mut regressed_history = base.clone();
    regressed_history.phase = AgentRecoveryPhase::Idle;
    regressed_history.retry.eligible = false;
    regressed_history.history_binding.message_count = 0;
    regressed_history.latest_request_anchor = None;
    regressed_history.validate().expect("standalone record is valid");
    assert!(regressed_history.validate_progress_from(&base).is_err());

    let mut rewritten_history = base.clone();
    rewritten_history.history_binding.digest = "ef".repeat(32);
    assert!(rewritten_history.validate_progress_from(&base).is_err());

    let mut changed_settings = base.clone();
    changed_settings.settings.system_prompt = Some("different".to_string());
    assert!(changed_settings.validate_progress_from(&base).is_err());

    let root_anchor = |record_id: &str| TurnDisplayAnchor {
        session_id: SessionId::new("session-1"),
        agent_id: AgentId::new("agent-root"),
        turn_id: TurnId::new("turn-root"),
        record_id: record_id.to_string(),
        root_record_id: record_id.to_string(),
        parent_record_id: None,
        parent_agent_id: None,
        kind: TurnDisplayAnchorKind::ExecutionInput,
        root_reply_ordinal: None,
        interval_index: None,
    };
    let mut root_previous = child_recovery();
    root_previous.launch_kind = AgentLaunchKind::Root;
    root_previous.agent_id = AgentId::new("agent-root");
    root_previous.parent_agent_id = None;
    root_previous.depth = 0;
    root_previous.role = None;
    root_previous.mailbox = AgentMailboxSnapshot {
        capacity: 4,
        unread: Vec::new(),
    };
    root_previous.latest_request_anchor = Some(root_anchor("root-record-0"));
    root_previous.validate().expect("root recovery record is valid");
    let mut root_reloaded = root_previous.clone();
    root_reloaded.latest_request_anchor = Some(root_anchor("root-record-1"));
    root_reloaded.settings.system_prompt = Some("new effective prompt".to_string());
    root_reloaded.settings.models.candidates = vec![ModelSpec {
        provider: "openai".to_string(),
        model: "gpt-5".to_string(),
        thinking_level: Some(ThinkingLevel::Low),
    }];
    root_reloaded.ceiling.max_iterations = 12;
    root_reloaded.history_binding = AgentHistoryBinding {
        message_count: 2,
        digest: "cd".repeat(32),
    };
    root_reloaded.validate_progress_from(&root_previous).expect(
        "a new root input may apply newly effective settings after hot reload",
    );

    let mut child_new_task = base.clone();
    let mut next_child_anchor = child_anchor(
        &SessionId::new("session-1"),
        &AgentId::new("agent-child"),
    );
    next_child_anchor.turn_id = TurnId::new("turn-resumed");
    next_child_anchor.record_id = "child-record-2".to_string();
    child_new_task.latest_request_anchor = Some(next_child_anchor);
    child_new_task.history_binding = AgentHistoryBinding {
        message_count: 2,
        digest: "cd".repeat(32),
    };
    child_new_task.settings.system_prompt = Some("different".to_string());
    assert!(
        child_new_task.validate_progress_from(&base).is_err(),
        "child resume preserves its recorded effective settings and ceilings"
    );

    let mut unchanged_revision = base.clone();
    unchanged_revision.shared_artifacts.entries.push(ArtifactEntry {
        key: "extra".to_string(),
        author: AgentId::new("agent-parent"),
        content: "x".to_string(),
        created_at_ms: 30,
    });
    assert!(unchanged_revision.validate_progress_from(&base).is_err());

    let mut blocked = child_recovery();
    blocked.retry.eligible = false;
    blocked.retry.block_reason = Some(AgentRetryBlockReason::UnknownOutcome);
    let mut rearmed = blocked.clone();
    rearmed.retry.eligible = true;
    rearmed.retry.block_reason = None;
    assert!(rearmed.validate_progress_from(&blocked).is_err());
}

#[test]
fn history_binding_preimage_is_deterministic_and_binds_exact_messages() {
    let messages = vec![
        DialogMessage::user("hi", 1),
        DialogMessage::assistant("hello", Vec::new(), 2),
    ];
    let bytes = agent_history_binding_bytes(&messages).expect("preimage");
    assert!(bytes.starts_with(b"rcode.agent-recovery.history.v1\0"));
    assert_eq!(bytes, agent_history_binding_bytes(&messages).expect("deterministic"));
    assert_ne!(
        bytes,
        agent_history_binding_bytes(&messages[..1]).expect("shorter preimage")
    );

    let binding = AgentHistoryBinding::new(2, DIGEST_ONE).expect("valid digest shape");
    assert!(binding.matches_digest(DIGEST_ONE));
    assert!(binding.matches_history(&messages, DIGEST_ONE));
    assert!(!binding.matches_history(&messages[..1], DIGEST_ONE));
    assert!(!binding.matches_history(&messages, &"00".repeat(32)));
    assert!(AgentHistoryBinding::new(2, "AB").is_err());
    assert!(is_valid_sha256_hex(DIGEST_ONE));
    assert!(!is_valid_sha256_hex(&"AB".repeat(32)));
}

fn mailbox_message(session_id: &SessionId, agent_id: &AgentId, body: &str) -> AgentMailboxMessage {
    AgentMailboxMessage {
        message_id: MessageId::new(format!("message-{body}")),
        session_id: session_id.clone(),
        from: AgentId::new("agent-parent"),
        to: agent_id.clone(),
        kind: "note".to_string(),
        body: body.to_string(),
    }
}

#[test]
fn mailbox_and_artifact_snapshots_capture_and_restore() {
    let session_id = SessionId::new("session-1");
    let agent_id = AgentId::new("agent-child");

    let snapshot = AgentMailboxSnapshot {
        capacity: 2,
        unread: vec![
            mailbox_message(&session_id, &agent_id, "one"),
            mailbox_message(&session_id, &agent_id, "two"),
        ],
    };
    snapshot.validate().expect("valid mailbox snapshot");
    let restored = AgentMailbox::from_snapshot(&snapshot).expect("valid snapshot restores");
    assert_eq!(restored.capacity(), 2);
    assert_eq!(restored.snapshot(), snapshot);
    assert_eq!(
        restored
            .unread()
            .iter()
            .map(|message| message.body.as_str())
            .collect::<Vec<_>>(),
        vec!["one", "two"]
    );

    assert!(AgentMailboxSnapshot {
        capacity: 0,
        unread: vec![mailbox_message(&session_id, &agent_id, "overflow")],
    }
    .validate()
    .is_err());

    let raw_entries = vec![
        ArtifactEntry {
            key: "a".to_string(),
            author: agent_id.clone(),
            content: "a1".to_string(),
            created_at_ms: 2,
        },
        ArtifactEntry {
            key: "b".to_string(),
            author: agent_id.clone(),
            content: "b1".to_string(),
            created_at_ms: 1,
        },
        ArtifactEntry {
            key: "b".to_string(),
            author: agent_id.clone(),
            content: "b2".to_string(),
            created_at_ms: 3,
        },
    ];
    let store = ArtifactStore::from_snapshot(&raw_entries);
    let entries = store.snapshot();
    assert_eq!(
        entries
            .iter()
            .map(|entry| (entry.key.as_str(), entry.content.as_str()))
            .collect::<Vec<_>>(),
        vec![("a", "a1"), ("b", "b1"), ("b", "b2")],
        "keys ascend and versions keep append order"
    );

    let snapshot = AgentArtifactSnapshot::capture(2, &store);
    let restored_store = snapshot.restore().expect("snapshot restores");
    assert_eq!(restored_store.snapshot(), entries);
    assert_eq!(restored_store.latest("b").map(|entry| entry.content), Some("b2".to_string()));

    let mut next_entries = snapshot.entries.clone();
    next_entries.push(ArtifactEntry {
        key: "a".to_string(),
        author: agent_id,
        content: "a2".to_string(),
        created_at_ms: 4,
    });
    let next = AgentArtifactSnapshot {
        revision: 3,
        entries: ArtifactStore::from_snapshot(&next_entries).snapshot(),
    };
    next.validate_progress_from(&snapshot).expect("append-only artifact progress");
}

#[test]
fn subagent_resume_limits_select_the_original_launch_kind() {
    let resume = |allow_builtin, allow_custom| SubagentResume {
        agent_id: AgentId::new("agent-child"),
        task: None,
        allow_builtin,
        allow_custom,
    };

    assert!(resume(true, false).allows_launch_kind(AgentLaunchKind::Builtin));
    assert!(!resume(true, false).allows_launch_kind(AgentLaunchKind::Custom));
    assert!(!resume(true, false).allows_launch_kind(AgentLaunchKind::Direct));
    assert!(!resume(true, false).allows_launch_kind(AgentLaunchKind::Root));

    assert!(resume(false, true).allows_launch_kind(AgentLaunchKind::Custom));
    assert!(!resume(false, true).allows_launch_kind(AgentLaunchKind::Builtin));
    assert!(!resume(false, true).allows_launch_kind(AgentLaunchKind::Direct));

    assert!(resume(false, false).allows_launch_kind(AgentLaunchKind::Direct));
    assert!(!resume(false, false).allows_launch_kind(AgentLaunchKind::Builtin));
    assert!(!resume(false, false).allows_launch_kind(AgentLaunchKind::Custom));
    assert!(!resume(false, false).allows_launch_kind(AgentLaunchKind::Root));

    assert!(!resume(true, true).allows_launch_kind(AgentLaunchKind::Direct));
}

#[test]
fn create_only_subagent_spec_has_no_resume_target_on_the_wire() {
    let spec = SubagentSpec {
        name: "worker".to_string(),
        task: "do work".to_string(),
        context_mode: ContextMode::Isolated,
        role: None,
        system_prompt_override: None,
        provider_override: None,
        model_override: None,
        thinking_level: None,
        allowed_tools: None,
        max_iterations: None,
        timeout_ms: None,
        extra: serde_json::Map::new(),
    };
    let encoded = serde_json::to_value(&spec).expect("serialize spec");
    assert!(encoded.get("resume_agent_id").is_none());
}
