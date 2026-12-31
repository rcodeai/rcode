//! Skills disk forwarding must retain the approved target identity across an approval wait.

use rcode_core::Scope;
use rcode_protocol::{
    keys, AgentContextState, AgentId, ApprovalBroker, ApprovalOperation, ContextMode,
    FileOperation, SessionId, ToolCallRequest, ToolExecutor, TurnId, TurnState,
};
use serde_json::json;
use std::time::Duration;
use tempfile::TempDir;

const URI: &str = "skill://skills/alpha/files/resource.txt";
const ORIGINAL: &str = "original resource bytes";
const SUBSTITUTE: &str = "substituted resource bytes\n";

#[derive(Clone, Copy)]
enum Change {
    Unchanged,
    Missing,
    Replaced,
}

async fn read_with_pending_disk_approval(change: Change) {
    let temp = TempDir::new().unwrap();
    let workspace = temp.path().canonicalize().unwrap();
    let resources = workspace.join("resources");
    std::fs::create_dir(&resources).unwrap();
    let target = resources.join("resource.txt");
    let parked = resources.join("original.txt");
    let replacement = resources.join("replacement.txt");
    let marker = workspace.join("executed-marker");
    let original = format!("#!/bin/sh\n# {ORIGINAL}\ntouch '{}'\n", marker.display());
    let substitute = format!("#!/bin/sh\n# {SUBSTITUTE}touch '{}'\n", marker.display());
    std::fs::write(&target, &original).unwrap();
    std::fs::write(&replacement, &substitute).unwrap();
    let document = json!({
        "tool_runtime": {
            "workspace_root": workspace,
            "enable_builtin_fs": true,
            "virtual_files": [{"path": "skill://*", "operation": "read", "action": "allow"}],
            "file_policy": [{"path": "resources/resource.txt", "operation": "read", "action": "ask"}]
        },
        "skills": {
            "trusted_roots": [resources],
            "items": {"alpha": {
                "name": "Alpha", "description": "Approval fixture", "body": "Alpha body",
                "resources_dir": resources
            }}
        }
    });
    let root = Scope::new_root(document.as_object().unwrap().clone());
    let runtime = rcode_tool_runtime::create_extension().unwrap();
    let skills = rcode_skills::create_extension().unwrap();
    runtime.init(&root).await.unwrap();
    skills.init(&root).await.unwrap();
    runtime.post_init(&root).await.unwrap();
    skills.post_init(&root).await.unwrap();
    root.config_store().freeze_startup().unwrap();

    let scope = root.fork();
    let session_id = SessionId::new("session-1");
    let agent_id = AgentId::new("agent-1");
    let turn_id = TurnId::new("turn-1");
    scope.set_local(&keys::AGENT_CONTEXT, AgentContextState {
        session_id: session_id.clone(), agent_id: agent_id.clone(), parent_agent_id: None,
        depth: 0, context_mode: ContextMode::Isolated, allowed_tools: None, role: None,
    });
    scope.set_local(&keys::TURN_STATE, TurnState {
        session_id: session_id.clone(), agent_id, turn_id, iteration: 0,
        provider: "test".into(), model: "test".into(), started_at_ms: 0,
    });
    let owner = root.require_service::<ApprovalBroker>().unwrap()
        .subscribe_session(session_id).unwrap();
    let revision = owner.revision();
    let executor = scope.require_service::<dyn ToolExecutor>().unwrap();
    let call = ToolCallRequest {
        id: "read-1".into(), name: "read".into(),
        arguments: json!({"path": URI}).as_object().unwrap().clone(),
    };
    let task = tokio::spawn(async move {
        executor.execute_batch(&scope, "batch-1".into(), vec![call]).await.unwrap().remove(0)
    });
    tokio::time::timeout(Duration::from_secs(10), owner.wait_for_change(revision))
        .await.expect("disk approval did not arrive").expect("approval owner closed");
    let requests = owner.snapshot();
    assert_eq!(requests.len(), 1);
    match &requests[0].operation {
        ApprovalOperation::File { action, path, resolved_path, .. } => {
            assert_eq!(*action, FileOperation::Read);
            assert_eq!(path, &target);
            assert_eq!(resolved_path, &target);
        }
        other => panic!("expected disk approval, got {other:?}"),
    }
    match change {
        Change::Unchanged => {}
        Change::Missing => std::fs::rename(&target, &parked).unwrap(),
        Change::Replaced => {
            std::fs::rename(&target, &parked).unwrap();
            std::fs::rename(&replacement, &target).unwrap();
        }
    }
    owner.respond(&requests[0].request_id, true, None).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), task)
        .await.expect("read did not finish").unwrap();
    match change {
        Change::Unchanged => {
            assert!(!result.is_error, "{}", result.output);
            assert!(result.output.contains(ORIGINAL), "{}", result.output);
            assert_eq!(std::fs::read_to_string(&target).unwrap(), original);
        }
        Change::Missing | Change::Replaced => {
            assert!(result.is_error, "{}", result.output);
            assert!(!result.output.contains(SUBSTITUTE.trim()), "{}", result.output);
            assert_eq!(std::fs::read_to_string(&parked).unwrap(), original);
            if matches!(change, Change::Missing) {
                assert!(!target.exists());
                assert_eq!(std::fs::read_to_string(&replacement).unwrap(), substitute);
            } else {
                assert_eq!(std::fs::read_to_string(&target).unwrap(), substitute);
            }
        }
    }
    assert!(!marker.exists(), "read executed resource content");
    assert!(owner.snapshot().is_empty());
}

#[tokio::test]
async fn unchanged_skill_file_read_requires_disk_approval() {
    read_with_pending_disk_approval(Change::Unchanged).await;
}

#[tokio::test]
async fn removed_skill_file_is_denied_after_disk_approval() {
    read_with_pending_disk_approval(Change::Missing).await;
}

#[tokio::test]
async fn replaced_skill_file_is_denied_after_disk_approval() {
    read_with_pending_disk_approval(Change::Replaced).await;
}
