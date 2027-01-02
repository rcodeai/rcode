//! Focused virtual forwarding scenarios (`TOOL-API-06`, `TOOL-ACC-17`, `PROTO-API-04`,
//! `PROTO-ACC-25`).

use super::common::{
    call, caller, config_document, execute, init, initialized, section_with, PinnedRun,
};
use super::support::{
    disk_forward, first_header, fixture_with, header_tag, provider_with, register_provider,
    set_route, set_route_for, virtual_forward,
};
use super::{
    assert_invocation_scope_runs, envelope, execute_owned, execute_with_approval, fixture, run,
    replay_owned_summary, ApprovalResponse,
};
use rcode_protocol::{
    ApprovalBroker, ApprovalOperation, ApprovalPreviewContent, FileApprovalPreview, FileOperation,
    SessionId, TextFormat, VirtualFileChange, VirtualFileFeedback, VirtualFileRegistry,
    VirtualFileRoute, VirtualFileVersion, VirtualReadApprovalPreview,
};
use serde_json::{json, Value};
use std::path::PathBuf;
use tempfile::TempDir;

#[tokio::test]
async fn forwarded_virtual_route_supports_read_write_edit_and_delete() {
    let (_temp, root, target) = fixture(json!([
        {"path": "alias://*", "action": "allow"},
        {"path": "mem://*", "action": "allow"}
    ]))
    .await;
    {
        let mut state = target.0.lock().unwrap();
        state.files.insert("note".into(), ("old\n".into(), 1));
        state.commit_feedback.insert(
            "note".into(),
            VirtualFileFeedback {
                message: Some("committed through forwarding".into()),
                ..VirtualFileFeedback::default()
            },
        );
    }
    let source = provider_with(
        Some(virtual_forward("mem://note")),
        &[("note", "source-local-fallback\n")],
    );
    register_provider(&root, "alias", &source);
    let scope = caller(&root);

    let read = run(&scope, "read", json!({"path": "alias://note"})).await;
    let value = envelope(&read, "success", &["alias://note"]);
    assert!(value["results"][0]["output"].as_str().unwrap().contains("old"));
    assert!(!read.output.contains("mem://note"), "{}", read.output);
    assert!(!read.output.contains("source-local-fallback"), "{}", read.output);
    {
        let state = source.0.lock().unwrap();
        assert!(state.requests.is_empty(), "intermediate provider must not read content");
        assert!(state.commits.is_empty());
        assert_eq!(state.route_requests.len(), 1);
        assert_eq!(state.route_requests[0].path, "note");
        assert_eq!(state.route_requests[0].intent, FileOperation::Read);
        assert_eq!(state.route_requests[0].agent.session_id, SessionId::new("session-1"));
        assert_eq!(state.route_requests[0].agent.agent_id.0, "agent-1");
        assert_eq!(state.route_requests[0].turn.turn_id.0, "turn-1");
        assert_invocation_scope_runs(&state.route_scopes, &state.route_lineages, scope.id(), 1);
    }

    let written = run(&scope, "write", json!({"path": "alias://note", "content": "written\n"})).await;
    let value = envelope(&written, "success", &["alias://note"]);
    assert_eq!(
        value["results"][0]["output"],
        format!("wrote {} bytes to alias://note", "written\n".len())
    );
    assert_eq!(
        value["results"][0]["feedback"],
        json!({"message": "committed through forwarding"})
    );
    assert!(!written.output.contains("mem://note"), "{}", written.output);

    let edit_input =
        "*** Begin Patch\n*** Update File: alias://note\n@@\n-written\n+edited\n*** End Patch\n";
    let edited = run(&scope, "edit", json!({"input": edit_input})).await;
    envelope(&edited, "success", &["alias://note"]);
    assert!(!edited.output.contains("mem://note"), "{}", edited.output);

    let delete_input = "*** Begin Patch\n*** Delete File: alias://note\n*** End Patch\n";
    let deleted = run(&scope, "edit", json!({"input": delete_input})).await;
    envelope(&deleted, "success", &["alias://note"]);
    assert!(!deleted.output.contains("mem://note"), "{}", deleted.output);

    let target_state = target.0.lock().unwrap();
    assert!(!target_state.files.contains_key("note"));
    assert_eq!(target_state.commits.len(), 3);
    assert!(matches!(&target_state.commits[0].change, VirtualFileChange::Put { text } if text == "written\n"));
    assert!(matches!(&target_state.commits[1].change, VirtualFileChange::Put { text } if text == "edited\n"));
    assert!(matches!(&target_state.commits[2].change, VirtualFileChange::Delete));
    assert_invocation_scope_runs(
        &target_state.scopes,
        &target_state.lineages,
        scope.id(),
        4,
    );
    assert_eq!(
        target_state.requests.iter().map(|request| request.intent).collect::<Vec<_>>(),
        vec![
            FileOperation::Read,
            FileOperation::Write,
            FileOperation::Write,
            FileOperation::Edit,
            FileOperation::Edit,
            FileOperation::Edit,
            FileOperation::Edit,
        ]
    );
    drop(target_state);

    let source_state = source.0.lock().unwrap();
    assert_eq!(source_state.files["note"].0, "source-local-fallback\n");
    assert!(source_state.requests.is_empty());
    assert!(source_state.commits.is_empty());
    assert_eq!(source_state.route_requests.len(), 4);
    assert_eq!(
        source_state.route_requests.iter().map(|request| request.intent).collect::<Vec<_>>(),
        vec![
            FileOperation::Read,
            FileOperation::Write,
            FileOperation::Edit,
            FileOperation::Edit,
        ]
    );
    assert!(source_state.route_requests.iter().all(|request| request.path == "note"));
    assert_invocation_scope_runs(
        &source_state.route_scopes,
        &source_state.route_lineages,
        scope.id(),
        4,
    );
}

#[tokio::test]
async fn forwarded_disk_route_supports_read_write_edit_and_delete() {
    let (temp, root, _mem) = fixture(json!([
        {"path": "alias://*", "action": "allow"}
    ]))
    .await;
    let workspace = temp.path().canonicalize().unwrap();
    let target_file = temp.path().join("forwarded-disk-secret-7c1.txt");
    std::fs::write(&target_file, "disk old\n").unwrap();
    let source = provider_with(
        Some(disk_forward(target_file.clone(), Some(vec![workspace]))),
        &[("note", "source-local-fallback\n")],
    );
    register_provider(&root, "alias", &source);
    let scope = caller(&root);

    let read = run(&scope, "read", json!({"path": "alias://note"})).await;
    let value = envelope(&read, "success", &["alias://note"]);
    assert!(value["results"][0]["output"].as_str().unwrap().contains("disk old"));
    assert!(!read.output.contains("forwarded-disk-secret-7c1"), "{}", read.output);
    assert!(!read.output.contains("source-local-fallback"), "{}", read.output);
    assert_eq!(std::fs::read_to_string(&target_file).unwrap(), "disk old\n");

    let written = run(&scope, "write", json!({"path": "alias://note", "content": "disk written\n"})).await;
    let value = envelope(&written, "success", &["alias://note"]);
    assert_eq!(
        value["results"][0]["output"],
        format!("wrote {} bytes to alias://note", "disk written\n".len())
    );
    assert!(!written.output.contains("forwarded-disk-secret-7c1"), "{}", written.output);
    assert_eq!(std::fs::read_to_string(&target_file).unwrap(), "disk written\n");

    let edit_input =
        "*** Begin Patch\n*** Update File: alias://note\n@@\n-disk written\n+disk edited\n*** End Patch\n";
    let edited = run(&scope, "edit", json!({"input": edit_input})).await;
    envelope(&edited, "success", &["alias://note"]);
    assert!(!edited.output.contains("forwarded-disk-secret-7c1"), "{}", edited.output);
    assert_eq!(std::fs::read_to_string(&target_file).unwrap(), "disk edited\n");

    let delete_input = "*** Begin Patch\n*** Delete File: alias://note\n*** End Patch\n";
    let deleted = run(&scope, "edit", json!({"input": delete_input})).await;
    envelope(&deleted, "success", &["alias://note"]);
    assert!(!deleted.output.contains("forwarded-disk-secret-7c1"), "{}", deleted.output);
    assert!(!target_file.exists());

    let source_state = source.0.lock().unwrap();
    assert_eq!(source_state.files["note"].0, "source-local-fallback\n");
    assert!(source_state.requests.is_empty());
    assert!(source_state.commits.is_empty());
    assert_eq!(source_state.route_requests.len(), 4);
    assert_eq!(
        source_state.route_requests.iter().map(|request| request.intent).collect::<Vec<_>>(),
        vec![
            FileOperation::Read,
            FileOperation::Write,
            FileOperation::Edit,
            FileOperation::Edit,
        ]
    );
    assert!(source_state.route_requests.iter().all(|request| request.path == "note"));
    assert_invocation_scope_runs(
        &source_state.route_scopes,
        &source_state.route_lineages,
        scope.id(),
        4,
    );
}

#[tokio::test]
async fn forwarded_denied_targets_and_route_failure_never_fall_back() {
    let (_temp, root, target) = fixture(json!([
        {"path": "alias://*", "action": "allow"},
        {"path": "mem://blocked", "operation": "read", "action": "deny"}
    ]))
    .await;
    target
        .0
        .lock()
        .unwrap()
        .files
        .insert("blocked".into(), ("target-secret\n".into(), 1));
    let source = provider_with(
        Some(virtual_forward("mem://blocked")),
        &[("blocked", "source-local-fallback\n")],
    );
    register_provider(&root, "alias", &source);
    let scope = caller(&root);

    let result = run(&scope, "read", json!({"path": "alias://blocked"})).await;
    let value = envelope(&result, "failure", &["alias://blocked"]);
    assert!(value["results"][0]["error"].is_string());
    assert!(!result.output.contains("target-secret"), "{}", result.output);
    assert!(!result.output.contains("source-local-fallback"), "{}", result.output);
    assert!(!result.output.contains("mem://blocked"), "{}", result.output);
    {
        let state = source.0.lock().unwrap();
        assert!(state.requests.is_empty());
        assert!(state.commits.is_empty());
        assert_eq!(state.route_requests.len(), 1);
    }
    {
        let state = target.0.lock().unwrap();
        assert!(state.requests.is_empty(), "denied target must not be read");
        assert!(state.commits.is_empty());
        assert!(state.route_requests.is_empty());
        assert!(state.default_action_calls.is_empty());
    }

    let disk_temp = TempDir::new().unwrap();
    let disk_file = disk_temp.path().join("blocked-disk.txt");
    std::fs::write(&disk_file, "disk-secret\n").unwrap();
    let (disk_root, _extension) = initialized(section_with(disk_temp.path(), json!({
        "edit_mode": "apply_patch",
        "file_policy": [{"path": "blocked-disk.txt", "operation": "read", "action": "deny"}],
        "virtual_files": [{"path": "alias://*", "action": "allow"}]
    })))
    .await;
    let disk_source = provider_with(
        Some(disk_forward(disk_file.clone(), None)),
        &[("blocked", "source-local-fallback\n")],
    );
    register_provider(&disk_root, "alias", &disk_source);
    let result = run(&caller(&disk_root), "read", json!({"path": "alias://blocked"})).await;
    let value = envelope(&result, "failure", &["alias://blocked"]);
    assert!(value["results"][0]["error"].is_string());
    assert!(!result.output.contains("disk-secret"), "{}", result.output);
    assert!(!result.output.contains("blocked-disk.txt"), "{}", result.output);
    assert_eq!(std::fs::read_to_string(&disk_file).unwrap(), "disk-secret\n");
    {
        let state = disk_source.0.lock().unwrap();
        assert!(state.requests.is_empty());
        assert!(state.commits.is_empty());
        assert_eq!(state.route_requests.len(), 1);
    }

    let (_fail_temp, fail_root, _mem) = fixture(json!([
        {"path": "alias://*", "action": "allow"}
    ]))
    .await;
    let failing_source = provider_with(
        Some(virtual_forward("mem://note")),
        &[("note", "source-local-fallback\n")],
    );
    failing_source.0.lock().unwrap().route_failure = true;
    register_provider(&fail_root, "alias", &failing_source);
    let result = run(&caller(&fail_root), "read", json!({"path": "alias://note"})).await;
    let value = envelope(&result, "failure", &["alias://note"]);
    assert!(value["results"][0]["error"].is_string());
    assert!(!result.output.contains("source-local-fallback"), "{}", result.output);
    let state = failing_source.0.lock().unwrap();
    assert!(state.requests.is_empty());
    assert!(state.commits.is_empty());
    assert_eq!(state.route_requests.len(), 1);
}

#[tokio::test]
async fn forwarded_hop_approvals_use_actual_targets_and_denial_hides_destination() {
    let (_temp, root, target) = fixture(json!([
        {"path": "alias://secret", "action": "allow"},
        {"path": "mem://secret", "operation": "read", "action": "ask"}
    ]))
    .await;
    target
        .0
        .lock()
        .unwrap()
        .files
        .insert("secret".into(), ("target-body\n".into(), 1));
    let source = provider_with(
        Some(virtual_forward("mem://secret")),
        &[("secret", "source-body\n")],
    );
    register_provider(&root, "alias", &source);
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);
    let target_for_check = target.clone();
    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call("forward-virtual-allow", "read", json!({"path": "alias://secret"}))],
        move |request| {
            let state = target_for_check.0.lock().unwrap();
            assert!(state.requests.is_empty(), "forwarded target content read before approval");
            drop(state);
            match &request.operation {
                ApprovalOperation::VirtualFile { action, path, destination } => {
                    assert_eq!(*action, FileOperation::Read);
                    assert_eq!(path, "mem://secret");
                    assert!(destination.is_none());
                }
                other => panic!("unexpected approval: {other:?}"),
            }
            ApprovalResponse::Allow
        },
    )
    .await;
    let value = envelope(&results[0], "success", &["alias://secret"]);
    assert_eq!(approvals.len(), 1);
    assert!(value["results"][0]["output"].as_str().unwrap().contains("target-body"));
    assert!(!results[0].output.contains("mem://secret"), "{}", results[0].output);

    {
        let mut state = target.0.lock().unwrap();
        state.requests.clear();
        state.commits.clear();
    }
    {
        let mut state = source.0.lock().unwrap();
        state.route_requests.clear();
        state.route_scopes.clear();
        state.route_lineages.clear();
    }
    let target_for_deny = target.clone();
    let source_for_deny = source.clone();
    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call("forward-virtual-deny", "read", json!({"path": "alias://secret"}))],
        move |request| {
            let target_state = target_for_deny.0.lock().unwrap();
            assert!(target_state.requests.is_empty());
            assert!(target_state.commits.is_empty());
            drop(target_state);
            assert!(source_for_deny.0.lock().unwrap().requests.is_empty());
            match &request.operation {
                ApprovalOperation::VirtualFile { action, path, .. } => {
                    assert_eq!(*action, FileOperation::Read);
                    assert_eq!(path, "mem://secret");
                }
                other => panic!("unexpected approval: {other:?}"),
            }
            ApprovalResponse::Deny(Some("use another destination".into()))
        },
    )
    .await;
    let value = envelope(&results[0], "failure", &["alias://secret"]);
    assert_eq!(approvals.len(), 1);
    assert!(value["results"][0]["error"]
        .as_str()
        .unwrap()
        .contains("use another destination"));
    assert!(!results[0].output.contains("mem://secret"), "{}", results[0].output);
    {
        let state = target.0.lock().unwrap();
        assert!(state.requests.is_empty());
        assert!(state.commits.is_empty());
    }

    let disk_temp = TempDir::new().unwrap();
    let workspace = disk_temp.path().canonicalize().unwrap();
    let disk_file = workspace.join("disk-secret-approval.txt");
    std::fs::write(&disk_file, "disk approval body\n").unwrap();
    let canonical_file = disk_file.canonicalize().unwrap();
    let (disk_root, _extension) = initialized(section_with(&workspace, json!({
        "edit_mode": "apply_patch",
        "file_policy": [{"path": "disk-secret-approval.txt", "operation": "read", "action": "ask"}],
        "virtual_files": [{"path": "alias://disk-note", "action": "allow"}]
    })))
    .await;
    let disk_source = provider_with(
        Some(disk_forward(disk_file.clone(), Some(vec![workspace.clone()]))),
        &[],
    );
    register_provider(&disk_root, "alias", &disk_source);
    let disk_owner = disk_root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let disk_scope = caller(&disk_root);
    let workspace_for_check = workspace.clone();
    let canonical_for_check = canonical_file.clone();
    let (results, approvals) = execute_with_approval(
        &disk_scope,
        &disk_owner,
        vec![call("forward-disk-allow", "read", json!({"path": "alias://disk-note"}))],
        move |request| {
            match &request.operation {
                ApprovalOperation::File {
                    action,
                    workspace_root,
                    path,
                    resolved_path,
                    destination,
                    resolved_destination,
                } => {
                    assert_eq!(*action, FileOperation::Read);
                    assert_eq!(workspace_root, &workspace_for_check);
                    assert!(path.is_absolute());
                    assert_eq!(
                        path.file_name().and_then(|name| name.to_str()),
                        Some("disk-secret-approval.txt")
                    );
                    assert_eq!(resolved_path, &canonical_for_check);
                    assert!(destination.is_none());
                    assert!(resolved_destination.is_none());
                }
                other => panic!("unexpected approval: {other:?}"),
            }
            ApprovalResponse::Allow
        },
    )
    .await;
    let value = envelope(&results[0], "success", &["alias://disk-note"]);
    assert_eq!(approvals.len(), 1);
    assert!(value["results"][0]["output"].as_str().unwrap().contains("disk approval body"));
    assert!(
        !results[0].output.contains("disk-secret-approval.txt"),
        "{}",
        results[0].output
    );
}

#[tokio::test]
async fn forwarded_errors_feedback_and_presentation_hide_destination() {
    let temp = TempDir::new().unwrap();
    let workspace = temp.path().canonicalize().unwrap();
    let missing_name = "missing-forwarded-destination-91b.txt";
    let missing = temp.path().join(missing_name);
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "edit_mode": "apply_patch",
        "virtual_files": [
            {"path": "alias://*", "action": "allow"},
            {"path": "alias2://*", "action": "allow"},
            {"path": "mem://*", "action": "allow"}
        ]
    })))
    .await;
    let source = provider_with(
        Some(disk_forward(missing, Some(vec![workspace.clone()]))),
        &[("missing", "source-local-fallback\n")],
    );
    register_provider(&root, "alias", &source);
    let scope = caller(&root);

    let request = call("forward-missing", "read", json!({"path": "alias://missing"}));
    let owned = execute_owned(&root, &scope, request).await;
    let value = envelope(&owned.result, "failure", &["alias://missing"]);
    assert!(value["results"][0]["error"].is_string());
    assert!(!owned.result.output.contains(missing_name), "{}", owned.result.output);
    assert!(
        !owned.result.output.contains(workspace.to_str().unwrap()),
        "{}",
        owned.result.output
    );
    assert!(!owned.presentation.summary.contains(missing_name), "{}", owned.presentation.summary);
    assert!(
        !owned.presentation.summary.contains(workspace.to_str().unwrap()),
        "{}",
        owned.presentation.summary
    );
    for segment in &owned.presentation.result_segments {
        let markdown = segment.text.as_str();
        assert!(!markdown.contains(missing_name), "{markdown}");
        assert!(!markdown.contains(workspace.to_str().unwrap()), "{markdown}");
    }
    assert!(source.0.lock().unwrap().requests.is_empty());

    let target = provider_with(None, &[("note", "old\n")]);
    target.0.lock().unwrap().commit_feedback.insert(
        "note".into(),
        VirtualFileFeedback {
            message: Some("destination feedback".into()),
            ..VirtualFileFeedback::default()
        },
    );
    register_provider(&root, "mem", &target);
    let feedback_source = provider_with(Some(virtual_forward("mem://note")), &[]);
    register_provider(&root, "alias2", &feedback_source);
    let request = call(
        "forward-feedback-write",
        "write",
        json!({"path": "alias2://note", "content": "feedback body\n"}),
    );
    let owned = execute_owned(&root, &scope, request).await;
    let value = envelope(&owned.result, "success", &["alias2://note"]);
    assert_eq!(
        value["results"][0]["feedback"],
        json!({"message": "destination feedback"})
    );
    assert!(!owned.result.output.contains("mem://note"), "{}", owned.result.output);
    assert!(!owned.presentation.summary.contains("mem://note"), "{}", owned.presentation.summary);
    for segment in &owned.presentation.result_segments {
        let markdown = segment.text.as_str();
        assert!(!markdown.contains("mem://note"), "{markdown}");
    }
    assert!(feedback_source.0.lock().unwrap().requests.is_empty());
}

#[tokio::test]
async fn forwarded_move_is_rejected_without_applying_either_endpoint() {
    let (temp, root, target) = fixture(json!([
        {"path": "alias://*", "action": "allow"},
        {"path": "mem://*", "action": "allow"}
    ]))
    .await;
    target
        .0
        .lock()
        .unwrap()
        .files
        .insert("source".into(), ("mem old source\n".into(), 1));
    let disk_target = temp.path().join("move-forwarded-disk-target.txt");
    std::fs::write(&disk_target, "disk old\n").unwrap();
    let alias = provider_with(
        Some(VirtualFileRoute::Local),
        &[
            ("local", "alias old source\n"),
            ("local-dest", "alias old destination\n"),
        ],
    );
    set_route_for(&alias, "source", virtual_forward("mem://source"));
    set_route_for(&alias, "local", VirtualFileRoute::Local);
    set_route_for(&alias, "local-dest", VirtualFileRoute::Local);
    set_route_for(&alias, "forward-dest", virtual_forward("mem://destination"));
    set_route_for(&alias, "disk-dest", disk_forward(disk_target.clone(), None));
    register_provider(&root, "alias", &alias);
    let scope = caller(&root);

    let forwarded_source_input = "*** Begin Patch\n*** Update File: alias://source\n*** Move to: alias://local-dest\n@@\n-mem old source\n+new source\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input": forwarded_source_input})).await;
    let value = envelope(&result, "failure", &["alias://source", "alias://local-dest"]);
    for outcome in value["results"].as_array().unwrap() {
        assert_eq!(outcome["status"], "failure");
    }
    assert!(!result.output.contains("mem://source"), "{}", result.output);
    {
        let state = target.0.lock().unwrap();
        assert_eq!(state.files["source"], ("mem old source\n".into(), 1));
        assert!(!state.files.contains_key("destination"));
        assert!(state.commits.is_empty());
    }
    {
        let state = alias.0.lock().unwrap();
        assert_eq!(state.files["local"], ("alias old source\n".into(), 1));
        assert_eq!(state.files["local-dest"], ("alias old destination\n".into(), 1));
        assert!(state.requests.is_empty());
        assert!(state.commits.is_empty());
    }

    let forwarded_destination_input = "*** Begin Patch\n*** Update File: alias://local\n*** Move to: alias://forward-dest\n@@\n-alias old source\n+new source\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input": forwarded_destination_input})).await;
    let value = envelope(&result, "failure", &["alias://local", "alias://forward-dest"]);
    for outcome in value["results"].as_array().unwrap() {
        assert_eq!(outcome["status"], "failure");
    }
    assert!(!result.output.contains("mem://destination"), "{}", result.output);
    {
        let state = target.0.lock().unwrap();
        assert_eq!(state.files["source"], ("mem old source\n".into(), 1));
        assert!(!state.files.contains_key("destination"));
        assert!(state.commits.is_empty());
    }
    {
        let state = alias.0.lock().unwrap();
        assert_eq!(state.files["local"], ("alias old source\n".into(), 1));
        assert_eq!(state.files["local-dest"], ("alias old destination\n".into(), 1));
        assert!(state.requests.is_empty());
        assert!(state.commits.is_empty());
    }

    let forwarded_disk_input = "*** Begin Patch\n*** Update File: alias://local\n*** Move to: alias://disk-dest\n@@\n-alias old source\n+new source\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input": forwarded_disk_input})).await;
    let value = envelope(&result, "failure", &["alias://local", "alias://disk-dest"]);
    for outcome in value["results"].as_array().unwrap() {
        assert_eq!(outcome["status"], "failure");
    }
    assert!(
        !result.output.contains("move-forwarded-disk-target.txt"),
        "{}",
        result.output
    );
    assert_eq!(std::fs::read_to_string(&disk_target).unwrap(), "disk old\n");
    {
        let state = alias.0.lock().unwrap();
        assert_eq!(state.files["local"], ("alias old source\n".into(), 1));
        assert!(state.requests.is_empty());
        assert!(state.commits.is_empty());
    }
}

#[tokio::test]
async fn forwarded_cycles_and_ninth_forward_fail_before_content_io() {
    let (_cycle_temp, cycle_root, _mem) = fixture(json!([
        {"path": "cyclea://*", "action": "allow"},
        {"path": "cycleb://*", "action": "allow"}
    ]))
    .await;
    let a = provider_with(
        Some(virtual_forward("cycleb://x")),
        &[("x", "a-local-fallback\n")],
    );
    let b = provider_with(
        Some(virtual_forward("cyclea://x")),
        &[("x", "b-local-fallback\n")],
    );
    register_provider(&cycle_root, "cyclea", &a);
    register_provider(&cycle_root, "cycleb", &b);
    let scope = caller(&cycle_root);
    let result = run(&scope, "read", json!({"path": "cyclea://x"})).await;
    let value = envelope(&result, "failure", &["cyclea://x"]);
    assert!(value["results"][0]["error"].is_string());
    assert!(!result.output.contains("a-local-fallback"), "{}", result.output);
    assert!(!result.output.contains("b-local-fallback"), "{}", result.output);
    assert!(!result.output.contains("cycleb://x"), "{}", result.output);
    for provider in [&a, &b] {
        let state = provider.0.lock().unwrap();
        assert!(state.requests.is_empty(), "cycle must fail before content I/O");
        assert!(state.commits.is_empty());
    }

    let mut eight_rules = Vec::new();
    for index in 0..9 {
        eight_rules.push(json!({"path": format!("f{index}://*"), "action": "allow"}));
    }
    let (_eight_temp, eight_root, _mem) = fixture(Value::Array(eight_rules)).await;
    let mut eight_providers = Vec::new();
    for index in 0..9 {
        let route = if index < 8 {
            Some(virtual_forward(&format!("f{}://x", index + 1)))
        } else {
            None
        };
        let provider = provider_with(route, &[]);
        let body = if index == 8 {
            "deep-body\n".to_string()
        } else {
            format!("local-{index}\n")
        };
        provider.0.lock().unwrap().files.insert("x".into(), (body, 1));
        register_provider(&eight_root, &format!("f{index}"), &provider);
        eight_providers.push(provider);
    }
    let scope = caller(&eight_root);
    let result = run(&scope, "read", json!({"path": "f0://x"})).await;
    let value = envelope(&result, "success", &["f0://x"]);
    assert!(value["results"][0]["output"].as_str().unwrap().contains("deep-body"));
    assert!(!result.output.contains("local-"), "{}", result.output);
    let mut chain_scope = None;
    for (index, provider) in eight_providers.iter().enumerate() {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.route_requests.len(), 1, "hop {index} route called once");
        assert_eq!(state.route_requests[0].intent, FileOperation::Read);
        assert_eq!(state.route_requests[0].path, "x");
        assert_invocation_scope_runs(&state.route_scopes, &state.route_lineages, scope.id(), 1);
        if let Some(expected) = chain_scope {
            assert_eq!(state.route_scopes[0], expected, "all hops share one invocation scope");
        } else {
            chain_scope = Some(state.route_scopes[0]);
        }
        if index == 8 {
            assert_eq!(state.requests.len(), 1);
            assert_eq!(state.requests[0].intent, FileOperation::Read);
            assert_invocation_scope_runs(&state.scopes, &state.lineages, scope.id(), 1);
        } else {
            assert!(state.requests.is_empty(), "intermediate hop {index} must not read content");
            assert!(state.commits.is_empty());
        }
    }

    let mut nine_rules = Vec::new();
    for index in 0..10 {
        nine_rules.push(json!({"path": format!("f{index}://*"), "action": "allow"}));
    }
    let (_nine_temp, nine_root, _mem) = fixture(Value::Array(nine_rules)).await;
    let mut nine_providers = Vec::new();
    for index in 0..10 {
        let route = if index < 9 {
            Some(virtual_forward(&format!("f{}://x", index + 1)))
        } else {
            None
        };
        let provider = provider_with(route, &[]);
        let body = if index == 9 {
            "deep-body\n".to_string()
        } else {
            format!("local-{index}\n")
        };
        provider.0.lock().unwrap().files.insert("x".into(), (body, 1));
        register_provider(&nine_root, &format!("f{index}"), &provider);
        nine_providers.push(provider);
    }
    let scope = caller(&nine_root);
    let result = run(&scope, "read", json!({"path": "f0://x"})).await;
    let value = envelope(&result, "failure", &["f0://x"]);
    assert!(value["results"][0]["error"].is_string());
    assert!(!result.output.contains("local-0"), "{}", result.output);
    assert!(!result.output.contains("deep-body"), "{}", result.output);
    assert!(!result.output.contains("f9://x"), "{}", result.output);
    for provider in &nine_providers {
        let state = provider.0.lock().unwrap();
        assert!(state.requests.is_empty(), "ninth forward must fail before content I/O");
        assert!(state.commits.is_empty());
    }
}

#[tokio::test]
async fn forwarded_checked_roots_enforce_within_at_file_handles() {
    let (temp, root, _mem) = fixture(json!([
        {"path": "alias://*", "action": "allow"}
    ]))
    .await;
    let workspace = temp.path().canonicalize().unwrap();
    let resources = workspace.join("resources-root");
    let trusted = resources.join("trusted-root");
    std::fs::create_dir_all(&trusted).unwrap();
    let inside = trusted.join("inside.txt");
    std::fs::write(&inside, "inside-body\n").unwrap();
    let source = provider_with(
        Some(disk_forward(inside.clone(), Some(vec![resources.clone(), trusted.clone()]))),
        &[("note", "source-local-fallback\n")],
    );
    register_provider(&root, "alias", &source);
    let scope = caller(&root);

    let read = run(&scope, "read", json!({"path": "alias://both"})).await;
    let value = envelope(&read, "success", &["alias://both"]);
    assert!(value["results"][0]["output"].as_str().unwrap().contains("inside-body"));
    assert!(!read.output.contains("inside.txt"), "{}", read.output);
    assert!(!read.output.contains("resources-root"), "{}", read.output);

    let only_resources = resources.join("only-resources.txt");
    std::fs::write(&only_resources, "only-body\n").unwrap();
    set_route(
        &source,
        disk_forward(only_resources.clone(), Some(vec![resources.clone(), trusted.clone()])),
    );
    let result = run(&scope, "read", json!({"path": "alias://only-resources"})).await;
    let value = envelope(&result, "failure", &["alias://only-resources"]);
    assert!(value["results"][0]["error"].is_string());
    assert!(!result.output.contains("only-body"), "{}", result.output);
    assert!(!result.output.contains("only-resources.txt"), "{}", result.output);

    let outside = workspace.join("outside-root.txt");
    std::fs::write(&outside, "outside-body\n").unwrap();
    set_route(&source, disk_forward(outside.clone(), Some(vec![resources.clone()])));
    let result = run(&scope, "read", json!({"path": "alias://outside"})).await;
    let value = envelope(&result, "failure", &["alias://outside"]);
    assert!(value["results"][0]["error"].is_string());
    assert!(!result.output.contains("outside-body"), "{}", result.output);
    assert!(!result.output.contains("outside-root.txt"), "{}", result.output);

    let created = resources.join("created.txt");
    set_route(&source, disk_forward(created.clone(), Some(vec![resources.clone()])));
    let written = run(&scope, "write", json!({"path": "alias://note", "content": "created-body\n"})).await;
    envelope(&written, "success", &["alias://note"]);
    assert!(!written.output.contains("created.txt"), "{}", written.output);
    assert_eq!(std::fs::read_to_string(&created).unwrap(), "created-body\n");
    let edit_input =
        "*** Begin Patch\n*** Update File: alias://note\n@@\n-created-body\n+edited-body\n*** End Patch\n";
    let edited = run(&scope, "edit", json!({"input": edit_input})).await;
    envelope(&edited, "success", &["alias://note"]);
    assert_eq!(std::fs::read_to_string(&created).unwrap(), "edited-body\n");
    let delete_input = "*** Begin Patch\n*** Delete File: alias://note\n*** End Patch\n";
    let deleted = run(&scope, "edit", json!({"input": delete_input})).await;
    envelope(&deleted, "success", &["alias://note"]);
    assert!(!created.exists());

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        let outside_dir = workspace.join("outside-dir");
        std::fs::create_dir(&outside_dir).unwrap();
        let outside_file = outside_dir.join("escape.txt");
        std::fs::write(&outside_file, "escape-body\n").unwrap();
        let link = resources.join("escape-link.txt");
        symlink(&outside_file, &link).unwrap();
        set_route(&source, disk_forward(link.clone(), Some(vec![resources.clone()])));
        let result = run(&scope, "read", json!({"path": "alias://escape"})).await;
        let value = envelope(&result, "failure", &["alias://escape"]);
        assert!(value["results"][0]["error"].is_string());
        assert!(!result.output.contains("escape-body"), "{}", result.output);
        assert!(!result.output.contains("escape-link.txt"), "{}", result.output);

        let link_dir = resources.join("escape-dir");
        symlink(&outside_dir, &link_dir).unwrap();
        let escape_write = link_dir.join("new.txt");
        set_route(&source, disk_forward(escape_write.clone(), Some(vec![resources.clone()])));
        let result = run(
            &scope,
            "write",
            json!({"path": "alias://escape-write", "content": "must not escape\n"}),
        )
        .await;
        envelope(&result, "failure", &["alias://escape-write"]);
        assert!(!outside_dir.join("new.txt").exists(), "write escaped checked root");
        assert!(!result.output.contains("escape-dir"), "{}", result.output);
    }

    let valid = resources.join("valid.txt");
    std::fs::write(&valid, "valid-body\n").unwrap();
    for invalid in [
        disk_forward(valid.clone(), Some(vec![])),
        disk_forward(valid.clone(), Some(vec![PathBuf::from("relative-root")])),
        disk_forward(PathBuf::from("relative-disk.txt"), None),
    ] {
        set_route(&source, invalid);
        let result = run(&scope, "read", json!({"path": "alias://invalid"})).await;
        let value = envelope(&result, "failure", &["alias://invalid"]);
        assert!(value["results"][0]["error"].is_string());
        assert!(!result.output.contains("valid-body"), "{}", result.output);
        assert!(!result.output.contains("relative-root"), "{}", result.output);
        assert!(!result.output.contains("relative-disk.txt"), "{}", result.output);
    }
    let source_state = source.0.lock().unwrap();
    assert!(source_state.requests.is_empty());
    assert!(source_state.commits.is_empty());
}

#[tokio::test]
async fn forwarded_hashline_credit_stays_with_chain_and_destination_version() {
    let (_temp, root, target) = fixture_with(
        json!([
            {"path": "alias://*", "action": "allow"},
            {"path": "alias2://*", "action": "allow"},
            {"path": "mem://*", "action": "allow"}
        ]),
        json!({"edit_mode": "hashline"}),
    )
    .await;
    target.0.lock().unwrap().files.insert("note".into(), ("original\n".into(), 1));
    let source = provider_with(
        Some(virtual_forward("mem://note")),
        &[("note", "source-local-fallback\n")],
    );
    let other_alias = provider_with(Some(virtual_forward("mem://note")), &[]);
    register_provider(&root, "alias", &source);
    register_provider(&root, "alias2", &other_alias);
    let scope = caller(&root);

    let read = run(&scope, "read", json!({"path": "alias://note"})).await;
    let value = envelope(&read, "success", &["alias://note"]);
    let alias_header = first_header(&value);
    assert!(alias_header.starts_with("[alias://note#"), "{alias_header}");
    let alias_tag = header_tag(&alias_header);
    let direct_input = format!("[mem://note#{alias_tag}]\nPUT 1.=1:\n+changed\n");
    let result = run(&scope, "edit", json!({"input": direct_input})).await;
    envelope(&result, "failure", &["mem://note"]);
    {
        let state = target.0.lock().unwrap();
        assert_eq!(state.files["note"], ("original\n".into(), 1));
        assert!(state.commits.is_empty());
    }
    let other_alias_input = format!("[alias2://note#{alias_tag}]\nPUT 1.=1:\n+via-other-alias\n");
    let result = run(&scope, "edit", json!({"input": other_alias_input})).await;
    envelope(&result, "failure", &["alias2://note"]);
    {
        let state = target.0.lock().unwrap();
        assert_eq!(state.files["note"], ("original\n".into(), 1));
        assert!(state.commits.is_empty());
    }
    let accepted_input = format!("{alias_header}\nPUT 1.=1:\n+changed\n");
    let result = run(&scope, "edit", json!({"input": accepted_input})).await;
    envelope(&result, "success", &["alias://note"]);
    assert_eq!(target.0.lock().unwrap().files["note"], ("changed\n".into(), 2));

    let direct_read = run(&scope, "read", json!({"path": "mem://note"})).await;
    let value = envelope(&direct_read, "success", &["mem://note"]);
    let direct_header = first_header(&value);
    assert!(direct_header.starts_with("[mem://note#"), "{direct_header}");
    let direct_input = format!("{direct_header}\nPUT 1.=1:\n+direct-edited\n");
    let result = run(&scope, "edit", json!({"input": direct_input})).await;
    envelope(&result, "success", &["mem://note"]);
    assert_eq!(target.0.lock().unwrap().files["note"], ("direct-edited\n".into(), 3));

    // The alias chain earned v2 credit from its own accepted edit, but has no v3 credit:
    // a direct-route read tag for v3 must not authorize an edit through the alias chain.
    let direct_read_v3 = run(&scope, "read", json!({"path": "mem://note"})).await;
    let value = envelope(&direct_read_v3, "success", &["mem://note"]);
    let direct_v3_header = first_header(&value);
    assert!(direct_v3_header.starts_with("[mem://note#"), "{direct_v3_header}");
    let direct_v3_tag = header_tag(&direct_v3_header);
    let alias_input = format!("[alias://note#{direct_v3_tag}]\nPUT 1.=1:\n+from-direct\n");
    let result = run(&scope, "edit", json!({"input": alias_input})).await;
    envelope(&result, "failure", &["alias://note"]);
    {
        let state = target.0.lock().unwrap();
        assert_eq!(state.files["note"], ("direct-edited\n".into(), 3));
        assert_eq!(state.commits.len(), 2);
    }

    let stale_read = run(&scope, "read", json!({"path": "alias://note"})).await;
    let value = envelope(&stale_read, "success", &["alias://note"]);
    let stale_header = first_header(&value);
    let write = run(&scope, "write", json!({"path": "mem://note", "content": "mutated\n"})).await;
    envelope(&write, "success", &["mem://note"]);
    let stale_input = format!("{stale_header}\nPUT 1.=1:\n+stale\n");
    let result = run(&scope, "edit", json!({"input": stale_input})).await;
    envelope(&result, "failure", &["alias://note"]);
    {
        let state = target.0.lock().unwrap();
        assert_eq!(state.files["note"], ("mutated\n".into(), 4));
        assert_eq!(state.commits.len(), 3);
    }
    let source_state = source.0.lock().unwrap();
    assert!(source_state.requests.is_empty());
    assert!(source_state.commits.is_empty());
    assert!(source_state.route_requests.iter().all(|request| request.path == "note"));
    drop(source_state);
    let other_state = other_alias.0.lock().unwrap();
    assert!(other_state.requests.is_empty());
    assert!(other_state.commits.is_empty());
}

#[tokio::test]
async fn forwarded_hashline_credit_is_invalidated_by_destination_reregistration() {
    let temp = TempDir::new().unwrap();
    let (root, _extension) = initialized(section_with(temp.path(), json!({
        "edit_mode": "hashline",
        "virtual_files": [
            {"path": "alias://*", "action": "allow"},
            {"path": "mem://*", "action": "allow"}
        ]
    })))
    .await;
    let target = provider_with(None, &[("note", "original\n")]);
    let registration = register_provider(&root, "mem", &target);
    let source = provider_with(Some(virtual_forward("mem://note")), &[]);
    register_provider(&root, "alias", &source);
    let scope = caller(&root);

    let read = run(&scope, "read", json!({"path": "alias://note"})).await;
    let value = envelope(&read, "success", &["alias://note"]);
    let stale_header = first_header(&value);
    let registry = root.require_service::<VirtualFileRegistry>().unwrap();
    registry.unregister(&registration).unwrap();
    let replacement = provider_with(None, &[("note", "original\n")]);
    register_provider(&root, "mem", &replacement);
    let input = format!("{stale_header}\nPUT 1.=1:\n+changed\n");
    let result = run(&scope, "edit", json!({"input": input})).await;
    envelope(&result, "failure", &["alias://note"]);
    {
        let state = replacement.0.lock().unwrap();
        assert_eq!(state.files["note"], ("original\n".into(), 1));
        assert!(state.commits.is_empty());
    }
    assert_eq!(target.0.lock().unwrap().files["note"], ("original\n".into(), 1));
}

#[tokio::test]
async fn forwarded_missing_disk_edit_creates_file_under_checked_roots() {
    let (temp, root, _mem) = fixture(json!([
        {"path": "alias://*", "action": "allow"}
    ]))
    .await;
    let workspace = temp.path().canonicalize().unwrap();
    let resources = workspace.join("resources-edit");
    std::fs::create_dir(&resources).unwrap();
    let target = resources.join("created-by-edit.txt");
    assert!(!target.exists());
    let source = provider_with(
        Some(disk_forward(target.clone(), Some(vec![resources.clone()]))),
        &[("new", "source-local-fallback\n")],
    );
    register_provider(&root, "alias", &source);
    let scope = caller(&root);

    let input = "*** Begin Patch\n*** Add File: alias://new\n+created by edit\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input": input})).await;
    envelope(&result, "success", &["alias://new"]);
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "created by edit\n");
    assert!(!result.output.contains("created-by-edit.txt"), "{}", result.output);
    assert!(!result.output.contains("resources-edit"), "{}", result.output);

    let read = run(&scope, "read", json!({"path": "alias://new"})).await;
    let value = envelope(&read, "success", &["alias://new"]);
    assert!(value["results"][0]["output"].as_str().unwrap().contains("created by edit"));
    let source_state = source.0.lock().unwrap();
    assert!(source_state.requests.is_empty());
    assert!(source_state.commits.is_empty());
}

#[tokio::test]
async fn forwarded_duplicate_alias_does_not_inherit_hashline_credit() {
    let (_temp, root, target) = fixture_with(
        json!([
            {"path": "one://*", "action": "allow"},
            {"path": "two://*", "action": "allow"},
            {"path": "mem://*", "action": "allow"}
        ]),
        json!({"edit_mode": "hashline"}),
    )
    .await;
    target.0.lock().unwrap().files.insert("note".into(), ("original\n".into(), 1));
    let one = provider_with(Some(virtual_forward("mem://note")), &[]);
    let two = provider_with(Some(virtual_forward("mem://note")), &[]);
    register_provider(&root, "one", &one);
    register_provider(&root, "two", &two);
    let scope = caller(&root);

    let read = run(&scope, "read", json!({"path": "one://note"})).await;
    let value = envelope(&read, "success", &["one://note"]);
    let one_header = first_header(&value);
    let tag = header_tag(&one_header);
    let input = format!(
        "{one_header}\nPUT 1.=1:\n+new\n[two://note#{tag}]\nPUT 1.=1:\n+new"
    );
    let result = run(&scope, "edit", json!({"input": input})).await;
    let value: Value = serde_json::from_str(&result.output).unwrap();
    let results = value["results"].as_array().unwrap();
    assert_eq!(results.len(), 2, "{}", result.output);
    assert_eq!(results[0]["path"], "one://note");
    assert_eq!(results[1]["path"], "two://note");
    assert_eq!(results[1]["status"], "failure", "{}", result.output);
    if let Some(error) = results[1]["error"].as_str() {
        assert!(!error.contains("one://note"), "{}", result.output);
    }
    if let Some(output) = results[1]["output"].as_str() {
        assert!(!output.contains("one://note"), "{}", result.output);
    }
    let state = target.0.lock().unwrap();
    assert!(state.commits.len() <= 1, "duplicate aliases must share at most one content effect");
    if results[0]["status"] == "success" {
        assert_eq!(state.commits.len(), 1, "{}", result.output);
        assert_eq!(state.files["note"].0, "new\n");
    } else {
        assert!(state.commits.is_empty(), "{}", result.output);
        assert_eq!(state.files["note"], ("original\n".into(), 1));
    }
}

#[tokio::test]
async fn forwarded_duplicate_aliases_with_own_credit_share_one_effect() {
    let (_temp, root, target) = fixture_with(
        json!([
            {"path": "one://*", "action": "allow"},
            {"path": "two://*", "action": "allow"},
            {"path": "mem://*", "action": "allow"}
        ]),
        json!({"edit_mode": "hashline"}),
    )
    .await;
    target.0.lock().unwrap().files.insert("note".into(), ("original\n".into(), 1));
    let one = provider_with(Some(virtual_forward("mem://note")), &[]);
    let two = provider_with(Some(virtual_forward("mem://note")), &[]);
    register_provider(&root, "one", &one);
    register_provider(&root, "two", &two);
    let scope = caller(&root);
    let one_read = run(&scope, "read", json!({"path": "one://note"})).await;
    let one_value = envelope(&one_read, "success", &["one://note"]);
    let one_header = first_header(&one_value);
    assert!(one_header.starts_with("[one://note#"), "{one_header}");
    let two_read = run(&scope, "read", json!({"path": "two://note"})).await;
    let two_value = envelope(&two_read, "success", &["two://note"]);
    let two_header = first_header(&two_value);
    assert!(two_header.starts_with("[two://note#"), "{two_header}");
    target.0.lock().unwrap().requests.clear();

    let input = format!("{one_header}\nPUT 1.=1:\n+new\n{two_header}\nPUT 1.=1:\n+new");
    let result = run(&scope, "edit", json!({"input": input})).await;
    let value = envelope(&result, "success", &["one://note", "two://note"]);
    for outcome in value["results"].as_array().unwrap() {
        assert_eq!(outcome["status"], "success");
    }
    if let Some(output) = value["results"][1]["output"].as_str() {
        assert!(!output.contains("[one://note#"), "{}", result.output);
    }
    let state = target.0.lock().unwrap();
    assert_eq!(state.files["note"], ("new\n".into(), 2));
    assert_eq!(state.commits.len(), 1, "duplicate aliases must share one content effect");
    assert_eq!(
        state.requests.len(),
        2,
        "deduplicated destination performs one preimage read and one commit"
    );
}

#[tokio::test]
async fn forwarded_nonregular_disk_destinations_fail_closed() {
    let (temp, root, _mem) = fixture(json!([
        {"path": "alias://*", "action": "allow"}
    ]))
    .await;
    let workspace = temp.path().canonicalize().unwrap();
    let directory = workspace.join("directory-target");
    std::fs::create_dir(&directory).unwrap();
    let source = provider_with(
        Some(disk_forward(directory.clone(), Some(vec![workspace.clone()]))),
        &[("directory", "source-local-fallback\n")],
    );
    register_provider(&root, "alias", &source);
    let scope = caller(&root);

    let read = run(&scope, "read", json!({"path": "alias://directory"})).await;
    let value = envelope(&read, "failure", &["alias://directory"]);
    assert!(value["results"][0]["error"].is_string());
    assert!(!read.output.contains("directory-target"), "{}", read.output);
    let write = run(
        &scope,
        "write",
        json!({"path": "alias://directory", "content": "must not replace\n"}),
    )
    .await;
    let value = envelope(&write, "failure", &["alias://directory"]);
    assert!(value["results"][0]["error"].is_string());
    assert!(directory.is_dir());
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 0);
    assert!(!write.output.contains("directory-target"), "{}", write.output);
    assert!(source.0.lock().unwrap().requests.is_empty());

    #[cfg(unix)]
    {
        use std::process::{Command, Stdio};

        let fifo = workspace.join("fifo-target");
        let status = Command::new("mkfifo").arg(&fifo).status().expect("mkfifo");
        assert!(status.success(), "mkfifo failed");
        set_route(&source, disk_forward(fifo.clone(), Some(vec![workspace.clone()])));
        let mut writer = Command::new("sh")
            .arg("-c")
            .arg("printf probe > \"$1\"")
            .arg("sh")
            .arg(&fifo)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn FIFO writer");
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            run(&scope, "read", json!({"path": "alias://fifo"})),
        )
        .await;
        let _ = writer.kill();
        let _ = writer.wait();
        let result = outcome.expect("FIFO read must fail closed without blocking");
        let value = envelope(&result, "failure", &["alias://fifo"]);
        assert!(value["results"][0]["error"].is_string());
        assert!(!result.output.contains("probe"), "{}", result.output);
        assert!(!result.output.contains("fifo-target"), "{}", result.output);
        assert!(source.0.lock().unwrap().requests.is_empty());
    }
}

#[tokio::test]
async fn forwarded_duplicate_endpoints_deduplicate_and_reject_conflicts() {
    let (_temp, root, target) = fixture(json!([
        {"path": "one://*", "action": "allow"},
        {"path": "two://*", "action": "allow"},
        {"path": "mem://*", "action": "allow"}
    ]))
    .await;
    target.0.lock().unwrap().files.insert("note".into(), ("old\n".into(), 1));
    let one = provider_with(Some(virtual_forward("mem://note")), &[]);
    let two = provider_with(Some(virtual_forward("mem://note")), &[]);
    register_provider(&root, "one", &one);
    register_provider(&root, "two", &two);
    let scope = caller(&root);

    let input = "*** Begin Patch\n*** Update File: one://note\n@@\n-old\n+new\n*** Update File: two://note\n@@\n-old\n+new\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input": input})).await;
    let value = envelope(&result, "success", &["one://note", "two://note"]);
    for outcome in value["results"].as_array().unwrap() {
        assert_eq!(outcome["status"], "success");
    }
    {
        let state = target.0.lock().unwrap();
        assert_eq!(state.files["note"], ("new\n".into(), 2));
        assert_eq!(state.commits.len(), 1, "duplicate destination must commit once");
        assert_eq!(
            state.requests.len(),
            2,
            "deduplicated destination performs one preimage read and one commit"
        );
        assert!(state
            .requests
            .iter()
            .all(|request| request.intent == FileOperation::Edit && request.path == "note"));
    }
    {
        let one_state = one.0.lock().unwrap();
        assert_eq!(one_state.route_requests.len(), 1);
        assert!(one_state.requests.is_empty());
        assert!(one_state.commits.is_empty());
    }
    {
        let two_state = two.0.lock().unwrap();
        assert_eq!(two_state.route_requests.len(), 1);
        assert!(two_state.requests.is_empty());
        assert!(two_state.commits.is_empty());
    }

    let conflict_input = "*** Begin Patch\n*** Update File: one://note\n@@\n-new\n+one-body\n*** Update File: two://note\n@@\n-new\n+two-body\n*** End Patch\n";
    let result = run(&scope, "edit", json!({"input": conflict_input})).await;
    let value = envelope(&result, "failure", &["one://note", "two://note"]);
    for outcome in value["results"].as_array().unwrap() {
        assert_eq!(outcome["status"], "failure");
    }
    assert!(!result.output.contains("mem://note"), "{}", result.output);
    let state = target.0.lock().unwrap();
    assert_eq!(state.files["note"], ("new\n".into(), 2));
    assert_eq!(state.commits.len(), 1, "conflicting destinations must not commit");
    assert_eq!(state.requests.len(), 2, "conflict must be rejected before preimage I/O");
}

#[tokio::test]
async fn forwarded_read_selection_keeps_original_target_privacy_and_hint() {
    let (temp, root, target) = fixture(json!([
        {"path": "alias://*", "action": "allow"},
        {"path": "diskalt://*", "action": "allow"},
        {"path": "mem://*", "action": "allow"}
    ]))
    .await;
    target
        .0
        .lock()
        .unwrap()
        .files
        .insert("note".into(), ("zero\none\ntwo\nthree\n".into(), 1));
    let virtual_source = provider_with(
        Some(virtual_forward("mem://note")),
        &[("note", "source-local-fallback\n")],
    );
    register_provider(&root, "alias", &virtual_source);

    let workspace = temp.path().canonicalize().unwrap();
    let disk_target = temp.path().join("forwarded-disk-secret-9f2.txt");
    std::fs::write(&disk_target, "disk-zero\ndisk-one\ndisk-two\ndisk-three\n").unwrap();
    let disk_source = provider_with(
        Some(disk_forward(disk_target.clone(), Some(vec![workspace]))),
        &[],
    );
    register_provider(&root, "diskalt", &disk_source);
    let scope = caller(&root);

    let virtual_request = call(
        "forward-virtual-slice",
        "read",
        json!({
            "path": "alias://note",
            "description": "Inspect virtual slice",
            "start_line": 2,
            "end_line": 3
        }),
    );
    let virtual_owned = execute_owned(&root, &scope, virtual_request.clone()).await;
    let value = envelope(&virtual_owned.result, "success", &["alias://note"]);
    assert_eq!(value["results"][0]["output"], "one\ntwo\n");
    for leaked in ["mem://note", "source-local-fallback", "zero", "three"] {
        assert!(
            !virtual_owned.result.output.contains(leaked),
            "forwarded virtual read leaked {leaked:?}: {}",
            virtual_owned.result.output
        );
    }
    assert_eq!(virtual_owned.presentation.title, "Inspect virtual slice");
    assert_eq!(
        virtual_owned.presentation.target.as_deref(),
        Some("alias://note:2-3")
    );
    let virtual_replay = replay_owned_summary(&virtual_request, &virtual_owned);
    assert_eq!(virtual_replay.title, virtual_owned.presentation.title);
    assert_eq!(virtual_replay.target, virtual_owned.presentation.target);

    let disk_request = call(
        "forward-disk-slice",
        "read",
        json!({
            "path": "diskalt://note",
            "description": "Inspect disk slice",
            "start_line": 2,
            "end_line": 3
        }),
    );
    let disk_owned = execute_owned(&root, &scope, disk_request.clone()).await;
    let value = envelope(&disk_owned.result, "success", &["diskalt://note"]);
    assert_eq!(value["results"][0]["output"], "disk-one\ndisk-two\n");
    for leaked in [
        "forwarded-disk-secret-9f2",
        "disk-zero",
        "disk-three",
    ] {
        assert!(
            !disk_owned.result.output.contains(leaked),
            "forwarded disk read leaked {leaked:?}: {}",
            disk_owned.result.output
        );
    }
    assert_eq!(disk_owned.presentation.title, "Inspect disk slice");
    assert_eq!(
        disk_owned.presentation.target.as_deref(),
        Some("diskalt://note:2-3")
    );
    let disk_replay = replay_owned_summary(&disk_request, &disk_owned);
    assert_eq!(disk_replay.title, disk_owned.presentation.title);
    assert_eq!(disk_replay.target, disk_owned.presentation.target);

    assert!(virtual_source.0.lock().unwrap().requests.is_empty());
    assert!(disk_source.0.lock().unwrap().requests.is_empty());
    let reads: Vec<_> = target
        .0
        .lock()
        .unwrap()
        .requests
        .iter()
        .map(|request| (request.intent, request.path.clone()))
        .collect();
    assert_eq!(reads, vec![(FileOperation::Read, "note".to_string())]);
}

#[tokio::test]
async fn approval_preview_forwarded_hops_reuse_invocation_preview() {
    let (_temp, root, target) = fixture(json!([
        {"path": "alias://secret", "operation": "read", "action": "ask"},
        {"path": "mem://secret", "operation": "read", "action": "ask"}
    ]))
    .await;
    target
        .0
        .lock()
        .unwrap()
        .files
        .insert("secret".into(), ("target-body\n".into(), 1));
    let source = provider_with(
        Some(virtual_forward("mem://secret")),
        &[("secret", "source-body\n")],
    );
    register_provider(&root, "alias", &source);
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);
    let expected_preview = FileApprovalPreview::Read {
        start_line: Some(1),
        end_line: Some(1),
        start_char: Some(1),
        end_char: Some(4),
        default_read_chars: 8_000,
        content: None,
    };
    let target_for_check = target.clone();
    let source_for_check = source.clone();
    let expected_for_check = expected_preview.clone();
    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call(
            "preview-forward-virtual",
            "read",
            json!({
                "path": "alias://secret",
                "start_line": 1,
                "end_line": 1,
                "start_char": 1,
                "end_char": 4
            }),
        )],
        move |request| {
            assert!(
                target_for_check.0.lock().unwrap().requests.is_empty(),
                "target provider content read before approval"
            );
            assert!(target_for_check.0.lock().unwrap().commits.is_empty());
            assert!(
                source_for_check.0.lock().unwrap().requests.is_empty(),
                "forwarding provider content read before approval"
            );
            match &request.operation {
                ApprovalOperation::VirtualFile {
                    action,
                    path,
                    destination,
                } => {
                    assert_eq!(*action, FileOperation::Read);
                    assert!(destination.is_none());
                    assert!(
                        path == "alias://secret" || path == "mem://secret",
                        "unexpected hop path: {path}"
                    );
                }
                other => panic!("unexpected approval operation: {other:?}"),
            }
            assert_eq!(request.preview, Some(expected_for_check.clone()));
            ApprovalResponse::Allow
        },
    )
    .await;
    let value = envelope(&results[0], "success", &["alias://secret"]);
    assert_eq!(approvals.len(), 2, "both virtual hops require approval");
    assert_eq!(
        approvals
            .iter()
            .map(|request| match &request.operation {
                ApprovalOperation::VirtualFile { path, .. } => path.as_str(),
                other => panic!("unexpected approval operation: {other:?}"),
            })
            .collect::<Vec<_>>(),
        vec!["alias://secret", "mem://secret"]
    );
    assert_eq!(value["results"][0]["output"], "targ");
    assert!(!results[0].output.contains("mem://secret"), "{}", results[0].output);

    let disk_temp = TempDir::new().unwrap();
    let workspace = disk_temp.path().canonicalize().unwrap();
    let disk_file = workspace.join("disk-preview-approval.txt");
    std::fs::write(&disk_file, "disk approval body\n").unwrap();
    let canonical_file = disk_file.canonicalize().unwrap();
    let (disk_root, _extension) = initialized(section_with(
        &workspace,
        json!({
            "edit_mode": "apply_patch",
            "file_policy": [{"path": "disk-preview-approval.txt", "operation": "read", "action": "ask"}],
            "virtual_files": [{"path": "alias://disk-note", "operation": "read", "action": "ask"}]
        }),
    ))
    .await;
    let disk_source = provider_with(
        Some(disk_forward(disk_file.clone(), Some(vec![workspace.clone()]))),
        &[],
    );
    register_provider(&disk_root, "alias", &disk_source);
    let disk_owner = disk_root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let disk_scope = caller(&disk_root);
    let workspace_for_check = workspace.clone();
    let canonical_for_check = canonical_file.clone();
    let source_for_check = disk_source.clone();
    let disk_file_for_check = disk_file.clone();
    let (results, approvals) = execute_with_approval(
        &disk_scope,
        &disk_owner,
        vec![call(
            "preview-forward-disk",
            "read",
            json!({
                "path": "alias://disk-note",
                "start_line": 1,
                "end_line": 1
            }),
        )],
        move |request| {
            assert!(
                source_for_check.0.lock().unwrap().requests.is_empty(),
                "forwarding provider content read before approval"
            );
            assert!(source_for_check.0.lock().unwrap().commits.is_empty());
            assert_eq!(
                std::fs::read_to_string(&disk_file_for_check).unwrap(),
                "disk approval body\n"
            );
            match &request.operation {
                ApprovalOperation::VirtualFile {
                    action,
                    path,
                    destination,
                } => {
                    assert_eq!(*action, FileOperation::Read);
                    assert_eq!(path, "alias://disk-note");
                    assert!(destination.is_none());
                }
                ApprovalOperation::File {
                    action,
                    workspace_root,
                    path,
                    resolved_path,
                    destination,
                    resolved_destination,
                } => {
                    assert_eq!(*action, FileOperation::Read);
                    assert_eq!(workspace_root, &workspace_for_check);
                    assert!(path.is_absolute());
                    assert_eq!(
                        path.file_name().and_then(|name| name.to_str()),
                        Some("disk-preview-approval.txt")
                    );
                    assert_eq!(resolved_path, &canonical_for_check);
                    assert!(destination.is_none());
                    assert!(resolved_destination.is_none());
                }
                other => panic!("unexpected approval operation: {other:?}"),
            }
            assert_eq!(
                request.preview,
                Some(FileApprovalPreview::Read {
                    start_line: Some(1),
                    end_line: Some(1),
                    start_char: None,
                    end_char: None,
                    default_read_chars: 8_000,
                    content: None,
                })
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    let value = envelope(&results[0], "success", &["alias://disk-note"]);
    assert_eq!(approvals.len(), 2, "virtual and disk hops require approval");
    assert_eq!(
        value["results"][0]["output"], "disk approval body\n"
    );
    assert!(
        !results[0].output.contains("disk-preview-approval.txt"),
        "{}",
        results[0].output
    );
    assert!(matches!(
        &approvals[0].operation,
        ApprovalOperation::VirtualFile { path, .. } if path == "alias://disk-note"
    ));
    assert!(matches!(
        &approvals[1].operation,
        ApprovalOperation::File { path, .. } if path == &disk_file
    ));
}

fn pinned_read_preview(default_read_chars: usize) -> FileApprovalPreview {
    FileApprovalPreview::Read {
        start_line: None,
        end_line: None,
        start_char: None,
        end_char: None,
        default_read_chars,
        content: None,
    }
}

#[tokio::test]
async fn forwarded_multi_hop_preview_default_read_chars_pinned_across_broker_wait_reload() {
    use std::collections::HashSet;

    let temp = TempDir::new().unwrap();
    let workspace = temp.path().canonicalize().unwrap();
    let rules = json!([
        {"path": "alias://secret", "operation": "read", "action": "ask"},
        {"path": "mem://secret", "operation": "read", "action": "ask"}
    ]);
    let section_for = |default_read_chars: usize| {
        let mut section = section_with(&workspace, json!({
            "edit_mode": "apply_patch",
            "default_read_chars": default_read_chars,
            "max_output_chars": 30_000,
        }));
        section["virtual_files"] = rules.clone();
        section
    };
    let (root, authority) =
        rcode_core::Scope::new_root_with_config_source(config_document(section_for(12_000)));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    let mut run = PinnedRun::start(&extension, &root, &authority);

    let content: String = (0..150)
        .map(|line| format!("L{line:03}-{}\n", "x".repeat(94)))
        .collect();
    let target = std::sync::Arc::new(super::TextProvider::default());
    target
        .0
        .lock()
        .unwrap()
        .files
        .insert("secret".into(), (content.clone(), 1));
    register_provider(&root, "mem", &target);
    let source = provider_with(Some(virtual_forward("mem://secret")), &[]);
    register_provider(&root, "alias", &source);

    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);
    let task_scope = scope.clone();
    let first_task = tokio::spawn(async move {
        execute(
            &task_scope,
            vec![call("multi-pin", "read", json!({ "path": "alias://secret" }))],
        )
        .await
    });

    let mut seen = HashSet::new();
    let mut revision = owner.revision();
    let hop1 = loop {
        if let Some(request) = owner
            .snapshot()
            .into_iter()
            .find(|request| !seen.contains(&request.request_id))
        {
            break request;
        }
        revision = owner
            .wait_for_change(revision)
            .await
            .expect("approval owner open");
    };
    seen.insert(hop1.request_id.clone());
    assert_eq!(hop1.preview, Some(pinned_read_preview(12_000)));
    assert!(matches!(
        &hop1.operation,
        ApprovalOperation::VirtualFile { path, .. } if path == "alias://secret"
    ));

    run.reload(config_document(section_for(0))).await;
    owner
        .respond(&hop1.request_id, true, None)
        .expect("allow hop 1 after reload");

    let hop2 = loop {
        if let Some(request) = owner
            .snapshot()
            .into_iter()
            .find(|request| !seen.contains(&request.request_id))
        {
            break request;
        }
        revision = owner
            .wait_for_change(revision)
            .await
            .expect("approval owner open");
    };
    seen.insert(hop2.request_id.clone());
    assert_eq!(
        hop2.preview,
        Some(pinned_read_preview(12_000)),
        "second hop materialized after reload must keep invocation-pinned 12,000"
    );
    assert!(matches!(
        &hop2.operation,
        ApprovalOperation::VirtualFile { path, .. } if path == "mem://secret"
    ));
    owner
        .respond(&hop2.request_id, true, None)
        .expect("allow hop 2");

    let results = first_task.await.expect("first read task joins");
    assert!(!results[0].is_error, "{}", results[0].output);
    let value = envelope(&results[0], "success", &["alias://secret"]);
    let out = value["results"][0]["output"].as_str().unwrap();
    assert!(out.starts_with(&content.chars().take(12_000).collect::<String>()));
    assert!(out.contains("[omitted content:") && out.contains("15000 characters"));
    assert_eq!(value["results"][0]["truncated"], json!(true));

    // A call started after reload samples 0 and carries it on both hop previews.
    let (after, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call("after", "read", json!({ "path": "alias://secret" }))],
        |request| {
            assert_eq!(request.preview, Some(pinned_read_preview(0)));
            ApprovalResponse::Allow
        },
    )
    .await;
    assert_eq!(approvals.len(), 2);
    let after_value = envelope(&after[0], "success", &["alias://secret"]);
    let after_out = after_value["results"][0]["output"].as_str().unwrap();
    assert_eq!(after_out, content);
    assert_eq!(after_value["results"][0]["truncated"], json!(false));

    run.stop().await;
}

#[tokio::test]
async fn forwarded_read_tight_output_preserves_default_hint_and_zero_cap_truthfulness() {
    let body: String = (0..60)
        .map(|line| format!("L{line:03}-{}\n", "x".repeat(92)))
        .collect(); // 60 lines x 98 scalars = 5,880 characters, LF endings
    let rules = json!([
        {"path": "alias://*", "action": "allow"},
        {"path": "mem://*", "action": "allow"}
    ]);

    let total_chars = body.chars().count();
    assert!(total_chars > 4_000);
    let (_temp, root, mem) = fixture_with(
        rules.clone(),
        json!({ "default_read_chars": 4_000, "max_output_chars": 600 }),
    )
    .await;
    mem.0
        .lock()
        .unwrap()
        .files
        .insert("note".into(), (body.clone(), 1));
    let source = provider_with(Some(virtual_forward("mem://note")), &[]);
    register_provider(&root, "alias", &source);

    let read = run(&caller(&root), "read", json!({"path": "alias://note"})).await;
    assert!(!read.is_error, "{}", read.output);
    let value = envelope(&read, "success", &["alias://note"]);
    let out = value["results"][0]["output"].as_str().unwrap();
    assert!(
        out.contains("[omitted content:") && out.contains(&format!("{total_chars} characters")),
        "omission hint must survive serialized envelope clipping: {out}"
    );
    assert!(out.contains("60 lines"), "hint keeps total line count: {out}");
    assert_eq!(value["results"][0]["truncated"], json!(true));
    assert!(read.truncated);

    let (_temp_zero, root_zero, mem_zero) = fixture_with(
        rules,
        json!({ "default_read_chars": 0, "max_output_chars": 600 }),
    )
    .await;
    mem_zero
        .0
        .lock()
        .unwrap()
        .files
        .insert("note".into(), (body.clone(), 1));
    let source_zero = provider_with(Some(virtual_forward("mem://note")), &[]);
    register_provider(&root_zero, "alias", &source_zero);
    let zero = run(&caller(&root_zero), "read", json!({"path": "alias://note"})).await;
    assert!(!zero.is_error, "{}", zero.output);
    let zero_value = envelope(&zero, "success", &["alias://note"]);
    let zero_out = zero_value["results"][0]["output"].as_str().unwrap();
    assert!(!zero_out.contains("[omitted content:"), "no default hint at zero: {zero_out}");
    assert_eq!(zero_value["results"][0]["truncated"], json!(true), "hard cap still bounds at zero");
    assert!(zero.truncated);
}

fn preview_entry(text: &str, format: TextFormat, version: Option<&str>) -> VirtualReadApprovalPreview {
    VirtualReadApprovalPreview {
        content: ApprovalPreviewContent {
            format,
            text: text.to_string(),
        },
        version: version.map(|value| VirtualFileVersion(value.to_string())),
    }
}

fn preview_read_content(preview: &FileApprovalPreview) -> Option<(TextFormat, &str)> {
    match preview {
        FileApprovalPreview::Read {
            content: Some(content),
            ..
        } => Some((content.format, content.text.as_str())),
        _ => None,
    }
}

#[tokio::test]
async fn read_ask_approval_preview_applies_selection_and_keeps_version_off_wire() {
    let (_temp, root, provider) = fixture_with(
        json!([{"path": "mem://note", "operation": "read", "action": "ask"}]),
        json!({ "default_read_chars": 4 }),
    )
    .await;
    {
        let mut state = provider.0.lock().unwrap();
        state
            .files
            .insert("note".into(), ("alpha\nbeta\ngamma\n".into(), 7));
        state.approval_previews.insert(
            "note".into(),
            preview_entry("alpha\nbeta\ngamma\n", TextFormat::Plain, Some("7")),
        );
    }
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);

    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call(
            "preview-explicit",
            "read",
            json!({"path": "mem://note", "start_line": 2, "end_line": 2}),
        )],
        |request| {
            let state = provider.0.lock().unwrap();
            assert!(state.requests.is_empty(), "ordinary read ran before approval");
            assert!(state.route_requests.is_empty(), "route ran before approval");
            assert_eq!(state.preview_requests.len(), 1);
            assert_eq!(state.preview_requests[0].path, "note");
            assert_eq!(state.preview_requests[0].intent, FileOperation::Read);
            assert_eq!(state.preview_route_counts, vec![0]);
            drop(state);
            let wire = serde_json::to_string(request).unwrap();
            assert!(!wire.contains("version"), "version leaked onto wire: {wire}");
            assert_eq!(
                request.preview
                    .as_ref()
                    .and_then(preview_read_content),
                Some((TextFormat::Plain, "beta\n")),
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(approvals.len(), 1);
    envelope(&results[0], "success", &["mem://note"]);
    {
        let state = provider.0.lock().unwrap();
        assert_eq!(state.preview_requests.len(), 1);
        assert_eq!(state.approved_reads.len(), 1);
        assert_eq!(state.approved_reads[0].1, VirtualFileVersion("7".into()));
        assert_eq!(state.approved_reads[0].0.path, "note");
    }

    // Without explicit bounds the invocation-captured default cap bounds preview text too.
    let (default_results, _) = execute_with_approval(
        &scope,
        &owner,
        vec![call("preview-default", "read", json!({"path": "mem://note"}))],
        |request| {
            assert_eq!(
                request.preview
                    .as_ref()
                    .and_then(preview_read_content),
                Some((TextFormat::Plain, "alph")),
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(!default_results[0].is_error, "{}", default_results[0].output);
    let state = provider.0.lock().unwrap();
    assert_eq!(state.preview_requests.len(), 2);
    assert_eq!(state.approved_reads.len(), 2);
    assert!(state.approved_reads.iter().all(|(_, expected)| *expected == VirtualFileVersion("7".into())));
    assert_invocation_scope_runs(
        &state.preview_scopes,
        &state.preview_lineages,
        scope.id(),
        2,
    );
    assert!(state.preview_requests.iter().all(|request| request.intent == FileOperation::Read));
}

#[tokio::test]
async fn forwarded_and_disk_ask_previews_carry_only_their_own_hop_content() {
    let (_temp, root, target) = fixture(json!([
        {"path": "alias://secret", "operation": "read", "action": "ask"},
        {"path": "mem://secret", "operation": "read", "action": "ask"}
    ]))
    .await;
    {
        let mut state = target.0.lock().unwrap();
        state.files.insert("secret".into(), ("target-body\n".into(), 1));
        state.approval_previews.insert(
            "secret".into(),
            preview_entry("target-preview\n", TextFormat::Markdown, None),
        );
    }
    let source = provider_with(Some(virtual_forward("mem://secret")), &[]);
    source.0.lock().unwrap().approval_previews.insert(
        "secret".into(),
        preview_entry("alias-preview\n", TextFormat::Plain, None),
    );
    register_provider(&root, "alias", &source);
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);
    let target_for_check = target.clone();
    let source_for_check = source.clone();

    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call("preview-hop-split", "read", json!({"path": "alias://secret"}))],
        move |request| {
            assert!(target_for_check.0.lock().unwrap().requests.is_empty());
            assert!(source_for_check.0.lock().unwrap().requests.is_empty());
            let ApprovalOperation::VirtualFile { path, .. } = &request.operation else {
                panic!("expected virtual approval: {request:?}");
            };
            if path == "alias://secret" {
                assert_eq!(
                    request.preview.as_ref().and_then(preview_read_content),
                    Some((TextFormat::Plain, "alias-preview\n")),
                );
            } else {
                assert_eq!(path, "mem://secret");
                assert_eq!(
                    request.preview.as_ref().and_then(preview_read_content),
                    Some((TextFormat::Markdown, "target-preview\n")),
                );
            }
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(approvals.len(), 2);
    assert_eq!(source.0.lock().unwrap().preview_route_counts, vec![0]);
    assert_eq!(target.0.lock().unwrap().preview_route_counts, vec![0]);
    assert_eq!(source.0.lock().unwrap().preview_requests.len(), 1);
    assert_eq!(target.0.lock().unwrap().preview_requests.len(), 1);
    assert_eq!(
        target.0.lock().unwrap().preview_requests[0].path,
        "secret".to_string(),
        "target callback saw hop request, not alias URI",
    );

    // A forwarded disk hop's own File approval never inherits upstream preview content.
    let disk_temp = TempDir::new().unwrap();
    let workspace = disk_temp.path().canonicalize().unwrap();
    let disk_file = workspace.join("disk-preview-only.txt");
    std::fs::write(&disk_file, "disk-only-secret-body\n").unwrap();
    let (disk_root, _extension) = initialized(section_with(
        &workspace,
        json!({
            "edit_mode": "apply_patch",
            "file_policy": [{"path": "disk-preview-only.txt", "operation": "read", "action": "ask"}],
            "virtual_files": [{"path": "alias://disk-item", "operation": "read", "action": "ask"}]
        }),
    ))
    .await;
    let disk_source = provider_with(
        Some(disk_forward(disk_file.clone(), Some(vec![workspace.clone()]))),
        &[],
    );
    disk_source.0.lock().unwrap().approval_previews.insert(
        "disk-item".into(),
        preview_entry("upstream-only-body\n", TextFormat::Plain, None),
    );
    register_provider(&disk_root, "alias", &disk_source);
    let disk_owner = disk_root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let disk_scope = caller(&disk_root);
    let (disk_results, disk_approvals) = execute_with_approval(
        &disk_scope,
        &disk_owner,
        vec![call("preview-disk-split", "read", json!({"path": "alias://disk-item"}))],
        |request| {
            match &request.operation {
                ApprovalOperation::VirtualFile { .. } => {
                    assert_eq!(
                        request.preview.as_ref().and_then(preview_read_content),
                        Some((TextFormat::Plain, "upstream-only-body\n")),
                    );
                }
                ApprovalOperation::File { .. } => {
                    assert_eq!(request.preview.as_ref().and_then(preview_read_content), None);
                    assert!(matches!(
                        request.preview,
                        Some(FileApprovalPreview::Read { content: None, .. })
                    ));
                }
                other => panic!("unexpected approval operation: {other:?}"),
            }
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(!disk_results[0].is_error, "{}", disk_results[0].output);
    assert_eq!(disk_approvals.len(), 2);
    assert_eq!(disk_source.0.lock().unwrap().preview_requests.len(), 1);
}

#[tokio::test]
async fn read_approval_preview_not_called_for_allow_deny_or_edit_intent() {
    let (_temp, root, provider) = fixture(json!([
        {"path": "mem://auto", "operation": "read", "action": "allow"},
        {"path": "mem://blocked", "operation": "read", "action": "deny"},
        {"path": "mem://note", "operation": "edit", "action": "ask"}
    ]))
    .await;
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("auto".into(), ("auto body\n".into(), 1));
        state.files.insert("note".into(), ("edit body\n".into(), 1));
        for key in ["auto", "blocked", "note"] {
            state.approval_previews.insert(
                key.into(),
                preview_entry("must-not-be-consulted", TextFormat::Plain, None),
            );
        }
    }
    let scope = caller(&root);
    let auto = run(&scope, "read", json!({"path": "mem://auto"})).await;
    assert!(!auto.is_error, "{}", auto.output);
    let blocked = run(&scope, "read", json!({"path": "mem://blocked"})).await;
    assert!(blocked.is_error);

    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let (edit_results, edit_approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call(
            "edit-ask-no-preview",
            "edit",
            json!({"input": "*** Begin Patch\n*** Update File: mem://note\n@@\n-edit body\n+changed body\n*** End Patch\n"}),
        )],
        |request| {
            // Virtual edit's first Ask is the proposed Edit instruction preview (Edit intent),
            // before any preimage read; it must never invoke read_approval_preview.
            assert!(matches!(
                request.preview,
                Some(FileApprovalPreview::Edit { .. })
            ));
            assert!(matches!(
                &request.operation,
                rcode_protocol::ApprovalOperation::VirtualFile { action, .. } if *action == FileOperation::Edit
            ));
            ApprovalResponse::Deny(Some("skip edit".into()))
        },
    )
    .await;
    assert!(edit_results[0].is_error);
    assert!(!edit_results[0].output.contains("must-not-be-consulted"), "{}", edit_results[0].output);
    assert_eq!(edit_approvals.len(), 1);
    assert!(provider.0.lock().unwrap().requests.iter().all(|request| request.path != "note"), "denied edit read the target preimage");
    assert!(
        provider.0.lock().unwrap().preview_requests.is_empty(),
        "read_approval_preview must never run for Allow, Deny or Edit intents",
    );
}

#[tokio::test]
async fn stale_ask_preview_version_fails_closed_dropping_new_text_and_feedback() {
    let (_temp, root, provider) = fixture(json!([
        {"path": "mem://note", "operation": "read", "action": "ask"}
    ]))
    .await;
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("note".into(), ("reviewed-body\n".into(), 1));
        state.approval_previews.insert(
            "note".into(),
            preview_entry("reviewed-body\n", TextFormat::Plain, Some("1")),
        );
    }
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);
    let provider_for_change = provider.clone();

    let (results, _) = execute_with_approval(
        &scope,
        &owner,
        vec![call("stale-read", "read", json!({"path": "mem://note"}))],
        move |_| {
            // Accepted change lands after the reviewer preview but before approval completes.
            let mut state = provider_for_change.0.lock().unwrap();
            state.files.insert(
                "note".into(),
                ("post-approval-secret-body\n".into(), 2),
            );
            state.snapshot_feedback.insert(
                "note".into(),
                VirtualFileFeedback {
                    message: Some("post-approval-secret-feedback".into()),
                    ..VirtualFileFeedback::default()
                },
            );
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(results[0].is_error, "stale read must fail closed: {}", results[0].output);
    assert!(!results[0].output.contains("post-approval-secret-body"), "{}", results[0].output);
    assert!(!results[0].output.contains("post-approval-secret-feedback"), "{}", results[0].output);
    let value: Value = serde_json::from_str(&results[0].output).unwrap();
    let error = value["results"][0]["error"].as_str().expect("error text");
    assert!(error.contains("virtual file changed after the approval preview"), "{error}");
    assert!(!error.contains("post-approval-secret"), "{error}");
    let state = provider.0.lock().unwrap();
    assert_eq!(state.preview_requests.len(), 1);
    assert_eq!(state.approved_reads.len(), 1);
    assert_eq!(state.approved_reads[0].1, VirtualFileVersion("1".into()));
    assert_eq!(state.requests.len(), 1, "approved read ran once post-approval");
}

#[tokio::test]
async fn forwarded_preview_versions_compare_only_final_local_hop() {
    let (_temp, root, target) = fixture(json!([
        {"path": "alias://note", "operation": "read", "action": "ask"},
        {"path": "mem://note", "operation": "read", "action": "ask"}
    ]))
    .await;
    {
        let mut state = target.0.lock().unwrap();
        state.files.insert("note".into(), ("final-body\n".into(), 5));
        // Final preview supplies content with no version token: upstream token must not be compared.
        state.approval_previews.insert(
            "note".into(),
            preview_entry("final-preview\n", TextFormat::Plain, None),
        );
    }
    let source = provider_with(Some(virtual_forward("mem://note")), &[]);
    source.0.lock().unwrap().approval_previews.insert(
        "note".into(),
        preview_entry("upstream-preview\n", TextFormat::Plain, Some("999-upstream")),
    );
    register_provider(&root, "alias", &source);
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);

    let (results, approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call("forward-version-none", "read", json!({"path": "alias://note"}))],
        |request| {
            if matches!(&request.operation, ApprovalOperation::VirtualFile { path, .. } if path == "alias://note") {
                assert_eq!(
                    request.preview.as_ref().and_then(preview_read_content),
                    Some((TextFormat::Plain, "upstream-preview\n")),
                );
            }
            ApprovalResponse::Allow
        },
    )
    .await;
    assert!(!results[0].is_error, "upstream version must not be compared to final read: {}", results[0].output);
    assert_eq!(approvals.len(), 2);
    envelope(&results[0], "success", &["alias://note"]);
    assert!(target.0.lock().unwrap().approved_reads.is_empty(), "None version uses ordinary read");
    assert!(source.0.lock().unwrap().approved_reads.is_empty(), "upstream hop never calls read_approved");

    // Now give the final local hop a version and advance it during its approval: fail closed
    // without leaking the forwarded destination or the post-preview body.
    target.0.lock().unwrap().approval_previews.insert(
        "note".into(),
        preview_entry("final-preview\n", TextFormat::Plain, Some("5")),
    );
    let target_for_change = target.clone();
    let (stale_results, stale_approvals) = execute_with_approval(
        &scope,
        &owner,
        vec![call("forward-stale-final", "read", json!({"path": "alias://note"}))],
        move |request| {
            if matches!(&request.operation, ApprovalOperation::VirtualFile { path, .. } if path == "mem://note") {
                target_for_change
                    .0
                    .lock()
                    .unwrap()
                    .files
                    .insert("note".into(), ("forwarded-stale-secret\n".into(), 6));
            }
            ApprovalResponse::Allow
        },
    )
    .await;
    assert_eq!(stale_approvals.len(), 2);
    assert!(stale_results[0].is_error, "stale final hop must fail closed");
    assert!(!stale_results[0].output.contains("mem://note"), "{}", stale_results[0].output);
    assert!(!stale_results[0].output.contains("forwarded-stale-secret"), "{}", stale_results[0].output);
    let value: Value = serde_json::from_str(&stale_results[0].output).unwrap();
    assert_eq!(value["results"][0]["path"], json!("alias://note"));
    let error = value["results"][0]["error"].as_str().expect("error text");
    assert!(error.contains("virtual file changed after the approval preview"), "{error}");
    assert_eq!(target.0.lock().unwrap().approved_reads.len(), 1);
    assert!(source.0.lock().unwrap().approved_reads.is_empty(), "intermediate hop never uses read_approved");
}

#[tokio::test]
async fn read_approved_denial_bypass_and_post_read_still_protects_content() {
    let (_temp, root, provider) = fixture(json!([
        {"path": "mem://note", "operation": "read", "action": "ask"},
        {"path": "mem://auto", "operation": "read", "action": "allow"}
    ]))
    .await;
    {
        let mut state = provider.0.lock().unwrap();
        state.files.insert("note".into(), ("confidential-current-body\n".into(), 1));
        state.files.insert("auto".into(), ("auto-confidential-body\n".into(), 3));
        state.approval_previews.insert(
            "note".into(),
            preview_entry("reviewed-note\n", TextFormat::Plain, Some("1")),
        );
        state.approval_previews.insert(
            "auto".into(),
            preview_entry("auto-preview\n", TextFormat::Plain, Some("3")),
        );
    }
    let owner = root
        .require_service::<ApprovalBroker>()
        .unwrap()
        .subscribe_session(SessionId::new("session-1"))
        .unwrap();
    let scope = caller(&root);

    // Denied Ask never reaches read_approved OR ordinary read.
    let (denied, _) = execute_with_approval(
        &scope,
        &owner,
        vec![call("denied-ask", "read", json!({"path": "mem://note"}))],
        |_| ApprovalResponse::Deny(Some("not allowed".into())),
    )
    .await;
    assert!(denied[0].is_error);
    {
        let state = provider.0.lock().unwrap();
        assert!(state.approved_reads.is_empty());
        assert!(state.requests.is_empty(), "denied read performed content I/O");
        assert_eq!(state.preview_requests.len(), 1);
    }

    // Allow-policy hop never calls read_approved even with a preview version configured.
    let auto = run(&scope, "read", json!({"path": "mem://auto"})).await;
    assert!(!auto.is_error, "{}", auto.output);
    assert!(provider.0.lock().unwrap().approved_reads.is_empty());

    // Overriding read_approved returns a mismatched snapshot version: runtime still rejects.
    provider.0.lock().unwrap().approved_read_wrong_version = true;
    let (mismatch, _) = execute_with_approval(
        &scope,
        &owner,
        vec![call("override-mismatch", "read", json!({"path": "mem://note"}))],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(mismatch[0].is_error);
    assert!(!mismatch[0].output.contains("confidential-current-body"), "{}", mismatch[0].output);
    assert!(!mismatch[0].output.contains("override-mismatched-version"), "{}", mismatch[0].output);
    let value: Value = serde_json::from_str(&mismatch[0].output).unwrap();
    let error = value["results"][0]["error"].as_str().expect("error text");
    assert!(error.contains("virtual file changed after the approval preview"), "{error}");
    assert_eq!(provider.0.lock().unwrap().approved_reads.len(), 1);

    // Provider-side read_approved stale refusal also fails closed value-free.
    {
        let mut state = provider.0.lock().unwrap();
        state.approved_read_wrong_version = false;
        state.approved_read_error = Some("provider-stale-secret-detail".into());
    }
    let (provider_err, _) = execute_with_approval(
        &scope,
        &owner,
        vec![call("provider-stale", "read", json!({"path": "mem://note"}))],
        |_| ApprovalResponse::Allow,
    )
    .await;
    assert!(provider_err[0].is_error);
    assert!(!provider_err[0].output.contains("provider-stale-secret-detail"), "{}", provider_err[0].output);
    assert!(!provider_err[0].output.contains("confidential-current-body"), "{}", provider_err[0].output);
    let value: Value = serde_json::from_str(&provider_err[0].output).unwrap();
    let error = value["results"][0]["error"].as_str().expect("error text");
    assert!(error.contains("virtual file changed after the approval preview"), "{error}");
    assert_eq!(provider.0.lock().unwrap().approved_reads.len(), 2);
}
