use std::sync::Arc;
use rcode_core::CoreResult;
use rcode_protocol::*;

struct Provider;
#[async_trait::async_trait]
impl VirtualFileProvider for Provider {
    async fn read(&self, _: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> { Ok(None) }
    async fn commit(&self, _: &VirtualFileRequest, _: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult> {
        Ok(VirtualFileCommitResult { version: None, actual_text: None, feedback: None })
    }
}

#[test]
fn registry_pins_instances_and_rejects_foreign_or_stale_tokens() {
    let registry = VirtualFileRegistry::new();
    let other = VirtualFileRegistry::new();
    let token = registry.register("Notes", Arc::new(Provider)).unwrap();
    let old = registry.get("NOTES").unwrap();
    assert!(registry.register("notes", Arc::new(Provider)).is_err());
    assert!(other.unregister(&token).is_err());
    registry.unregister(&token).unwrap();
    assert!(registry.unregister(&token).is_err());
    let replacement = registry.register("notes", Arc::new(Provider)).unwrap();
    assert_ne!(old.instance_id(), registry.get("notes").unwrap().instance_id());
    assert!(registry.unregister(&token).is_err());
    registry.unregister(&replacement).unwrap();
    assert!(registry.get("notes").is_none());
}

#[test]
fn unregister_drops_provider_after_unlocking_registry() {
    struct ReentrantProvider {
        registry: std::sync::Weak<VirtualFileRegistry>,
    }
    impl Drop for ReentrantProvider {
        fn drop(&mut self) {
            if let Some(registry) = self.registry.upgrade() {
                assert!(registry.get("notes").is_none());
            }
        }
    }
    #[async_trait::async_trait]
    impl VirtualFileProvider for ReentrantProvider {
        async fn read(&self, _: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> { Ok(None) }
        async fn commit(&self, _: &VirtualFileRequest, _: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult> {
            Ok(VirtualFileCommitResult { version: None, actual_text: None, feedback: None })
        }
    }
    let registry = Arc::new(VirtualFileRegistry::new());
    let token = registry.register("notes", Arc::new(ReentrantProvider { registry: Arc::downgrade(&registry) })).unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        sender.send(registry.unregister(&token)).unwrap();
    });
    receiver.recv_timeout(std::time::Duration::from_secs(2)).unwrap().unwrap();
}

#[test]
fn parser_preserves_disk_paths_with_colon_components() {
    for path in [
        "/tmp/component:/file", "./component:/file", "../component:/file",
        "folder/component://file", "/tmp/component:\\file", "C://file", "C:\\file",
    ] {
        assert!(parse_virtual_target(path).unwrap().is_none(), "{path}");
    }
    for target in ["notes:/file", "notes:\\file", "file://file", "bad_scheme://file"] {
        assert!(parse_virtual_target(target).is_err(), "{target}");
    }
    assert_eq!(parse_virtual_target("notes://component:/file").unwrap().unwrap().path, "component:/file");
}

#[test]
fn parser_and_policy_preserve_exact_opaque_paths() {
    assert!(parse_virtual_target("C://file").unwrap().is_none());
    assert!(parse_virtual_target("folder/file").unwrap().is_none());
    for invalid in ["file://x", "http://x", "bad_scheme://x", "notes://", "notes:/x"] {
        assert!(parse_virtual_target(invalid).is_err());
    }
    let target = parse_virtual_target("NOTES://a/../%2f").unwrap().unwrap();
    assert_eq!((target.prefix, target.path), ("NOTES", "a/../%2f"));
    let policy = VirtualFilePolicy { rules: vec![
        VirtualFileRule { path: "notes://a/../%2f".into(), operation: Some(FileOperation::Read), action: FileAction::Ask },
        VirtualFileRule { path: "NOTES://a/../%2f".into(), operation: None, action: FileAction::Allow },
    ] };
    policy.validate().unwrap();
    assert_eq!(policy.action("Notes://a/../%2f", FileOperation::Read), FileAction::Ask);
    assert_eq!(policy.action("Notes://a/../%2f", FileOperation::Write), FileAction::Allow);
    assert_eq!(policy.action("notes://a/../%2F", FileOperation::Read), FileAction::Deny);
    assert!(VirtualFilePolicy { rules: vec![VirtualFileRule { path: "https://x".into(), operation: None, action: FileAction::Allow }] }.validate().is_err());
}

#[test]
fn virtual_rules_are_captured_and_legacy_policy_defaults_empty() {
    let parent: WorkspacePolicy = serde_json::from_value(serde_json::json!({
        "ancestor_roots": [], "workspace_root": ".", "default_timeout_ms": 10,
        "max_output_bytes": 100, "shell": ShellPolicy::default()
    })).unwrap();
    assert!(parent.virtual_files.rules.is_empty());
    let mut parent = parent;
    parent.virtual_files.rules.push(VirtualFileRule { path: "notes://x".into(), operation: None, action: FileAction::Allow });
    let mut requested = parent.clone();
    requested.workspace_root = "child".into();
    requested.virtual_files.rules.clear();
    assert_eq!(parent.narrow(&requested).unwrap().virtual_files, parent.virtual_files);
}

#[test]
fn request_intent_and_feedback_contract() {
    let agent = AgentContextState {
        session_id: SessionId::new("session-1"),
        agent_id: AgentId::new("agent-1"),
        parent_agent_id: None,
        depth: 0,
        context_mode: ContextMode::Isolated,
        allowed_tools: None,
        role: None,
    };
    let turn = TurnState {
        session_id: SessionId::new("session-1"),
        agent_id: AgentId::new("agent-1"),
        turn_id: TurnId::new("turn-1"),
        iteration: 0,
        provider: "test".into(),
        model: "test:default".into(),
        started_at_ms: 1,
    };
    for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
        let request = VirtualFileRequest {
            agent: agent.clone(),
            turn: turn.clone(),
            intent,
            path: "a/../%2f".into(),
        };
        assert_eq!(request.intent, intent);
        assert_eq!(request.path, "a/../%2f");
    }

    let empty = VirtualFileFeedback::default();
    assert!(empty.is_empty());
    assert_eq!(serde_json::to_value(&empty).unwrap(), serde_json::json!({}));
    assert_eq!(
        serde_json::from_value::<VirtualFileFeedback>(serde_json::json!({})).unwrap(),
        empty
    );

    let feedback = VirtualFileFeedback {
        message: Some("notice".into()),
        data: Some(serde_json::json!({"key": [1, 2]})),
        warnings: vec!["careful".into()],
        suggestions: vec!["retry".into()],
    };
    assert!(!feedback.is_empty());
    let encoded = serde_json::to_value(&feedback).unwrap();
    assert_eq!(
        encoded,
        serde_json::json!({
            "message": "notice",
            "data": {"key": [1, 2]},
            "warnings": ["careful"],
            "suggestions": ["retry"]
        })
    );
    assert_eq!(serde_json::from_value::<VirtualFileFeedback>(encoded).unwrap(), feedback);

    let partial = VirtualFileFeedback { warnings: vec!["only".into()], ..Default::default() };
    assert_eq!(serde_json::to_value(&partial).unwrap(), serde_json::json!({"warnings": ["only"]}));
    let snapshot = VirtualFileSnapshot {
        text: "draft".into(),
        version: VirtualFileVersion("v1".into()),
        feedback: Some(feedback.clone()),
    };
    assert_eq!(snapshot.feedback, Some(feedback.clone()));
    let committed = VirtualFileCommitResult {
        version: Some(VirtualFileVersion("v2".into())),
        actual_text: Some("persisted".into()),
        feedback: Some(feedback),
    };
    assert_eq!(committed.actual_text.as_deref(), Some("persisted"));
}

#[test]
fn virtual_approval_wire_omits_missing_destination() {
    let operation = ApprovalOperation::VirtualFile {
        action: FileOperation::Edit,
        path: "notes://source".into(),
        destination: None,
    };
    let value = serde_json::to_value(&operation).unwrap();
    assert_eq!(value, serde_json::json!({"type": "virtual_file", "action": "edit", "path": "notes://source"}));
    assert_eq!(serde_json::from_value::<ApprovalOperation>(value).unwrap(), operation);
}
