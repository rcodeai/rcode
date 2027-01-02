use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use rcode_core::{CoreResult, Scope, ScopeId};
use rcode_protocol::*;

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);
    let mut context = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("test future did not complete immediately"),
    }
}

fn trusted_request(intent: FileOperation, path: &str) -> VirtualFileRequest {
    VirtualFileRequest {
        agent: AgentContextState {
            session_id: SessionId::new("session-1"),
            agent_id: AgentId::new("agent-1"),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        },
        turn: TurnState {
            session_id: SessionId::new("session-1"),
            agent_id: AgentId::new("agent-1"),
            turn_id: TurnId::new("turn-1"),
            iteration: 0,
            provider: "test".into(),
            model: "test:default".into(),
            started_at_ms: 1,
        },
        intent,
        path: path.into(),
        detail_max_chars: None,
    }
}

struct Provider;
#[async_trait::async_trait]
impl VirtualFileProvider for Provider {
    async fn read(&self, _: &Scope, _: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> { Ok(None) }
    async fn commit(&self, _: &Scope, _: &VirtualFileRequest, _: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult> {
        Ok(VirtualFileCommitResult { version: None, actual_text: None, content_withheld: false, feedback: None })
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
        async fn read(&self, _: &Scope, _: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> { Ok(None) }
        async fn commit(&self, _: &Scope, _: &VirtualFileRequest, _: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult> {
            Ok(VirtualFileCommitResult { version: None, actual_text: None, content_withheld: false, feedback: None })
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
    assert_eq!(policy.action("Notes://a/../%2f", FileOperation::Read), Some(FileAction::Ask));
    assert_eq!(policy.action("Notes://a/../%2f", FileOperation::Write), Some(FileAction::Allow));
    assert_eq!(policy.action("notes://a/../%2F", FileOperation::Read), None);
    assert_eq!(policy.action("notes://", FileOperation::Read), None);
    assert!(VirtualFilePolicy { rules: vec![VirtualFileRule { path: "https://x".into(), operation: None, action: FileAction::Allow }] }.validate().is_err());
}

#[test]
fn virtual_policy_ordered_explicit_matches_and_config_wildcard() {
    let policy = VirtualFilePolicy { rules: vec![
        VirtualFileRule { path: "config://global/values/tool_runtime.*".into(), operation: Some(FileOperation::Read), action: FileAction::Ask },
        VirtualFileRule { path: "config://global/values/tool_runtime.timeout".into(), operation: None, action: FileAction::Deny },
        VirtualFileRule { path: "config://global/values/tool_runtime.*".into(), operation: None, action: FileAction::Allow },
        VirtualFileRule { path: "config://*".into(), operation: None, action: FileAction::Deny },
    ] };
    policy.validate().unwrap();
    assert_eq!(policy.action("config://global/values/tool_runtime.timeout", FileOperation::Read), Some(FileAction::Ask));
    assert_eq!(policy.action("CONFIG://global/values/tool_runtime.timeout", FileOperation::Edit), Some(FileAction::Deny));
    assert_eq!(policy.action("config://global/values/tool_runtime.debug", FileOperation::Write), Some(FileAction::Allow));
    assert_eq!(policy.action("config://global/values/other", FileOperation::Read), Some(FileAction::Deny));
    assert_eq!(policy.action("config://anything", FileOperation::Read), Some(FileAction::Deny));
    assert_eq!(policy.action("notes://values/tool_runtime.timeout", FileOperation::Read), None);
    assert_eq!(policy.action("config://", FileOperation::Read), None);
}

#[test]
fn virtual_policy_terminal_escape_matches_one_literal_star() {
    let policy = VirtualFilePolicy { rules: vec![
        VirtualFileRule { path: "config://global/values/tool_runtime.\\*".into(), operation: None, action: FileAction::Allow },
    ] };
    policy.validate().unwrap();
    assert_eq!(policy.action("config://global/values/tool_runtime.*", FileOperation::Read), Some(FileAction::Allow));
    assert_eq!(policy.action("config://global/values/tool_runtime.", FileOperation::Read), None);
    assert_eq!(policy.action("config://global/values/tool_runtime.*suffix", FileOperation::Read), None);
    assert_eq!(policy.action("config://global/values/tool_runtime.\\plain", FileOperation::Read), None);
    assert_eq!(policy.action("config://global/values/tool_runtime.\\*", FileOperation::Read), None);
    let exact_star = VirtualFilePolicy { rules: vec![
        VirtualFileRule { path: "config://\\*".into(), operation: None, action: FileAction::Allow },
    ] };
    exact_star.validate().unwrap();
    assert_eq!(exact_star.action("config://*", FileOperation::Read), Some(FileAction::Allow));
    assert_eq!(exact_star.action("config://anything", FileOperation::Read), None);
}

#[test]
fn virtual_policy_internal_star_and_trailing_slash_are_literal() {
    let policy = VirtualFilePolicy { rules: vec![
        VirtualFileRule { path: "config://global/values/*/key".into(), operation: None, action: FileAction::Ask },
        VirtualFileRule { path: "config://global/values/".into(), operation: None, action: FileAction::Allow },
        VirtualFileRule { path: "config://global/values/*".into(), operation: None, action: FileAction::Deny },
    ] };
    policy.validate().unwrap();
    assert_eq!(policy.action("config://global/values/*/key", FileOperation::Read), Some(FileAction::Ask));
    assert_eq!(policy.action("config://global/values/a/key", FileOperation::Read), Some(FileAction::Deny));
    assert_eq!(policy.action("config://global/values/", FileOperation::Read), Some(FileAction::Allow));
    assert_eq!(policy.action("config://global/values/other", FileOperation::Read), Some(FileAction::Deny));
    assert_eq!(policy.action("config://global/values/*/key/extra", FileOperation::Read), Some(FileAction::Deny));
}

#[test]
fn virtual_rule_validation_accepts_match_text_and_rejects_reserved_schemes() {
    VirtualFilePolicy { rules: vec![
        VirtualFileRule { path: "config://*".into(), operation: None, action: FileAction::Allow },
        VirtualFileRule { path: "config://global/values/tool_runtime.*".into(), operation: Some(FileOperation::Write), action: FileAction::Ask },
        VirtualFileRule { path: "config://global/values/tool_runtime.\\*".into(), operation: None, action: FileAction::Deny },
        VirtualFileRule { path: "config://global/values/*/key".into(), operation: None, action: FileAction::Allow },
    ] }.validate().unwrap();
    for path in ["https://*", "config://", "x://*", "config:/suffix", "bad_scheme://x"] {
        assert!(
            VirtualFilePolicy { rules: vec![VirtualFileRule { path: path.into(), operation: None, action: FileAction::Allow }] }
                .validate().is_err(),
            "{path}"
        );
    }
}

#[test]
fn provider_default_action_defaults_to_ask() {
    let request = trusted_request(FileOperation::Read, "values/key");
    let provider: Arc<dyn VirtualFileProvider> = Arc::new(Provider);
    assert_eq!(block_on(provider.default_action(&request)), FileAction::Ask);
}

#[test]
fn provider_route_defaults_to_local_without_content_io() {
    struct CountingProvider {
        reads: AtomicUsize,
        commits: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl VirtualFileProvider for CountingProvider {
        async fn read(&self, _: &Scope, _: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }
        async fn commit(&self, _: &Scope, _: &VirtualFileRequest, _: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult> {
            self.commits.fetch_add(1, Ordering::SeqCst);
            Ok(VirtualFileCommitResult { version: None, actual_text: None, content_withheld: false, feedback: None })
        }
    }

    let scope = Scope::new_root(serde_json::Map::new());
    let request = trusted_request(FileOperation::Edit, "values/key");
    let concrete = Arc::new(CountingProvider {
        reads: AtomicUsize::new(0),
        commits: AtomicUsize::new(0),
    });
    let provider: Arc<dyn VirtualFileProvider> = concrete.clone();
    assert_eq!(block_on(provider.route(&scope, &request)).unwrap(), VirtualFileRoute::Local);
    assert_eq!(concrete.reads.load(Ordering::SeqCst), 0);
    assert_eq!(concrete.commits.load(Ordering::SeqCst), 0);
    assert!(block_on(provider.read(&scope, &request)).unwrap().is_none());
    assert_eq!(concrete.reads.load(Ordering::SeqCst), 1);
    assert_eq!(concrete.commits.load(Ordering::SeqCst), 0);
}

#[test]
fn provider_route_returns_explicit_virtual_and_disk_targets() {
    struct FixedRouteProvider {
        route: VirtualFileRoute,
        calls: Mutex<Vec<(ScopeId, VirtualFileRequest)>>,
    }
    #[async_trait::async_trait]
    impl VirtualFileProvider for FixedRouteProvider {
        async fn read(&self, _: &Scope, _: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> {
            unreachable!("route performs no content I/O")
        }
        async fn commit(&self, _: &Scope, _: &VirtualFileRequest, _: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult> {
            unreachable!("route performs no content I/O")
        }
        async fn route(&self, scope: &Scope, request: &VirtualFileRequest) -> CoreResult<VirtualFileRoute> {
            self.calls.lock().unwrap().push((scope.id(), request.clone()));
            Ok(self.route.clone())
        }
    }

    let routes = [
        VirtualFileRoute::Forward(VirtualFileForwardTarget::Virtual { uri: "second://values/key".into() }),
        VirtualFileRoute::Forward(VirtualFileForwardTarget::Disk {
            path: PathBuf::from("/workspace/resources/file.txt"),
            within: Some(vec![PathBuf::from("/workspace/resources"), PathBuf::from("/workspace")]),
        }),
        VirtualFileRoute::Forward(VirtualFileForwardTarget::Disk {
            path: PathBuf::from("/workspace/plain.txt"),
            within: None,
        }),
    ];
    for route in routes {
        for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
            let scope = Scope::new_root(serde_json::Map::new());
            let request = trusted_request(intent, "a/../%2f");
            let concrete = Arc::new(FixedRouteProvider {
                route: route.clone(),
                calls: Mutex::new(Vec::new()),
            });
            let provider: Arc<dyn VirtualFileProvider> = concrete.clone();
            assert_eq!(block_on(provider.route(&scope, &request)).unwrap(), route);
            let calls = concrete.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0, scope.id());
            assert_eq!(calls[0].1, request);
            assert_eq!(calls[0].1.intent, intent);
        }
    }
}

#[test]
fn virtual_rules_are_captured_and_legacy_policy_defaults_empty() {
    let parent: WorkspacePolicy = serde_json::from_value(serde_json::json!({
        "ancestor_roots": [], "workspace_root": ".", "default_timeout_ms": 10,
        "max_output_chars": 100, "shell": ShellPolicy::default()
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
    for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
        let request = trusted_request(intent, "a/../%2f");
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
        content_withheld: false,
        feedback: Some(feedback),
    };
    assert_eq!(committed.actual_text.as_deref(), Some("persisted"));
}

#[test]
fn provider_read_approval_preview_defaults_to_none_without_io() {
    struct CountingProvider {
        reads: AtomicUsize,
        commits: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl VirtualFileProvider for CountingProvider {
        async fn read(&self, _: &Scope, _: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }
        async fn commit(&self, _: &Scope, _: &VirtualFileRequest, _: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult> {
            self.commits.fetch_add(1, Ordering::SeqCst);
            Ok(VirtualFileCommitResult { version: None, actual_text: None, content_withheld: false, feedback: None })
        }
    }

    let scope = Scope::new_root(serde_json::Map::new());
    let request = trusted_request(FileOperation::Read, "values/key");
    let concrete = Arc::new(CountingProvider {
        reads: AtomicUsize::new(0),
        commits: AtomicUsize::new(0),
    });
    let provider: Arc<dyn VirtualFileProvider> = concrete.clone();
    assert!(block_on(provider.read_approval_preview(&scope, &request)).is_none());
    assert_eq!(concrete.reads.load(Ordering::SeqCst), 0);
    assert_eq!(concrete.commits.load(Ordering::SeqCst), 0);
}

#[test]
fn provider_read_approved_defaults_to_plain_read_delegation() {
    struct ReadProvider {
        reads: AtomicUsize,
        routes: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl VirtualFileProvider for ReadProvider {
        async fn read(&self, _: &Scope, request: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if request.path == "missing" {
                return Ok(None);
            }
            Ok(Some(VirtualFileSnapshot {
                text: format!("intent:{:?}", request.intent),
                version: VirtualFileVersion("current-v".into()),
                feedback: None,
            }))
        }
        async fn commit(&self, _: &Scope, _: &VirtualFileRequest, _: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult> {
            Ok(VirtualFileCommitResult { version: None, actual_text: None, content_withheld: false, feedback: None })
        }
        async fn route(&self, _: &Scope, _: &VirtualFileRequest) -> CoreResult<VirtualFileRoute> {
            self.routes.fetch_add(1, Ordering::SeqCst);
            Ok(VirtualFileRoute::Local)
        }
    }

    let scope = Scope::new_root(serde_json::Map::new());
    let request = trusted_request(FileOperation::Read, "values/key");
    let concrete = Arc::new(ReadProvider { reads: AtomicUsize::new(0), routes: AtomicUsize::new(0) });
    let provider: Arc<dyn VirtualFileProvider> = concrete.clone();

    // Default performs no provider-side version check and delegates verbatim to `read`.
    let approved = block_on(provider.read_approved(
        &scope,
        &request,
        &VirtualFileVersion("stale-preview-v".into()),
    )).unwrap();
    assert_eq!(
        approved,
        Some(VirtualFileSnapshot {
            text: "intent:Read".into(),
            version: VirtualFileVersion("current-v".into()),
            feedback: None,
        })
    );
    assert_eq!(
        block_on(provider.read_approved(&scope, &trusted_request(FileOperation::Read, "missing"), &VirtualFileVersion("v".into()))).unwrap(),
        None
    );
    assert_eq!(concrete.reads.load(Ordering::SeqCst), 2);
    assert_eq!(concrete.routes.load(Ordering::SeqCst), 0);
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
