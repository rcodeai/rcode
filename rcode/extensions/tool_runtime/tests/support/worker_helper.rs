//! Integration-test executable: worker dispatch and deterministic shell scenarios.

#[path = "../common/mod.rs"]
mod common;

use rcode_core::{
    BoxFuture, ConfigDocument, CoreResult, HookOutcome, QuiescePhase, Scope, ScopeFilter,
};
use rcode_protocol::{
    hooks, keys, topics, AgentContextState, AgentId, ApprovalBroker, ApprovalOperation,
    ApprovalOwner, ApprovalRequest, ContextMode, DialogMessage, SessionId, ShellOperationKind, Tool,
    ToolCallRequest, ToolCallResult, ToolExecuteHookPayload, ToolPresentation, ToolPresentationMode,
    ToolPresentationOwner, ToolPresentationStatus, ToolExecutor, TurnId, TurnState,
};
use serde_json::{json, Value};
use std::io::Write;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let nonce = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
            .expect("system clock").as_nanos();
        let path = std::env::temp_dir().join(format!("rcode-shell-test-{}-{nonce}", std::process::id()));
        std::fs::create_dir(&path).expect("create isolated workspace");
        Self(path)
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn quote(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "'\\''"))
}

async fn fixture(workspace: &Path, action: &str, cap: usize) -> (Scope, std::sync::Arc<dyn rcode_core::Extension>) {
    common::initialized(common::section_with(workspace, json!({
        "default_timeout_ms": 10_000,
        "max_output_chars": cap,
        "shell": {"load_profile": false, "load_bashrc": false, "default_action": action}
    }))).await
}

const SHELL_DESCRIPTION: &str = "Run shell test";

#[derive(Default)]
struct RecordingPrivateResults {
    captures: std::sync::Mutex<Vec<(String, String, bool)>>,
}

#[async_trait::async_trait]
impl rcode_protocol::PrivateResultAccess for RecordingPrivateResults {
    async fn capture(
        &self,
        _scope: &Scope,
        tool: &str,
        text: String,
        complete: bool,
    ) -> rcode_core::CoreResult<String> {
        self.captures
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push((tool.to_string(), text, complete));
        Ok("recorded-private-result".to_string())
    }

    async fn recall(
        &self,
        _scope: &Scope,
        _id: &str,
    ) -> rcode_core::CoreResult<rcode_protocol::PrivateToolResult> {
        Err(rcode_core::CoreError::External {
            extension: "shell-private-capture-test".to_string(),
            message: "recall unsupported".to_string(),
        })
    }
}

fn shell_parts(
    request: &ApprovalRequest,
) -> (ShellOperationKind, &str, &[String], &str, &str) {
    match &request.operation {
        ApprovalOperation::Shell {
            kind,
            target,
            args,
            command,
            shell_type,
            ..
        } => (*kind, target, args, command, shell_type),
        other => panic!(
            "expected shell approval operation for {:?}: {other:?}",
            request.request_id
        ),
    }
}

async fn run(caller: &Scope, command: String) -> rcode_protocol::ToolCallResult {
    run_with_description(caller, command, Some(SHELL_DESCRIPTION)).await
}

async fn run_with_description(
    caller: &Scope,
    command: String,
    description: Option<&str>,
) -> rcode_protocol::ToolCallResult {
    let mut arguments = json!({"command": command});
    if let Some(description) = description {
        arguments["description"] = json!(description);
    }
    common::execute(caller, vec![common::call("shell-call", "shell", arguments)])
        .await
        .remove(0)
}

fn helper_command(argument: &str) -> String {
    format!("{} {}", quote(&std::env::current_exe().expect("helper executable")), argument)
}

async fn output() {
    let workspace = Workspace::new();
    let (root, _) = fixture(&workspace.0, "allow", 4096).await;
    let caller = common::caller(&root);
    let mut chunks = caller.event_bus().subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All).expect("chunks");
    let result = run(&caller, helper_command("emit-nonzero")).await;
    assert!(result.is_error && !result.truncated, "{:?}", result);
    assert!(result.output.contains("exit status: 7") && result.output.contains("stdout-payload") && result.output.contains("stderr-payload"), "{:?}", result);
    let chunks = chunks.drain_observer_snapshot().expect("chunk snapshot");
    let mut stdout = String::new();
    let mut stderr = String::new();
    for event in chunks {
        assert_eq!(event.payload.call_id, "shell-call");
        match event.payload.stream.as_str() {
            "stdout" => stdout.push_str(&event.payload.chunk),
            "stderr" => stderr.push_str(&event.payload.chunk),
            stream => panic!("unexpected stream: {stream}"),
        }
    }
    assert_eq!(stdout, "stdout-payload");
    assert_eq!(stderr, "stderr-payload");
    let result = run(&caller, helper_command("emit-invalid")).await;
    assert!(!result.is_error, "{:?}", result);
    assert_eq!(result.output, "A\u{fffd}B");
    let (small_root, _) = fixture(&workspace.0, "allow", 256).await;
    let result = run(&common::caller(&small_root), helper_command("emit-large")).await;
    assert!(result.is_error && result.truncated, "{:?}", result);
    assert!(result.output.contains("exit status: 9") && result.output.chars().count() <= 256, "{:?}", result);
    let pwd = run(&caller, "pwd".to_string()).await;
    assert!(!pwd.is_error, "{:?}", pwd);
    assert_eq!(Path::new(pwd.output.trim()).canonicalize().expect("reported cwd"), workspace.0.canonicalize().expect("workspace"));
    let outside = common::execute(&caller, vec![common::call("outside", "shell", json!({
        "command": "echo must-not-run",
        "description": "Check workspace boundary",
        "cwd": workspace.0.parent().expect("workspace parent").to_string_lossy()
    }))]).await.remove(0);
    let expected_root = workspace.0.canonicalize().expect("canonical workspace");
    let expected_parent = workspace.0.parent().expect("workspace parent").canonicalize().expect("canonical parent");
    assert!(outside.is_error, "{:?}", outside);
    assert_eq!(
        outside.output,
        format!(
            "workspace policy violation: execute shell target '{}' is outside the workspace root '{}'",
            expected_parent.display(),
            expected_root.display()
        ),
        "{:?}",
        outside
    );
}

async fn denial() {
    let workspace = Workspace::new();
    let target = workspace.0.join("existing");
    std::fs::write(&target, "original").expect("fixture");
    let (root, _) = fixture(&workspace.0, "ask", 4096).await;
    let caller = common::caller(&root);
    let broker = root.require_service::<ApprovalBroker>().expect("approval broker");
    let owner = broker.subscribe_general().expect("approval owner");
    let command = format!("  echo captured;\n echo overwrite > {}  \n", quote(&target));
    let original = command.clone();
    let task = tokio::spawn(async move { run(&caller, command).await });
    tokio::time::timeout(Duration::from_secs(5), owner.wait_for_change(0)).await.expect("approval request");
    let requests = owner.snapshot();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].description, SHELL_DESCRIPTION);
    let (kind, _, _, command, shell_type) = shell_parts(&requests[0]);
    assert_eq!(kind, ShellOperationKind::Redirect);
    assert_eq!(command, original.as_str());
    assert_eq!(shell_type, "bash");
    owner.respond(&requests[0].request_id, false, Some("Use a safer path".to_string())).expect("deny");
    let result = tokio::time::timeout(Duration::from_secs(5), task).await.expect("denied result").expect("task");
    assert!(result.is_error, "{:?}", result);
    assert_eq!(result.output, "User denied. What to do instead: Use a safer path", "{:?}", result);
    assert!(!result.output.contains("captured"), "{:?}", result);
    assert_eq!(std::fs::read_to_string(target).expect("existing file"), "original");
}

async fn refusal_provenance() {
    let workspace = Workspace::new();
    let target = workspace.0.join("denied-target");
    std::fs::write(&target, "original").expect("fixture");
    let redirect = || format!("echo overwrite > {}", quote(&target));
    let assert_unchanged = |label: &str| {
        assert_eq!(
            std::fs::read_to_string(&target).expect("existing file"),
            "original",
            "{label}: refused operation changed the file"
        );
    };

    // Explicit responder denial without advice.
    let (root, _) = fixture(&workspace.0, "ask", 4096).await;
    let caller = common::caller(&root);
    let broker = root.require_service::<ApprovalBroker>().expect("approval broker");
    let owner = broker.subscribe_general().expect("approval owner");
    let command = redirect();
    let task = tokio::spawn({
        let caller = caller.clone();
        async move { run(&caller, command).await }
    });
    tokio::time::timeout(Duration::from_secs(5), owner.wait_for_change(0))
        .await
        .expect("explicit denial request");
    let request = owner.snapshot().into_iter().next().expect("pending approval");
    assert_eq!(request.description, SHELL_DESCRIPTION);
    owner.respond(&request.request_id, false, None).expect("explicit denial");
    assert!(owner.snapshot().is_empty(), "answered request stays retired");
    let result = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("explicit denial result")
        .expect("task");
    assert!(result.is_error, "{:?}", result);
    assert_eq!(result.output, "User explicitly denied this shell operation.", "{:?}", result);
    assert!(!result.output.contains("What to do instead:"), "{:?}", result);
    assert_unchanged("explicit denial");
    drop(owner);

    // Direct rule denial never prompts and reports execution-policy provenance.
    let executable = std::env::current_exe()
        .expect("helper executable")
        .canonicalize()
        .expect("canonical helper");
    let marker = workspace.0.join("rule-denied-marker");
    let (rule_root, _) = common::initialized(common::section_with(&workspace.0, json!({
        "default_timeout_ms": 10_000,
        "max_output_chars": 4096,
        "shell": {
            "load_profile": false,
            "load_bashrc": false,
            "default_action": "allow",
            "execute_policy": [{
                "kind": "external",
                "target": executable.to_string_lossy(),
                "action": "deny"
            }]
        }
    }))).await;
    let result = run(
        &common::caller(&rule_root),
        format!("{} touch {}", quote(&executable), quote(&marker)),
    )
    .await;
    assert!(result.is_error, "{:?}", result);
    assert_eq!(result.output, "Shell operation denied by execution policy.", "{:?}", result);
    assert!(!marker.exists(), "rule-denied command executed");

    // No eligible owner: fail closed with the automatic cause, never user intent.
    let (root, _) = fixture(&workspace.0, "ask", 4096).await;
    let result = run(&common::caller(&root), redirect()).await;
    assert!(result.is_error, "{:?}", result);
    assert_eq!(result.output, "Shell approval unavailable: no approval responder.", "{:?}", result);
    assert!(!result.output.contains("User denied"), "{:?}", result);
    assert_unchanged("no responder");

    // Owner disconnect (drop) is distinct from an explicit choice.
    let (root, _) = fixture(&workspace.0, "ask", 4096).await;
    let caller = common::caller(&root);
    let broker = root.require_service::<ApprovalBroker>().expect("approval broker");
    let owner = broker.subscribe_general().expect("approval owner");
    let command = redirect();
    let task = tokio::spawn({
        let caller = caller.clone();
        async move { run(&caller, command).await }
    });
    tokio::time::timeout(Duration::from_secs(5), owner.wait_for_change(0))
        .await
        .expect("disconnect approval request");
    assert_eq!(owner.snapshot().len(), 1);
    drop(owner);
    let result = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("disconnect result")
        .expect("task");
    assert!(result.is_error, "{:?}", result);
    assert_eq!(
        result.output,
        "Shell approval unavailable: approval responder disconnected.",
        "{:?}",
        result
    );
    assert_unchanged("owner disconnect");

    // Explicit unsubscribe.
    let (root, _) = fixture(&workspace.0, "ask", 4096).await;
    let caller = common::caller(&root);
    let broker = root.require_service::<ApprovalBroker>().expect("approval broker");
    let owner = broker.subscribe_general().expect("approval owner");
    let command = redirect();
    let task = tokio::spawn({
        let caller = caller.clone();
        async move { run(&caller, command).await }
    });
    tokio::time::timeout(Duration::from_secs(5), owner.wait_for_change(0))
        .await
        .expect("unsubscribe approval request");
    assert_eq!(owner.snapshot().len(), 1);
    owner.unsubscribe();
    assert!(owner.snapshot().is_empty(), "unsubscribed owner keeps no pending approvals");
    let result = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("unsubscribe result")
        .expect("task");
    assert!(result.is_error, "{:?}", result);
    assert_eq!(
        result.output,
        "Shell approval unavailable: approval responder unsubscribed.",
        "{:?}",
        result
    );
    assert_unchanged("owner unsubscribe");

    // Session close resolves pending requests with its own cause.
    let (root, _) = fixture(&workspace.0, "ask", 4096).await;
    let caller = common::caller(&root);
    let broker = root.require_service::<ApprovalBroker>().expect("approval broker");
    let owner = broker
        .subscribe_session(SessionId::new("session-1"))
        .expect("session approval owner");
    let command = redirect();
    let task = tokio::spawn({
        let caller = caller.clone();
        async move { run(&caller, command).await }
    });
    tokio::time::timeout(Duration::from_secs(5), owner.wait_for_change(0))
        .await
        .expect("session-close approval request");
    assert_eq!(owner.snapshot().len(), 1);
    broker.close_session(&SessionId::new("session-1"));
    assert!(owner.snapshot().is_empty(), "closed session owner keeps no pending approvals");
    let result = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("session-close result")
        .expect("task");
    assert!(result.is_error, "{:?}", result);
    assert_eq!(result.output, "Shell approval unavailable: session closed.", "{:?}", result);
    assert_unchanged("session close");
    drop(owner);

    // Delivery loss is automatic, not a responder decision.
    let (root, _) = fixture(&workspace.0, "ask", 4096).await;
    let caller = common::caller(&root);
    let broker = root.require_service::<ApprovalBroker>().expect("approval broker");
    let owner = broker.subscribe_general().expect("approval owner");
    let command = redirect();
    let task = tokio::spawn({
        let caller = caller.clone();
        async move { run(&caller, command).await }
    });
    tokio::time::timeout(Duration::from_secs(5), owner.wait_for_change(0))
        .await
        .expect("delivery approval request");
    let request = owner.snapshot().into_iter().next().expect("pending approval");
    owner.delivery_failed(&request.request_id).expect("delivery failure");
    assert!(owner.snapshot().is_empty(), "failed delivery request stays retired");
    let result = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("delivery-failure result")
        .expect("task");
    assert!(result.is_error, "{:?}", result);
    assert_eq!(
        result.output,
        "Shell approval unavailable: approval delivery failed.",
        "{:?}",
        result
    );
    assert_unchanged("delivery failure");
    drop(owner);

    // Missing approval context: the executing scope has no approval broker service.
    let (root, _) = fixture(&workspace.0, "ask", 4096).await;
    let executor = root
        .require_service::<dyn ToolExecutor>()
        .expect("tool executor");
    let policy = common::workspace_policy(&root);
    let detached = Scope::new_root(ConfigDocument::new());
    detached.set_local(
        &keys::AGENT_CONTEXT,
        AgentContextState {
            session_id: SessionId::new("detached-session"),
            agent_id: AgentId::new("detached-agent"),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        },
    );
    detached.set_local(
        &keys::TURN_STATE,
        TurnState {
            session_id: SessionId::new("detached-session"),
            agent_id: AgentId::new("detached-agent"),
            turn_id: TurnId::new("detached-turn"),
            iteration: 1,
            provider: "mock".to_string(),
            model: "mock".to_string(),
            started_at_ms: 1,
        },
    );
    detached.set_local(&keys::WORKSPACE_POLICY, policy);
    let result = executor
        .execute_batch(
            &detached,
            "detached-batch".to_string(),
            vec![common::call(
                "detached-shell",
                "shell",
                json!({"command": redirect(), "description": SHELL_DESCRIPTION}),
            )],
        )
        .await
        .expect("detached batch")
        .into_iter()
        .next()
        .expect("one result");
    assert!(result.is_error, "{:?}", result);
    assert_eq!(
        result.output,
        "Shell approval unavailable: missing approval context.",
        "{:?}",
        result
    );
    assert_unchanged("missing approval context");
}

async fn denied_effects() {
    let workspace = Workspace::new();
    let existing = workspace.0.join("existing");
    let missing = workspace.0.join("missing");
    let marker = workspace.0.join("marker");
    let source = workspace.0.join("source-fixture");
    std::fs::write(&existing, "original").expect("existing file");
    std::fs::write(&source, format!("echo executed > {}\n", quote(&marker))).expect("source file");
    let (root, _) = fixture(&workspace.0, "deny", 4096).await;
    let caller = common::caller(&root);
    for command in [
        format!("echo overwrite > {}", quote(&existing)),
        format!("{{ echo body; }} <> {}", quote(&missing)),
        format!("echo $(< {})", quote(&existing)),
        format!("nonexistent-command 2>> {} | true", quote(&missing)),
    ] {
        let result = run(&caller, command).await;
        assert!(result.is_error, "{:?}", result);
        assert_eq!(result.output, "Shell operation denied by execution policy.", "{:?}", result);
        assert!(!result.output.contains("body"), "{:?}", result);
    }
    let (no_owner_root, _) = fixture(&workspace.0, "ask", 4096).await;
    let no_owner = run(&common::caller(&no_owner_root), format!("echo overwrite > {}", quote(&existing))).await;
    assert!(no_owner.is_error, "{:?}", no_owner);
    assert_eq!(no_owner.output, "Shell approval unavailable: no approval responder.", "{:?}", no_owner);
    assert_eq!(std::fs::read_to_string(&existing).expect("existing file"), "original");
    let (ask_root, _) = fixture(&workspace.0, "ask", 4096).await;
    let ask_caller = common::caller(&ask_root);
    let broker = ask_root.require_service::<ApprovalBroker>().expect("approval broker");
    let owner = broker.subscribe_general().expect("approval owner");
    let command = format!("PATH={}:$PATH; source source-fixture", quote(&workspace.0));
    let original = command.clone();
    let task = tokio::spawn(async move { run(&ask_caller, command).await });
    tokio::time::timeout(Duration::from_secs(5), owner.wait_for_change(0)).await.expect("source approval");
    let requests = owner.snapshot();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].description, SHELL_DESCRIPTION);
    let (kind, target, _, command, shell_type) = shell_parts(&requests[0]);
    assert_eq!(kind, ShellOperationKind::Source);
    assert_eq!(command, original.as_str());
    assert_eq!(shell_type, "bash");
    assert_eq!(Path::new(target).canonicalize().expect("resolved source"), source.canonicalize().expect("fixture source"));
    owner.respond(&requests[0].request_id, false, None).expect("deny source");
    let result = tokio::time::timeout(Duration::from_secs(5), task).await.expect("source result").expect("task");
    assert!(result.is_error, "{:?}", result);
    assert_eq!(std::fs::read_to_string(existing).expect("existing file"), "original");
    assert!(!missing.exists(), "denied read/write redirect created a file");
    assert!(!marker.exists(), "denied source executed its body");
}

async fn redirect_operators() {
    let workspace = Workspace::new();
    let target = workspace.0.join("redirected");
    std::fs::write(&target, "original\n").expect("fixture");
    let (root, _) = fixture(&workspace.0, "ask", 4096).await;
    let caller = common::caller(&root);
    let broker = root.require_service::<ApprovalBroker>().expect("approval broker");
    let owner = broker.subscribe_general().expect("approval owner");

    for (operator, text, before, expected) in [
        (">|", "first", "original\n", "first\n"),
        (">>", "second", "first\n", "first\nsecond\n"),
        (">", "third", "first\nsecond\n", "third\n"),
    ] {
        let revision = owner.revision();
        let command = format!("echo {text} {operator} {}", quote(&target));
        let original = command.clone();
        let caller = caller.clone();
        let task = tokio::spawn(async move { run(&caller, command).await });
        tokio::time::timeout(Duration::from_secs(5), owner.wait_for_change(revision))
            .await.expect("approval request");
        let requests = owner.snapshot();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].description, SHELL_DESCRIPTION);
        let (kind, operation_target, args, command, shell_type) = shell_parts(&requests[0]);
        assert_eq!(kind, ShellOperationKind::Redirect);
        assert_eq!(args.first().map(String::as_str), Some(operator));
        assert_eq!(command, original.as_str());
        assert_eq!(shell_type, "bash");
        assert_ne!(command, operation_target);
        assert_eq!(std::fs::read_to_string(&target).expect("before approval"), before);
        owner.respond(&requests[0].request_id, true, None).expect("allow redirect");
        let result = tokio::time::timeout(Duration::from_secs(5), task)
            .await.expect("redirect must not request approval twice").expect("task");
        assert!(!result.is_error, "{result:?}");
        assert_eq!(std::fs::read_to_string(&target).expect("redirected file"), expected);
    }
}

#[cfg(unix)]
async fn startup() {
    let workspace = Workspace::new();
    let (root, _) = common::initialized(common::section_with(&workspace.0, json!({
        "default_timeout_ms": 10_000,
        "shell": {
            "load_profile": true,
            "load_bashrc": true,
            "default_action": "allow",
            "execute_policy": [
                {"kind": "function", "target": "startup_fn", "action": "deny"}
            ]
        }
    }))).await;
    let caller = common::caller(&root);
    let result = run(&caller, "echo \"$PROFILE_VALUE:$RC_VALUE\"".to_string()).await;
    assert!(!result.is_error && result.output.contains("profile:rc"), "{:?}", result);
    let result = run(&caller, "startup_fn".to_string()).await;
    assert!(result.is_error, "{:?}", result);
    assert!(!result.output.contains("profile-function-body"), "{:?}", result);
}

#[cfg(unix)]
async fn pushd_boundary() {
    let workspace = Workspace::new();
    let inside = workspace.0.join("inside");
    std::fs::create_dir(&inside).expect("inside dir");
    let outside = workspace
        .0
        .canonicalize()
        .expect("workspace")
        .parent()
        .expect("workspace parent")
        .to_path_buf();
    let executable = std::env::current_exe()
        .expect("helper executable")
        .canonicalize()
        .expect("canonical helper");
    let (root, _) = fixture(&workspace.0, "allow", 4096).await;
    let caller = common::caller(&root);
    let canonical_root = workspace.0.canonicalize().expect("canonical workspace");
    let expected_boundary = format!(
        "workspace policy violation: shell working directory '{}' is outside the workspace root '{}'",
        outside.display(),
        canonical_root.display()
    );

    for (label, argument) in [("absolute", quote(&outside)), ("relative", "..".to_string())] {
        let marker = workspace.0.join(format!("escaped-{label}"));
        let command = format!(
            "pushd {}; {} write-cwd {}",
            argument,
            quote(&executable),
            quote(&marker)
        );
        let result = run(&caller, command).await;
        assert!(result.is_error, "pushd {label} outside workspace must be denied: {result:?}");
        assert_eq!(result.output, expected_boundary, "pushd {label} boundary provenance");
        assert!(
            !marker.exists(),
            "a command ran after denied pushd {label}"
        );
    }

    let marker = workspace.0.join("inside-cwd");
    let command = format!(
        "pushd {}; {} write-cwd {}",
        quote(&inside),
        quote(&executable),
        quote(&marker)
    );
    let result = run(&caller, command).await;
    assert!(!result.is_error, "{result:?}");
    let recorded_text = std::fs::read_to_string(&marker).expect("inside cwd record");
    let recorded = Path::new(recorded_text.trim())
        .canonicalize()
        .expect("recorded cwd");
    assert_eq!(recorded, inside.canonicalize().expect("canonical inside"));
}

#[cfg(unix)]
async fn keep_pipe_refusal() {
    let workspace = Workspace::new();
    let liveness = workspace.0.join("liveness");
    let readiness = workspace.0.join("holder-ready");
    for fifo in [&liveness, &readiness] {
        assert!(std::process::Command::new("mkfifo")
            .arg(fifo)
            .status()
            .expect("mkfifo")
            .success());
    }
    let executable = std::env::current_exe()
        .expect("helper executable")
        .canonicalize()
        .expect("canonical helper");
    let marker = workspace.0.join("denied-command-ran");
    let watcher = tokio::process::Command::new(&executable)
        .arg("watch-gate")
        .arg(&liveness)
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("liveness watcher");
    let (root, _) = common::initialized(common::section_with(&workspace.0, json!({
        "default_timeout_ms": 30_000,
        "max_output_chars": 4096,
        "shell": {
            "load_profile": false,
            "load_bashrc": false,
            "default_action": "ask",
            "execute_policy": [{
                "kind": "external",
                "target": executable.to_string_lossy(),
                "args": ["spawn-holder", "**"],
                "match": "glob",
                "action": "allow"
            }]
        }
    }))).await;
    let caller = common::caller(&root);
    let broker = root.require_service::<ApprovalBroker>().expect("approval broker");
    let owner = broker.subscribe_general().expect("approval owner");
    let command = format!(
        "{} spawn-holder {} {}; {} ask-target {}",
        quote(&executable),
        quote(&liveness),
        quote(&readiness),
        quote(&executable),
        quote(&marker)
    );
    let original = command.clone();
    let task = tokio::spawn({
        let caller = caller.clone();
        async move { run(&caller, command).await }
    });

    let advice = "Use a workspace-safe command instead";
    let mut revision = owner.revision();
    let request = loop {
        if let Some(request) = owner.snapshot().into_iter().find(|request| {
            matches!(
                &request.operation,
                ApprovalOperation::Shell {
                    kind: ShellOperationKind::External,
                    ..
                }
            )
        }) {
            break request;
        }
        revision = tokio::time::timeout(Duration::from_secs(5), owner.wait_for_change(revision))
            .await
            .expect("approval request")
            .expect("approval owner active");
    };
    let (_, _, args, command, shell_type) = shell_parts(&request);
    assert!(
        args.iter().any(|argument| argument == "ask-target"),
        "unexpected approval request: {request:?}"
    );
    assert_eq!(command, original.as_str(), "unexpected approval request: {request:?}");
    assert_eq!(shell_type, "bash", "unexpected approval request: {request:?}");
    assert_eq!(request.description, SHELL_DESCRIPTION, "unexpected approval request: {request:?}");
    assert_ne!(command, args.join(" ").as_str());
    owner
        .respond(&request.request_id, false, Some(advice.to_string()))
        .expect("deny with advice");

    let result = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("refusal must settle promptly while the child keeps pipes open")
        .expect("shell task");
    assert!(result.is_error, "{result:?}");
    assert!(
        result.output.contains("User denied. What to do instead:"),
        "{result:?}"
    );
    assert!(result.output.contains(advice), "{result:?}");
    assert!(!result.output.contains("timed out"), "{result:?}");
    assert!(!marker.exists(), "denied command executed");

    let observed = tokio::time::timeout(Duration::from_secs(5), watcher.wait_with_output())
        .await
        .expect("worker descendants terminated and pipes closed")
        .expect("watcher");
    assert!(observed.status.success());
    assert_eq!(observed.stdout, b"open");
}

#[cfg(unix)]
async fn startup_cwd() {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .expect("isolated HOME from test wrapper");
    let workspace = Workspace::new();
    let first = workspace.0.join("agent-cwd-one");
    let second = workspace.0.join("agent-cwd-two");
    std::fs::create_dir(&first).expect("first agent cwd");
    std::fs::create_dir(&second).expect("second agent cwd");
    let (root, _) = common::initialized(common::section_with(&workspace.0, json!({
        "default_timeout_ms": 10_000,
        "shell": {
            "load_profile": true,
            "load_bashrc": true,
            "default_action": "allow"
        }
    }))).await;
    let caller = common::caller(&root);

    let first_result = common::execute(
        &caller,
        vec![common::call(
            "cwd-one",
            "shell",
            json!({
                "command": "pwd",
                "description": SHELL_DESCRIPTION,
                "cwd": first.to_string_lossy()
            }),
        )],
    )
    .await
    .remove(0);
    assert!(!first_result.is_error, "{first_result:?}");
    let second_result = common::execute(
        &caller,
        vec![common::call(
            "cwd-two",
            "shell",
            json!({
                "command": "pwd",
                "description": SHELL_DESCRIPTION,
                "cwd": second.to_string_lossy()
            }),
        )],
    )
    .await
    .remove(0);
    assert!(!second_result.is_error, "{second_result:?}");
    assert_eq!(
        Path::new(first_result.output.trim())
            .canonicalize()
            .expect("first reported cwd"),
        first.canonicalize().expect("canonical first cwd")
    );
    assert_eq!(
        Path::new(second_result.output.trim())
            .canonicalize()
            .expect("second reported cwd"),
        second.canonicalize().expect("canonical second cwd")
    );

    let record = std::fs::read_to_string(home.join("startup-cwd.txt")).expect("startup cwd record");
    let lines: Vec<_> = record.lines().filter(|line| !line.trim().is_empty()).collect();
    assert_eq!(lines.len(), 2, "expected two startup cwd records: {record:?}");
    let first_startup = Path::new(lines[0])
        .canonicalize()
        .expect("canonical first startup cwd");
    let second_startup = Path::new(lines[1])
        .canonicalize()
        .expect("canonical second startup cwd");
    assert_eq!(
        first_startup, second_startup,
        "startup cwd must be trusted and independent of agent cwd"
    );
    assert_ne!(
        first_startup,
        first.canonicalize().expect("canonical first cwd"),
        "profile ran in the agent-selected cwd"
    );
    assert_ne!(
        first_startup,
        second.canonicalize().expect("canonical second cwd"),
        "profile ran in the agent-selected cwd"
    );
}

#[cfg(unix)]
async fn startup_early_exit() {
    let workspace = Workspace::new();
    let executable = std::env::current_exe()
        .expect("helper executable")
        .canonicalize()
        .expect("canonical helper");
    let marker = workspace.0.join("command-after-early-startup-exit");
    let (root, _) = common::initialized(common::section_with(&workspace.0, json!({
        "default_timeout_ms": 10_000,
        "shell": {
            "load_profile": true,
            "load_bashrc": true,
            "default_action": "allow"
        }
    }))).await;
    let command = format!("{} touch {}", quote(&executable), quote(&marker));
    let result = run(&common::caller(&root), command).await;
    assert!(
        result.is_error,
        "startup exiting 0 before Ready must not report command success: {result:?}"
    );
    assert!(!marker.exists(), "agent command executed without Ready handshake");
}

#[cfg(unix)]
async fn nested() {
    let workspace = Workspace::new();
    let (root, _) = fixture(&workspace.0, "allow", 4096).await;
    let caller = common::caller(&root);
    let result = run(&caller,
        "test_fn() { echo function-ok; }; echo \"$(echo substitution-ok)\"; test_fn | cat".to_string()
    ).await;
    assert!(!result.is_error, "{:?}", result);
    assert!(result.output.contains("substitution-ok") && result.output.contains("function-ok"), "{:?}", result);

    let executable = std::env::current_exe().expect("helper executable").canonicalize().expect("canonical helper");
    let marker = workspace.0.join("nested-effect");
    let (denied_root, _) = common::initialized(common::section_with(&workspace.0, json!({
        "default_timeout_ms": 10_000,
        "shell": {
            "load_profile": false,
            "load_bashrc": false,
            "default_action": "allow",
            "execute_policy": [
                {"kind": "external", "target": executable.to_string_lossy(), "action": "deny"}
            ]
        }
    }))).await;
    let command = format!("echo \"$({} touch {})\"", quote(&executable), quote(&marker));
    let result = run(&common::caller(&denied_root), command).await;
    assert!(result.is_error, "{:?}", result);
    assert!(!marker.exists(), "denied nested command caused its filesystem effect");
}

#[cfg(unix)]
async fn managed_jobs() {
    let workspace = Workspace::new();
    std::fs::create_dir(workspace.0.join("child")).expect("child directory");
    let (root, _) = fixture(&workspace.0, "allow", 4096).await;
    let caller = common::caller(&root);
    for (command, expected) in [
        ("echo hi & wait", "hi\n"),
        ("value=outer; value=inner echo \"$value\" & wait; echo \"$value\"", "outer\nouter\n"),
        ("{ echo compound; } & wait", "compound\n"),
        ("echo pipeline | { read line; echo \"$line\"; } & wait", "pipeline\n"),
        ("false & job=$!; wait \"$job\"; echo \"status:$?\"", "status:1\n"),
        ("value=parent; { value=child; cd child; echo \"$value\"; pwd; } & wait; echo \"$value\"; pwd", ""),
        ("f() { echo inherited-function; }; { f; } & wait", "inherited-function\n"),
        ("f() { local value=local; { echo \"$value\"; } & wait; }; f", "local\n"),
        ("{ { echo nested; } & wait; } & wait", "nested\n"),
        ("coproc echo coproc; read line <&${COPROC[0]}; echo \"$line\"", "coproc\n"),
        ("coproc { echo compound-coproc; }; read line <&${COPROC[0]}; echo \"$line\"", "compound-coproc\n"),
    ] {
        let result = tokio::time::timeout(Duration::from_secs(12), run(&caller, command.to_string()))
            .await.expect("job deadline");
        assert!(!result.is_error, "command: {command}, result: {result:?}");
        if expected.is_empty() {
            let root = workspace.0.canonicalize().expect("workspace");
            let child = root.join("child");
            assert_eq!(result.output, format!("child\n{}\nparent\n{}\n", child.display(), root.display()));
        } else {
            assert_eq!(result.output, expected, "command: {command}");
        }
    }
    let result = tokio::time::timeout(Duration::from_secs(12), run(&caller, "false & wait $!".to_string()))
        .await.expect("job deadline");
    assert!(result.is_error && result.output.contains("exit status: 1"), "{result:?}");
}

#[cfg(unix)]
async fn managed_job_transport() {
    let workspace = Workspace::new();
    let (root, _) = fixture(&workspace.0, "allow", 4096).await;
    let caller = common::caller(&root);
    let executable = quote(&std::env::current_exe().expect("helper executable"));
    let command = format!("private_fn() {{ echo unused; }}; coproc {{ {executable} emit-job; }}; read line <&${{COPROC[0]}}; echo \"$line\"");
    let result = tokio::time::timeout(Duration::from_secs(12), run(&caller, command)).await.expect("coproc deadline");
    assert!(!result.is_error, "{result:?}");
    assert_eq!(result.output, "external-ok\n");
    for coproc in [false, true] {
        let job = if coproc {
            "coproc { private_fn; }; read line <&${COPROC[0]}; echo \"$line\""
        } else {
            "{ private_fn; } & wait"
        };
        let command = format!("private_fn() {{ {executable} emit-job; }}; {job}");
        let result = tokio::time::timeout(Duration::from_secs(12), run(&caller, command)).await.expect("function job deadline");
        assert!(!result.is_error, "coproc: {coproc}, result: {result:?}");
        assert_eq!(result.output, "external-ok\n");
    }
    for coproc in [false, true] {
        let body = "set -- $value; echo \"$1/$2\"; case $- in *f*) echo noglob;; esac";
        let job = if coproc {
            format!("coproc {{ {body}; }}; read first <&${{COPROC[0]}}; read second <&${{COPROC[0]}}; echo \"$first\"; echo \"$second\"")
        } else {
            format!("{{ {body}; }} & wait")
        };
        let command = format!("IFS=:; value=a:b; set -f; {job}");
        let result = tokio::time::timeout(Duration::from_secs(12), run(&caller, command)).await.expect("shell state deadline");
        assert!(!result.is_error, "coproc: {coproc}, result: {result:?}");
        assert_eq!(result.output, "a/b\nnoglob\n");
    }

    let transport = workspace.0.join("untrusted-command");
    std::fs::write(&transport, "echo injected\n").expect("transport fixture");
    let command = format!("export __RUBASH_CMD_FILE={}; coproc {{ echo safe; }}; read line <&${{COPROC[0]}}; echo \"$line\"", quote(&transport));
    let result = tokio::time::timeout(Duration::from_secs(12), run(&caller, command)).await.expect("transport deadline");
    assert!(!result.is_error, "{result:?}");
    assert_eq!(result.output, "safe\n");
    assert_eq!(std::fs::read_to_string(&transport).expect("transport remains"), "echo injected\n");

    for variable in ["LD_PRELOAD", "DYLD_INSERT_LIBRARIES"] {
        for coproc in [false, true] {
            let marker = workspace.0.join(format!("{variable}-{coproc}"));
            let body = format!("echo leaked > {}", quote(&marker));
            let job = if coproc { format!("coproc {{ {body}; }}; wait") } else { format!("{{ {body}; }} & wait") };
            let command = format!("export {variable}=/nonexistent/rcode-inert-loader; {job}");
            let result = tokio::time::timeout(Duration::from_secs(12), run(&caller, command)).await.expect("loader guard deadline");
            assert!(result.is_error, "variable: {variable}, coproc: {coproc}, result: {result:?}");
            assert!(!marker.exists(), "wrapper executed with changed {variable}");
        }
    }
}

#[cfg(unix)]
async fn managed_job_unwaited() {
    let workspace = Workspace::new();
    let liveness = workspace.0.join("liveness");
    let readiness = workspace.0.join("readiness");
    for fifo in [&liveness, &readiness] {
        assert!(std::process::Command::new("mkfifo").arg(fifo).status().expect("mkfifo").success());
    }
    let observer = tokio::process::Command::new(std::env::current_exe().expect("helper executable"))
        .arg("watch-gate").arg(&liveness).stdout(std::process::Stdio::piped())
        .kill_on_drop(true).spawn().expect("liveness observer");
    let (root, _) = fixture(&workspace.0, "allow", 4096).await;
    let caller = common::caller(&root);
    let command = format!("{{ {} job-hold {} {}; }} & read line < {}; echo done",
        quote(&std::env::current_exe().expect("helper executable")),
        quote(&liveness), quote(&readiness), quote(&readiness));
    let result = tokio::time::timeout(Duration::from_secs(12), run(&caller, command)).await.expect("unwaited job deadline");
    assert!(!result.is_error, "{result:?}");
    assert_eq!(result.output, "done\n");
    let observed = tokio::time::timeout(Duration::from_secs(5), observer.wait_with_output()).await.expect("unwaited child closed liveness").expect("observer");
    assert!(observed.status.success());
    assert_eq!(observed.stdout, b"open");
}

#[cfg(unix)]
async fn managed_job_denial() {
    let workspace = Workspace::new();
    let target = workspace.0.join("denied");
    let (root, _) = fixture(&workspace.0, "ask", 4096).await;
    let caller = common::caller(&root);
    let broker = root.require_service::<ApprovalBroker>().expect("approval broker");
    let owner = broker.subscribe_general().expect("approval owner");
    let command = format!(
        "  {{\n    {{ echo forbidden > {}; }} & wait;\n  }} & wait  \n",
        quote(&target)
    );
    let original = command.clone();
    let task = tokio::spawn(async move { run(&caller, command).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut revision = owner.revision();
        loop {
            for request in owner.snapshot() {
                let (kind, operation_target, _, command, shell_type) = shell_parts(&request);
                assert_eq!(command, original.as_str(), "{request:?}");
                assert_eq!(shell_type, "bash", "{request:?}");
                assert_eq!(request.description, SHELL_DESCRIPTION, "{request:?}");
                if kind == ShellOperationKind::Redirect {
                    assert_eq!(Path::new(operation_target), target);
                    owner.respond(&request.request_id, false, Some("Use another destination".to_string())).expect("deny");
                    return;
                }
                assert_eq!(kind, ShellOperationKind::Builtin, "{request:?}");
                assert_eq!(operation_target, "wait", "{request:?}");
                owner.respond(&request.request_id, true, None).expect("allow wait");
            }
            revision = owner.wait_for_change(revision).await.expect("approval owner active");
        }
    }).await.expect("nested redirect approval");
    let result = tokio::time::timeout(Duration::from_secs(5), task).await.expect("denied result").expect("task");
    assert!(result.is_error && result.output.contains("User denied. What to do instead:") && result.output.contains("Use another destination"), "{result:?}");
    assert!(!result.output.contains("forbidden"), "{result:?}");
    assert!(!target.exists(), "denied nested redirect created a file");
}

#[cfg(unix)]
async fn managed_job_cancel() {
    let workspace = Workspace::new();
    let fifo = workspace.0.join("liveness");
    assert!(std::process::Command::new("mkfifo").arg(&fifo).status().expect("mkfifo").success());
    let observer = tokio::process::Command::new(std::env::current_exe().expect("helper executable"))
        .arg("watch-gate").arg(&fifo).stdout(std::process::Stdio::piped())
        .kill_on_drop(true).spawn().expect("liveness observer");
    let (root, _) = fixture(&workspace.0, "allow", 4096).await;
    let caller = common::caller(&root);
    let mut chunks = caller.event_bus().subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All).expect("chunks");
    let command = format!("{{ {} gate {}; echo stray; }} & wait", quote(&std::env::current_exe().expect("helper executable")), quote(&fifo));
    let task = tokio::spawn({ let caller = caller.clone(); async move { run(&caller, command).await } });
    let mut text = String::new();
    while !text.contains("ready") {
        let event = tokio::time::timeout(Duration::from_secs(5), chunks.recv()).await.expect("ready chunk").expect("chunk");
        text.push_str(&event.payload.chunk);
    }
    caller.cancel();
    let result = tokio::time::timeout(Duration::from_secs(5), task).await.expect("cancelled task").expect("task");
    assert!(result.is_error && !result.output.contains("stray"), "{result:?}");
    let observed = tokio::time::timeout(Duration::from_secs(5), observer.wait_with_output()).await.expect("descendant closed liveness").expect("observer");
    assert!(observed.status.success());
    assert_eq!(observed.stdout, b"open");
    for event in chunks.drain_observer_snapshot().expect("chunk snapshot") {
        assert!(!event.payload.chunk.contains("stray"));
    }
}

#[cfg(unix)]
async fn stream_cancel(quiesce: bool, timeout: bool) {
    let workspace = Workspace::new();
    let fifo = workspace.0.join("liveness");
    assert!(std::process::Command::new("mkfifo").arg(&fifo).status().expect("mkfifo").success());
    let observer = tokio::process::Command::new(std::env::current_exe().expect("helper executable"))
        .arg("watch-gate").arg(&fifo)
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn().expect("liveness observer");
    let (root, extension) = fixture(&workspace.0, "allow", 4096).await;
    let caller = if timeout {
        let mut policy = common::workspace_policy(&root);
        policy.default_timeout_ms = 2_000;
        common::caller_with_policy(&root, policy)
    } else {
        common::caller(&root)
    };
    let mut chunks = caller.event_bus().subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All).expect("chunks");
    let command = format!("{} gate {}", quote(&std::env::current_exe().expect("helper executable")), quote(&fifo));
    let task = tokio::spawn({ let caller = caller.clone(); async move { run(&caller, command).await } });
    let mut text = String::new();
    while !text.contains("ready") {
        let event = tokio::time::timeout(Duration::from_secs(5), chunks.recv()).await.expect("ready chunk").expect("chunk");
        assert_eq!(event.payload.stream, "stdout");
        text.push_str(&event.payload.chunk);
    }
    assert!(!task.is_finished());
    if quiesce {
        for phase in [QuiescePhase::StopIngress, QuiescePhase::DrainProducers, QuiescePhase::DrainObservers] {
            extension.quiesce(&root, phase).await.expect("quiesce");
            assert!(!task.is_finished(), "quiesce killed the worker");
        }
    }
    if !timeout { caller.cancel(); }
    let result = tokio::time::timeout(Duration::from_secs(5), task).await.expect("stopped task").expect("task");
    assert!(result.is_error, "{:?}", result);
    let observed = tokio::time::timeout(Duration::from_secs(5), observer.wait_with_output()).await.expect("worker descendant closed liveness").expect("observer");
    assert!(observed.status.success());
    assert_eq!(observed.stdout, b"open");
}

#[cfg(unix)]
async fn split_utf8() {
    let workspace = Workspace::new();
    let fifo = workspace.0.join("utf8-gate");
    assert!(std::process::Command::new("mkfifo").arg(&fifo).status().expect("mkfifo").success());
    let (root, _) = fixture(&workspace.0, "allow", 4096).await;
    let caller = common::caller(&root);
    let mut chunks = caller.event_bus().subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All).expect("chunks");
    let command = format!("{} split-gate {}", quote(&std::env::current_exe().expect("helper executable")), quote(&fifo));
    let task = tokio::spawn(async move { run(&caller, command).await });
    let first = tokio::time::timeout(Duration::from_secs(5), chunks.recv()).await.expect("first chunk").expect("chunk");
    assert_eq!(first.payload.stream, "stdout");
    assert_eq!(first.payload.chunk, "A");
    assert!(!task.is_finished());
    let writer = tokio::process::Command::new(std::env::current_exe().expect("helper executable"))
        .arg("write-gate").arg(&fifo).kill_on_drop(true).spawn().expect("gate writer");
    let status = tokio::time::timeout(Duration::from_secs(5), writer.wait_with_output()).await.expect("gate release").expect("gate writer");
    assert!(status.status.success());
    let result = tokio::time::timeout(Duration::from_secs(5), task).await.expect("shell result").expect("task");
    assert!(!result.is_error, "{:?}", result);
    assert_eq!(result.output, "A€B");
    let mut text = first.payload.chunk.clone();
    while text.chars().count() < result.output.chars().count() {
        let event = tokio::time::timeout(Duration::from_secs(5), chunks.recv()).await.expect("remaining chunk").expect("chunk");
        assert_eq!(event.payload.stream, "stdout");
        text.push_str(&event.payload.chunk);
    }
    assert_eq!(text, result.output);
}

async fn private_capture() {
    let workspace = Workspace::new();
    let (root, _) = fixture(&workspace.0, "allow", 256).await;
    let caller = common::caller(&root);
    let recorder = std::sync::Arc::new(RecordingPrivateResults::default());
    let grant: std::sync::Arc<dyn rcode_protocol::PrivateResultAccess> = recorder.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant);
    let mut chunks = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("chunks");
    let result = run(&caller, helper_command("emit-utf8-large")).await;
    assert!(!result.is_error && result.truncated, "{result:?}");
    assert!(result.output.chars().count() <= 256, "{result:?}");
    assert!(
        result.output.contains("artifact://recorded-private-result"),
        "successful oversized output advertises the captured reference: {result:?}"
    );
    let captures = recorder
        .captures
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    assert_eq!(captures.len(), 1, "one capture for the oversized success");
    assert_eq!(captures[0].0, "shell");
    assert_eq!(captures[0].1, "\u{20AC}".repeat(300));
    assert!(captures[0].2, "complete merged output was captured");
    let events = chunks.drain_observer_snapshot().expect("chunk snapshot");
    let streamed: String = events
        .iter()
        .filter(|event| event.payload.stream == "stdout")
        .map(|event| event.payload.chunk.as_str())
        .collect();
    assert_eq!(
        streamed,
        "\u{20AC}".repeat(256),
        "chunks stay within the scalar budget and reassemble split UTF-8"
    );

    recorder
        .captures
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clear();
    for (scenario, count) in [("emit-utf8-under", 120), ("emit-utf8-exact", 256)] {
        let result = run(&caller, helper_command(scenario)).await;
        assert!(!result.is_error && !result.truncated, "{result:?}");
        assert_eq!(result.output, "\u{20AC}".repeat(count));
        assert!(result.output.len() > 256, "UTF-8 bytes exceed the scalar budget");
        assert!(
            recorder.captures.lock().unwrap_or_else(|error| error.into_inner()).is_empty(),
            "output within the scalar budget must not be staged"
        );
    }

    let small = run(&caller, "printf tiny".to_string()).await;
    assert!(!small.is_error && !small.truncated, "{small:?}");
    assert_eq!(small.output, "tiny");
    assert!(
        !small.output.contains("artifact://"),
        "under-budget output needs no reference: {small:?}"
    );
    assert!(
        recorder
            .captures
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .is_empty(),
        "under-budget output must not be staged"
    );

    let failed = run(&caller, helper_command("emit-utf8-large-nonzero")).await;
    assert!(failed.is_error && failed.truncated, "{failed:?}");
    assert!(failed.output.contains("exit status: 9"), "{failed:?}");
    assert!(failed.output.chars().count() <= 256, "{failed:?}");
    assert!(
        recorder
            .captures
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .is_empty(),
        "nonzero exits must not capture or advertise a reference"
    );
    assert!(
        !failed.output.contains("artifact://"),
        "{failed:?}"
    );
}

async fn description_validity() {
    let workspace = Workspace::new();
    let marker = workspace.0.join("description-effect");
    let command = format!("echo executed > {}", quote(&marker));
    let (root, _) = fixture(&workspace.0, "allow", 4096).await;
    let caller = common::caller(&root);

    let invalid: Vec<(&str, Option<String>)> = vec![
        ("missing", None),
        ("blank", Some("   \t ".to_string())),
        ("newline", Some("first\nsecond".to_string())),
        ("control", Some("bad\u{7}value".to_string())),
        ("oversized", Some("x".repeat(33))),
    ];
    for (label, description) in invalid {
        let result = run_with_description(&caller, command.clone(), description.as_deref()).await;
        assert!(result.is_error, "{label}: {result:?}");
        assert!(!marker.exists(), "{label}: invalid description executed the command");
    }

    // Direct tool execution bypasses the executor and must validate the same rules.
    let shell = common::registry(&root).get("shell").expect("shell");
    let policy = common::workspace_policy(&caller);
    for (label, arguments) in [
        ("missing", json!({"command": command.clone()})),
        ("blank", json!({"command": command.clone(), "description": "  "})),
        ("newline", json!({"command": command.clone(), "description": "one\ntwo"})),
        ("oversized", json!({"command": command.clone(), "description": "x".repeat(33)})),
    ] {
        let arguments = arguments.as_object().cloned().expect("object arguments");
        let result = Tool::execute(shell.as_ref(), &caller, &policy, arguments).await;
        assert!(result.is_err(), "direct {label}: expected rejection");
        assert!(!marker.exists(), "direct {label}: invalid description executed the command");
    }

    // 32 Unicode scalar values are accepted even when they exceed 32 UTF-8 bytes.
    let valid = format!("{}🦀", "a".repeat(31));
    assert_eq!(valid.chars().count(), 32);
    assert!(valid.len() > 32);
    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("starts");
    let result = run_with_description(&caller, command.clone(), Some(&valid)).await;
    assert!(!result.is_error, "{result:?}");
    assert!(marker.exists(), "valid description did not execute the command");
    std::fs::remove_file(&marker).expect("reset marker");
    let events = started.drain_observer_snapshot().expect("starts snapshot");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].payload.title, valid);

    // The description reaches parent approval requests.
    let (ask_root, _) = fixture(&workspace.0, "ask", 4096).await;
    let ask_caller = common::caller(&ask_root);
    let broker = ask_root
        .require_service::<ApprovalBroker>()
        .expect("approval broker");
    let owner = broker.subscribe_general().expect("approval owner");
    let ask_description = "Create marker file";
    let task = tokio::spawn({
        let caller = ask_caller.clone();
        let command = command.clone();
        async move { run_with_description(&caller, command, Some(ask_description)).await }
    });
    tokio::time::timeout(Duration::from_secs(5), owner.wait_for_change(0))
        .await
        .expect("approval request");
    let requests = owner.snapshot();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].description, ask_description, "{requests:?}");
    owner
        .respond(&requests[0].request_id, false, None)
        .expect("deny");
    let result = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("ask result")
        .expect("task");
    assert!(result.is_error, "{result:?}");
    assert!(!marker.exists(), "denied command executed");
}

async fn presentation(markdown: bool) {
    let workspace = Workspace::new();
    let (root, _) = fixture(&workspace.0, "allow", 4096).await;
    let caller = common::caller(&root);
    let mut started = caller.event_bus().subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All).expect("starts");
    let mut updated = caller.event_bus().subscribe_observer(&topics::TOOL_PRESENTATION_UPDATED, ScopeFilter::All).expect("updates");
    let mut completed = caller.event_bus().subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All).expect("completion");
    let command = if markdown { "printf 'before\\n```\\nafter'" } else { "printf alphabeta" };
    let expected = if markdown { "before\n```\nafter" } else { "alphabeta" };
    let description = if markdown { "Render markdown output" } else { "Stream short output" };
    let request = common::call(
        "shell-call",
        "shell",
        json!({"command": command, "description": description}),
    );
    let result = common::execute(&caller, vec![request.clone()]).await.remove(0);
    assert!(!result.is_error, "{:?}", result);
    assert_eq!(result.output, expected);
    let starts = started.drain_observer_snapshot().expect("starts");
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].payload.mode, ToolPresentationMode::Stream);
    assert_eq!(starts[0].payload.title, description);
    assert_ne!(starts[0].payload.summary, "Command output stream");
    assert!(starts[0].payload.preview.is_none());
    let updates = updated.drain_observer_snapshot().expect("updates");
    assert!(!updates.is_empty());
    for update in &updates {
        let presentation = &update.payload;
        assert_eq!(presentation.mode, ToolPresentationMode::Stream);
        assert_eq!(presentation.title, description);
        assert_ne!(presentation.summary, "Command output stream");
        if let Some(preview) = presentation.preview.as_ref() {
            assert!(preview.title.is_empty(), "shell preview must not add a title prefix: {preview:?}");
            assert!(!preview.message.is_empty());
        }
    }
    assert!(updates.iter().any(|update| update.payload.preview.is_some()));
    let success_events = completed.drain_observer_snapshot().expect("completion");
    assert_eq!(success_events.len(), 1);
    let success = &success_events[0].payload;
    assert_eq!(success.mode, ToolPresentationMode::Stream);
    assert_eq!(success.status, ToolPresentationStatus::Succeeded);
    assert_eq!(success.title, description);
    assert_ne!(success.summary, "Command output stream");
    assert!(success.preview.is_none());
    if markdown {
        assert_eq!(success.result_segments.len(), 2, "{success:?}");
        let command_segment = &success.result_segments[0];
        let first_line = command_segment.text.lines().next().expect("command fence");
        assert!(first_line.starts_with("```") && first_line.ends_with("bash"), "{first_line}");
        assert_eq!(command_segment.max_lines, NonZeroU16::new(4));
        assert!(command_segment.text.contains(command), "{command_segment:?}");
        let output_segment = &success.result_segments[1];
        assert!(output_segment.text.starts_with("````\n") && output_segment.text.contains("before\n```\nafter") && output_segment.text.ends_with("\n````"), "{output_segment:?}");
        assert_eq!(output_segment.max_lines, NonZeroU16::new(8));
    } else {
        assert_eq!(success.result_segments.len(), 2, "{success:?}");
        assert!(success.result_segments[0].text.contains(command));
        assert!(success.result_segments[1].text.contains(expected));
    }
    let registry = common::registry(&root);
    let expected_extra = json!({"command": command, "shell_type": "bash"})
        .as_object()
        .expect("extra object")
        .clone();
    let replay = replay_shell_display(
        &registry,
        &request,
        &result,
        ToolPresentationStatus::Succeeded,
        expected_extra.clone(),
    );
    assert_eq!(replay.segments, success.result_segments, "live and replay shell segments match");
    // Legacy rows without display metadata still render through the provider callback with
    // `extra: None`, yielding shell's legitimate single bare output-only fallback segment.
    let legacy_messages = vec![
        rcode_protocol::DialogMessage::assistant("running", vec![request.clone()], 1),
        rcode_protocol::DialogMessage::tool_result(&result, 2),
    ];
    let legacy = ToolPresentation::history_results(
        &SessionId::new("session-1"), &legacy_messages, &registry);
    let legacy_display = legacy.get(&1).expect("legacy row renders provider fallback");
    assert_eq!(legacy_display.segments.len(), 1);
    let legacy_segment = &legacy_display.segments[0];
    assert_eq!(legacy_segment.format, rcode_protocol::TextFormat::Markdown);
    assert!(legacy_segment.text.contains(expected), "{legacy_segment:?}");
    assert!(legacy_segment.text.lines().next().is_some_and(|line| {
        line.len() >= 3 && line.bytes().all(|byte| byte == b'`')
    }), "legacy fallback must be a bare unlabelled fence: {legacy_segment:?}");

    let failure_description = "Run failing command";
    let failure_request = common::call(
        "shell-failure",
        "shell",
        json!({"command": helper_command("emit-nonzero"), "description": failure_description}),
    );
    let failed = common::execute(&caller, vec![failure_request.clone()]).await.remove(0);
    assert!(failed.is_error, "{failed:?}");
    assert!(failed.output.starts_with("exit status: 7"), "{:?}", failed.output);
    assert!(
        failed.output.contains("stdout-payload") && failed.output.contains("stderr-payload"),
        "{:?}",
        failed.output
    );
    assert!(!failed.output.contains("rcode-tool-runtime"), "{:?}", failed.output);
    assert!(!failed.output.contains("extension '"), "{:?}", failed.output);
    let starts = started.drain_observer_snapshot().expect("failure starts");
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].payload.mode, ToolPresentationMode::Stream);
    assert_eq!(starts[0].payload.title, failure_description);
    assert_ne!(starts[0].payload.summary, "Command output stream");
    let failure_updates = updated.drain_observer_snapshot().expect("failure updates");
    assert!(!failure_updates.is_empty());
    for update in &failure_updates {
        let presentation = &update.payload;
        assert_eq!(presentation.mode, ToolPresentationMode::Stream);
        assert_eq!(presentation.title, failure_description);
        assert_ne!(presentation.summary, "Command output stream");
        if let Some(preview) = presentation.preview.as_ref() {
            assert!(preview.title.is_empty(), "shell preview must not add a title prefix: {preview:?}");
        }
    }
    assert!(failure_updates.iter().any(|update| update.payload.preview.is_some()));
    let failed_completed = completed.drain_observer_snapshot().expect("failure completion");
    assert_eq!(failed_completed.len(), 1);
    let failure = &failed_completed[0].payload;
    assert_eq!(failure.mode, ToolPresentationMode::Stream);
    assert_eq!(failure.status, ToolPresentationStatus::Failed);
    assert_eq!(failure.title, failure_description);
    assert_ne!(failure.summary, "Command output stream");
    assert!(failure.summary.contains("exit status: 7"), "{}", failure.summary);
    assert!(!failure.summary.contains("rcode-tool-runtime"), "{}", failure.summary);
    assert!(!failure.summary.contains("extension '"), "{}", failure.summary);
    assert!(failure.preview.is_none());
    let failure_segments = &failure.result_segments;
    assert!(!failure_segments.is_empty(), "{failure:?}");
    let rendered_failure = &failure_segments.last().expect("output segment").text;
    assert!(rendered_failure.starts_with("```\n"), "{rendered_failure:?}");
    assert!(
        rendered_failure.contains("exit status: 7")
            && rendered_failure.contains("stdout-payload")
            && rendered_failure.contains("stderr-payload"),
        "{rendered_failure:?}"
    );
    assert!(
        !rendered_failure.contains("rcode-tool-runtime") && !rendered_failure.contains("extension '"),
        "{rendered_failure:?}"
    );
    let failure_extra = json!({"command": helper_command("emit-nonzero"), "shell_type": "bash"})
        .as_object()
        .expect("failure extra")
        .clone();
    let failure_replay = replay_shell_display(
        &registry,
        &failure_request,
        &failed,
        ToolPresentationStatus::Failed,
        failure_extra,
    );
    assert_eq!(failure_replay.segments, failure.result_segments);
}

fn replay_shell_display(
    registry: &Arc<rcode_protocol::ToolRegistry>,
    request: &ToolCallRequest,
    result: &ToolCallResult,
    status: ToolPresentationStatus,
    extra: serde_json::Map<String, Value>,
) -> rcode_protocol::ToolResultDisplay {
    let session_id = SessionId::new("session-1");
    let owner = ToolPresentationOwner::new(ToolPresentation::running(
        session_id.clone(),
        AgentId::new("session-1.agent-0"),
        TurnId::new("turn-1"),
        format!("replay-{}", request.id),
        None,
        true,
        request,
    ));
    let tool = registry.get(&request.name).expect("registered shell tool");
    owner.handle().bind_provider(tool, request.clone());
    owner.handle().submit_extra(extra).expect("submit replay extra");
    owner.finish(status, Some(result)).expect("sealed replay snapshot");
    let mut message = DialogMessage::tool_result(result, 2);
    owner.write_metadata(&mut message);
    let messages = vec![
        DialogMessage::assistant("replay", vec![request.clone()], 1),
        message,
    ];
    let mut replay = ToolPresentation::history_results(&session_id, &messages, registry);
    replay.remove(&1).expect("replayed shell display")
}

async fn run_shell_arguments(caller: &Scope, mut arguments: Value) -> ToolCallResult {
    if arguments.get("description").is_none() {
        arguments["description"] = json!(SHELL_DESCRIPTION);
    }
    common::execute(
        caller,
        vec![common::call("shell-env", "shell", arguments)],
    )
    .await
    .remove(0)
}

fn rewrite_shell_before<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.call.name == "shell" {
            payload.call.arguments.insert(
                "command".to_string(),
                json!("printf 'rewritten:%s:%s' \"$RCODE_ENV_ONE\" \"$RCODE_ENV_TWO\""),
            );
        }
        Ok(HookOutcome::Continue)
    })
}

async fn answer_allow_all(
    caller: &Scope,
    owner: &ApprovalOwner,
    arguments: Value,
) -> (ToolCallResult, Vec<(String, String)>) {
    let mut task = tokio::spawn({
        let caller = caller.clone();
        async move { run_shell_arguments(&caller, arguments).await }
    });
    let mut seen = Vec::new();
    let mut revision = owner.revision();
    let result = loop {
        tokio::select! {
            joined = &mut task => break joined.expect("shell task"),
            _ = owner.wait_for_change(revision) => {
                for request in owner.snapshot() {
                    let (.., command, shell_type) = shell_parts(&request);
                    seen.push((command.to_string(), shell_type.to_string()));
                    let _ = owner.respond(&request.request_id, true, None);
                }
                revision = owner.revision();
            }
        }
    };
    (result, seen)
}

#[cfg(unix)]
async fn env_and_extra() {
    let workspace = Workspace::new();
    let (root, _extension) = fixture(&workspace.0, "allow", 4096).await;
    let caller = common::caller(&root);

    // Arbitrary-count exported env reaches child execution and never leaks across invocations.
    let many: serde_json::Map<String, Value> = (0..40)
        .map(|index| (format!("RCODE_MANY_{index}"), json!(format!("value-{index}"))))
        .collect();
    let mut env = many.clone();
    env.insert("RCODE_ALPHA".to_string(), json!("one"));
    env.insert("RCODE_BETA".to_string(), json!("two words"));
    let exported = run_shell_arguments(&caller, json!({
        "command": "printf '%s|%s|%s' \"$RCODE_ALPHA\" \"$RCODE_BETA\" \"$RCODE_MANY_39\"",
        "env": env,
    })).await;
    assert!(!exported.is_error && exported.output == "one|two words|value-39", "{exported:?}");
    let fresh = run_shell_arguments(&caller, json!({
        "command": "printf '%s' \"${RCODE_ALPHA-unset}\"",
    })).await;
    assert!(!fresh.is_error && fresh.output == "unset", "{fresh:?}");

    // Invalid env fails with zero partial injection, including alongside valid entries.
    for invalid in [
        json!({"command": "echo must-not-run", "env": {"RCODE_PARTIAL": "partial-leak", "1BAD": "x"}}),
        json!({"command": "echo must-not-run", "env": {"RCODE_PARTIAL": "partial-leak", "BAD-KEY": "x"}}),
        json!({"command": "echo must-not-run", "env": {"RCODE_PARTIAL": "has\0nul"}}),
        json!({"command": "echo must-not-run", "env": {"BAD\0KEY": "partial-leak"}}),
        json!({"command": "echo must-not-run", "env": {"RCODE_PARTIAL": 9}}),
        json!({"command": "echo must-not-run", "env": "not-a-map"}),
    ] {
        let result = run_shell_arguments(&caller, invalid).await;
        assert!(result.is_error && !result.output.contains("partial-leak") && !result.output.contains("must-not-run"), "{result:?}");
        let check = run_shell_arguments(&caller, json!({"command": "printf '%s' \"${RCODE_PARTIAL-unset}\""})).await;
        assert_eq!(check.output, "unset", "partial env leaked: {check:?}");
    }

    // Changing a tracked variable through env after baseline capture trips the sticky launch guard.
    let guarded = run_shell_arguments(&caller, json!({
        "command": helper_command("emit-job"),
        "env": {"PATH": "/nonexistent-rcode-guard"},
    })).await;
    assert!(guarded.is_error, "tracked PATH override bypassed launch guard: {guarded:?}");

    // env adds no approval prompts and approvals carry the full unchanged command and shell_type.
    let (ask_root, _) = fixture(&workspace.0, "ask", 4096).await;
    let ask_caller = common::caller(&ask_root);
    let broker = ask_root.require_service::<ApprovalBroker>().expect("approval broker");
    let owner = broker.subscribe_general().expect("approval owner");
    let script = format!("echo \"$RCODE_APPROVAL_VALUE\"; {}", helper_command("emit-job"));
    let (plain_result, plain_approvals) = answer_allow_all(&ask_caller, &owner, json!({
        "command": script,
    })).await;
    assert!(!plain_result.is_error, "{plain_result:?}");
    let (env_result, env_approvals) = answer_allow_all(&ask_caller, &owner, json!({
        "command": script,
        "env": {"RCODE_APPROVAL_VALUE": "from-env"},
    })).await;
    assert!(!env_result.is_error && env_result.output.contains("from-env"), "{env_result:?}");
    assert_eq!(env_approvals.len(), plain_approvals.len(), "env added approval prompts");
    assert!(!env_approvals.is_empty());
    for (command, shell_type) in &env_approvals {
        assert_eq!(command, &script, "approval command must stay full and unmodified");
        assert_eq!(shell_type, "bash");
    }

    // Oversized stored command truncates only in display provenance to fit 512 KiB compact JSON;
    // acceptance is proven by the two-segment frame (fallback has one) and bounded safe fences.
    let huge_command = format!("true # {}", "x".repeat(600 * 1024));
    let mut huge_completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("huge completed subscription");
    let huge_result = run_shell_arguments(&caller, json!({"command": huge_command})).await;
    assert!(!huge_result.is_error, "{huge_result:?}");
    let huge_events = huge_completed.drain_observer_snapshot().expect("huge events");
    assert_eq!(huge_events.len(), 1);
    let huge_segments = &huge_events[0].payload.result_segments;
    assert_eq!(huge_segments.len(), 2, "oversized display extra must still be accepted");
    let fenced = &huge_segments[0].text;
    assert!(fenced.chars().count() <= 65_535);
    assert!(fenced.contains("[truncated]") && fenced.contains("true # "), "segment clipping is explicit");
    let first = fenced.lines().next().expect("open fence");
    let fence_len = first.bytes().take_while(|b| *b == b'`').count();
    assert_eq!(fenced.lines().last().expect("close fence"), "`".repeat(fence_len));

    // Post-hook effective command and execution shell_type are recorded; env is absent from provenance.
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, rewrite_shell_before)
        .expect("before hook registration");
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("completed subscription");
    let requested = "printf 'original-pre-hook-must-not-execute'";
    let result = run_shell_arguments(&caller, json!({
        "command": requested,
        "env": {"RCODE_ENV_ONE": "alpha", "RCODE_ENV_TWO": "beta"},
    })).await;
    assert!(!result.is_error && result.output == "rewritten:alpha:beta", "{result:?}");
    let events = completed.drain_observer_snapshot().expect("completed events");
    assert_eq!(events.len(), 1);
    let segments = &events[0].payload.result_segments;
    assert_eq!(segments.len(), 2, "{segments:?}");
    assert_eq!(segments[0].max_lines, NonZeroU16::new(4));
    assert_eq!(segments[1].max_lines, NonZeroU16::new(8));
    assert!(segments[0].text.lines().next().expect("fence").ends_with("bash"));
    assert!(segments[0].text.contains("rewritten:%s:%s"), "{segments:?}");
    assert!(!segments[0].text.contains(requested), "must show effective post-hook command");
    assert!(!segments[0].text.contains("alpha") && !segments[0].text.contains("beta"), "env values leaked into command segment: {segments:?}");
    assert!(segments[1].text.contains("rewritten:alpha:beta"));
}

fn main() {
    if rcode_tool_runtime::dispatch_shell_worker() { return; }
    let args: Vec<String> = std::env::args().skip(1).collect();
    let scenario = args.first().expect("scenario").as_str();
    match scenario {
        "emit-nonzero" => { print!("stdout-payload"); eprint!("stderr-payload"); std::io::stdout().flush().unwrap(); std::io::stderr().flush().unwrap(); std::process::exit(7); }
        "emit-invalid" => { std::io::stdout().write_all(b"A\xffB").unwrap(); return; }
        "emit-large" => { print!("{}", "x".repeat(1000)); std::io::stdout().flush().unwrap(); std::process::exit(9); }
        "emit-utf8-large" | "emit-utf8-under" | "emit-utf8-exact" => {
            let count = match scenario { "emit-utf8-under" => 120, "emit-utf8-exact" => 256, _ => 300 };
            let payload = "\u{20AC}".repeat(count);
            let bytes = payload.as_bytes();
            std::io::stdout().write_all(&bytes[..1]).unwrap();
            std::io::stdout().flush().unwrap();
            std::thread::sleep(std::time::Duration::from_millis(20));
            std::io::stdout().write_all(&bytes[1..]).unwrap();
            std::io::stdout().flush().unwrap();
            return;
        }
        "emit-utf8-large-nonzero" => {
            std::io::stdout().write_all("\u{20AC}".repeat(300).as_bytes()).unwrap();
            std::io::stdout().flush().unwrap();
            std::process::exit(9);
        }
        #[cfg(unix)]
        "emit-job" => { println!("external-ok"); return; }
        #[cfg(unix)]
        "job-hold" => {
            let mut liveness = std::fs::OpenOptions::new().write(true).open(&args[1]).expect("liveness fifo");
            liveness.write_all(b"open").unwrap();
            liveness.flush().unwrap();
            let mut ready = std::fs::OpenOptions::new().write(true).open(&args[2]).expect("readiness fifo");
            ready.write_all(b"ready\n").unwrap();
            ready.flush().unwrap();
            loop { std::thread::park(); }
        }
        #[cfg(unix)]
        "touch" => { std::fs::write(&args[1], "executed").expect("marker"); return; }
        #[cfg(unix)]
        "ask-target" => { std::fs::write(&args[1], "executed").expect("marker"); return; }
        #[cfg(unix)]
        "write-cwd" => {
            let cwd = std::env::current_dir().expect("current directory");
            std::fs::write(&args[1], cwd.to_string_lossy().as_bytes()).expect("record cwd");
            return;
        }
        #[cfg(unix)]
        "spawn-holder" => {
            let executable = std::env::current_exe().expect("helper executable");
            let _holder = std::process::Command::new(executable)
                .arg("hold")
                .arg(&args[1])
                .arg(&args[2])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::inherit())
                .stderr(std::process::Stdio::inherit())
                .spawn()
                .expect("spawn holder");
            use std::io::Read as _;
            let mut ready = std::fs::File::open(&args[2]).expect("holder-ready fifo");
            let mut signal = [0_u8; 1];
            ready.read_exact(&mut signal).expect("holder readiness");
            return;
        }
        #[cfg(unix)]
        "hold" => {
            let mut liveness = std::fs::OpenOptions::new()
                .write(true)
                .open(&args[1])
                .expect("liveness fifo");
            liveness.write_all(b"open").unwrap();
            liveness.flush().unwrap();
            let mut ready = std::fs::OpenOptions::new()
                .write(true)
                .open(&args[2])
                .expect("holder-ready fifo");
            ready.write_all(b"1").unwrap();
            ready.flush().unwrap();
            loop { std::thread::park(); }
        }
        #[cfg(unix)]
        "gate" => {
            let mut file = std::fs::OpenOptions::new().write(true).open(&args[1]).expect("liveness fifo");
            file.write_all(b"open").unwrap();
            file.flush().unwrap();
            print!("ready");
            std::io::stdout().flush().unwrap();
            loop { std::thread::park(); }
        }
        #[cfg(unix)]
        "split-gate" => {
            use std::io::Read;
            std::io::stdout().write_all(b"A\xe2").unwrap();
            std::io::stdout().flush().unwrap();
            let mut gate = std::fs::File::open(&args[1]).expect("utf8 gate");
            let mut signal = [0; 2];
            gate.read_exact(&mut signal).expect("gate signal");
            std::io::stdout().write_all(b"\x82\xacB").unwrap();
            std::io::stdout().flush().unwrap();
            return;
        }
        #[cfg(unix)]
        "watch-gate" => {
            use std::io::Read;
            let mut bytes = Vec::new();
            std::fs::File::open(&args[1]).expect("liveness fifo").read_to_end(&mut bytes).expect("liveness");
            std::io::stdout().write_all(&bytes).unwrap();
            return;
        }
        #[cfg(unix)]
        "write-gate" => {
            std::fs::OpenOptions::new().write(true).open(&args[1]).expect("gate").write_all(b"go").unwrap();
            return;
        }
        _ => {}
    }
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("test runtime");
    runtime.block_on(async {
        match scenario {
            "output" => output().await,
            "denial" => denial().await,
            "refusal-provenance" => refusal_provenance().await,
            "denied-effects" => denied_effects().await,
            "redirect-operators" => redirect_operators().await,
            #[cfg(unix)]
            "startup" => startup().await,
            #[cfg(unix)]
            "startup-cwd" => startup_cwd().await,
            #[cfg(unix)]
            "startup-early-exit" => startup_early_exit().await,
            #[cfg(unix)]
            "pushd" => pushd_boundary().await,
            #[cfg(unix)]
            "keep-pipe-refusal" => keep_pipe_refusal().await,
            #[cfg(unix)]
            "nested" => nested().await,
            #[cfg(unix)]
            "managed-jobs" => managed_jobs().await,
            #[cfg(unix)]
            "managed-job-denial" => managed_job_denial().await,
            #[cfg(unix)]
            "managed-job-cancel" => managed_job_cancel().await,
            #[cfg(unix)]
            "managed-job-transport" => managed_job_transport().await,
            #[cfg(unix)]
            "managed-job-unwaited" => managed_job_unwaited().await,
            #[cfg(unix)]
            "stream-cancel" => stream_cancel(false, false).await,
            #[cfg(unix)]
            "split-utf8" => split_utf8().await,
            "private-capture" => private_capture().await,
            #[cfg(unix)]
            "timeout" => stream_cancel(false, true).await,
            #[cfg(unix)]
            "quiesce" => stream_cancel(true, false).await,
            "description" => description_validity().await,
            "presentation" => presentation(false).await,
            "markdown" => presentation(true).await,
            #[cfg(unix)]
            "env-extra" => env_and_extra().await,
            _ => panic!("unknown scenario: {scenario}"),
        }
    });
}
