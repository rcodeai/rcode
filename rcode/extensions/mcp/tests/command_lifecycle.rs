//! Lifecycle, quiesce phases, shutdown cleanup, and `/mcp` grammar/action integration checks
//! (`MCP-API-02`, `MCP-API-06`, `MCP-INV-01`).
//!
//! Isolated: `McpExtension::with_home(None)` never reads the real home directory (`CTR-INV-07`),
//! and no servers are configured so no transport or DataStore I/O occurs.

use rcode_core::{ConfigDocument, CoreError, Extension, QuiescePhase, Scope};
use rcode_mcp::McpExtension;
use rcode_protocol::{
    CommandContext, CommandKind, CommandOutput, CommandRegistry, OperationContext,
    OperationIdIssuer, VirtualFileRegistry,
};
use std::sync::Arc;
use std::time::Duration;

async fn run_command(scope: &Scope, line: &str) -> rcode_core::CoreResult<CommandOutput> {
    let registry = scope.require_service::<CommandRegistry>().unwrap();
    let prepared = registry.prepare(line)?;
    let operation = OperationContext::new(OperationIdIssuer::new().issue().unwrap());
    registry.execute(scope, Some(operation), &CommandContext::default(), prepared).await
}

#[tokio::test]
async fn lifecycle_quiesce_drain_and_shutdown() {
    let scope = Scope::new_root(ConfigDocument::new());
    let extension = Arc::new(McpExtension::with_home(None));
    extension.init(&scope).await.unwrap();
    scope.config_store().freeze_startup().unwrap();
    extension.post_init(&scope).await.unwrap();

    let run_extension = Arc::clone(&extension);
    let run_scope = scope.clone();
    let run_handle = tokio::spawn(async move { run_extension.run(run_scope).await });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    // StopIngress fences new /mcp enable writes and unpublishes; VFS stays registered.
    extension.quiesce(&scope, QuiescePhase::StopIngress).await.unwrap();
    let refused = run_command(&scope, "/mcp enable srv").await.expect("receipt");
    assert!(refused.is_error);
    assert!(refused.content.contains("not confirmed"));
    let vfs = scope.require_service::<VirtualFileRegistry>().unwrap();
    assert!(vfs.prefixes().iter().any(|prefix| prefix.as_str() == "mcp"));

    // DrainProducers returns promptly with no live servers and completes the run loop.
    extension.quiesce(&scope, QuiescePhase::DrainProducers).await.unwrap();
    let joined = tokio::time::timeout(Duration::from_secs(5), run_handle)
        .await
        .expect("run returns after drain")
        .expect("run task join");
    assert!(joined.is_ok());

    // DrainObservers seals observer/command admission.
    extension.quiesce(&scope, QuiescePhase::DrainObservers).await.unwrap();
    let sealed = run_command(&scope, "/mcp disable srv").await;
    assert!(matches!(sealed, Err(CoreError::Cancelled)));

    // Shutdown unregisters the "mcp" VFS provider and is idempotent.
    extension.shutdown(&scope).await.unwrap();
    let vfs = scope.require_service::<VirtualFileRegistry>().unwrap();
    assert!(!vfs.prefixes().iter().any(|prefix| prefix.as_str() == "mcp"));
    extension.shutdown(&scope).await.unwrap();
}

#[tokio::test]
async fn command_grammar_is_strict_and_classifies_as_action() {
    let scope = Scope::new_root(ConfigDocument::new());
    let extension = McpExtension::with_home(None);
    extension.init(&scope).await.unwrap();
    scope.config_store().freeze_startup().unwrap();
    extension.post_init(&scope).await.unwrap();

    let registry = scope.require_service::<CommandRegistry>().unwrap();
    let prepared = registry.prepare("/mcp enable my_srv").expect("valid enable parse");
    assert_eq!(prepared.kind(), CommandKind::Action);
    let prepared = registry.prepare("/mcp disable my_srv-1").expect("valid disable parse");
    assert_eq!(prepared.kind(), CommandKind::Action);

    for invalid in [
        "/mcp",
        "/mcp enable",
        "/mcp toggle my_srv",
        "/mcp enable my_srv extra",
        "/mcp enable a b",
    ] {
        assert!(registry.parse(invalid).is_err(), "expected parse rejection for {invalid}");
    }

    // Unknown server id parses but executes as an explicit error receipt with no DataStore write.
    let output = run_command(&scope, "/mcp enable missing_srv")
        .await
        .expect("unknown id receipt");
    assert!(output.is_error);
    assert!(output.content.contains("not confirmed"));

    // W08: a ws- project id without a live session selector fails cleanly and interpolates only <id>.
    let project = run_command(&scope, "/mcp enable ws-missing_srv")
        .await
        .expect("project id without session receipt");
    assert!(project.is_error);
    assert!(project.content.contains("ws-missing_srv"));
}
