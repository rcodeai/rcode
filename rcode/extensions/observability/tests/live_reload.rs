//! `OBS-ACC-02`/`OBS-ACC-04`: an installed subscriber hot-reloads its `EnvFilter` through the
//! `config.reloaded` observer and keeps writing only to the configured file.
//!
//! This integration test owns its process (one test target), so installing the extension's global
//! subscriber cannot interfere with the isolated unit tests (`CTR-INV-07`).

use rcode_core::{
    ConfigDocument, ConfigReloadStatus, ConfigValidationPayload, HookOutcome, Scope,
    HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::MetricsReader;
use serde_json::json;
use std::time::Duration;

async fn wait_until(mut condition: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if condition() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition was not observed within the bounded yield budget");
}

#[tokio::test]
async fn reloading_log_filter_changes_live_output_and_never_touches_stdout() {
    let dir = tempfile::tempdir().expect("tempdir");
    let log_path = dir.path().join("observability.log");
    let log_file = log_path.to_string_lossy().to_string();

    let mut document = ConfigDocument::new();
    document.insert(
        "observability".to_string(),
        json!({
            "log_filter": "info",
            "format": "compact",
            "log_file": log_file,
            "track_token_usage": true,
            "track_tool_latency": true,
            "track_subagent_tree": true,
        }),
    );

    let (scope, authority) = Scope::new_root_with_config_source(document);
    let extension = rcode_observability::create_extension().expect("extension factory");
    extension.init(&scope).await.expect("init");
    assert!(!log_path.exists(), "init must not create the configured sink");

    let current = scope.config();
    let mut payload = ConfigValidationPayload {
        current: current.clone(),
        candidate: current,
        changed_sections: Vec::new(),
        rejection_reason: None,
    };
    let outcome = scope
        .hooks()
        .trigger(&HOOK_CONFIG_VALIDATE, &scope, &mut payload)
        .await
        .expect("startup validation");
    assert!(matches!(outcome, HookOutcome::Continue));
    scope.config_store().freeze_startup().expect("freeze startup");
    extension.post_init(&scope).await.expect("post_init");
    assert!(log_path.exists(), "post_init must create the validated sink");
    let reader = scope
        .require_service::<dyn MetricsReader>()
        .expect("metrics service");

    let run = {
        let extension = std::sync::Arc::clone(&extension);
        let scope = scope.clone();
        tokio::spawn(async move { extension.run(scope).await })
    };

    tracing::info!("before-reload-marker");

    let mut candidate = scope.config().document().clone();
    candidate.insert(
        "observability".to_string(),
        json!({
            "log_filter": "error",
            "format": "compact",
            "log_file": log_path.to_string_lossy(),
        }),
    );
    let outcome = authority
        .propose_reload(&scope, candidate)
        .await
        .expect("valid filter reload commits");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());

    wait_until(|| reader.global_snapshot().config_reloads_succeeded == 1).await;

    tracing::info!("after-reload-hidden-marker");
    tracing::error!("after-reload-error-marker");

    scope.request_forced_shutdown();
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("run must stop after cancellation")
        .expect("run task")
        .expect("run result");
    extension.shutdown(&scope).await.expect("shutdown");

    let contents = std::fs::read_to_string(&log_path).expect("read log file");
    assert!(
        contents.contains("before-reload-marker"),
        "log contents: {contents}"
    );
    assert!(
        !contents.contains("after-reload-hidden-marker"),
        "info lines must be filtered after reload: {contents}"
    );
    assert!(
        contents.contains("after-reload-error-marker"),
        "error lines must remain visible after reload: {contents}"
    );
}
