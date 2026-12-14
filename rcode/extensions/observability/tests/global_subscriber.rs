//! `OBS-ACC-03`: initializing with a pre-installed process-wide tracing subscriber must never
//! panic. This integration test is its own process (one test target), so the deliberate global
//! subscriber installation cannot leak into the crate's isolated unit tests (`CTR-INV-07`).

use rcode_core::{
    ConfigDocument, ConfigValidationPayload, HookOutcome, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::MetricsReader;

#[tokio::test]
async fn post_init_succeeds_when_a_global_subscriber_is_already_installed() {
    tracing::subscriber::set_global_default(tracing_subscriber::Registry::default())
        .expect("install sentinel global subscriber");

    let extension = rcode_observability::create_extension().expect("extension factory");
    let scope = Scope::new_root(ConfigDocument::new());

    extension.init(&scope).await.expect("init");
    assert!(
        scope.service::<dyn MetricsReader>().is_some(),
        "metrics service must be registered during init"
    );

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
    extension
        .post_init(&scope)
        .await
        .expect("post_init must tolerate a pre-installed global subscriber");

    extension.shutdown(&scope).await.expect("shutdown");
}
