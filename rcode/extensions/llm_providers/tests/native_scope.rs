//! Vault-backed automatic native identity tests (`LLM-API-02`, `LLM-ACC-07`, `VLT-API-01`).

mod common;

use common::{initialize_llm_providers, MapEnv};
use rcode_core::{ConfigDocument, Scope};
#[cfg(feature = "openai")]
use common::{MockServer, Reply};
#[cfg(any(feature = "openai", feature = "openai-compat"))]
use rcode_core::CoreResult;
#[cfg(feature = "openai")]
use rcode_core::Extension;
use rcode_llm_providers::LlmProvidersExtension;
use rcode_protocol::ProviderRegistry;
#[cfg(feature = "openai")]
use sha2::{Digest, Sha256};
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
use rcode_vault_contract::{Vault, VaultError, VaultFuture, VaultKey, VaultValue};
use std::sync::Arc;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
use std::sync::Mutex;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
use tokio::sync::oneshot;

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
#[derive(Default)]
struct VaultState {
    value: Option<Vec<u8>>,
    operations: usize,
    get_or_create_calls: usize,
    #[cfg(feature = "openai")]
    keys: Vec<(String, String)>,
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
struct TestVault {
    state: Mutex<VaultState>,
    fail: AtomicBool,
    next_load_gate: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
impl TestVault {
    fn new() -> Self {
        Self {
            state: Mutex::new(VaultState::default()),
            fail: AtomicBool::new(false),
            next_load_gate: Mutex::new(None),
        }
    }

    #[cfg(feature = "openai")]
    fn with_value(value: &[u8]) -> Self {
        Self {
            state: Mutex::new(VaultState {
                value: Some(value.to_vec()),
                ..VaultState::default()
            }),
            fail: AtomicBool::new(false),
            next_load_gate: Mutex::new(None),
        }
    }

    #[cfg(any(feature = "openai", feature = "openai-compat"))]
    fn failing() -> Self {
        Self {
            state: Mutex::new(VaultState::default()),
            fail: AtomicBool::new(true),
            next_load_gate: Mutex::new(None),
        }
    }

    #[cfg(feature = "openai")]
    fn set_failure(&self, fail: bool) {
        self.fail.store(fail, Ordering::SeqCst);
    }

    #[cfg(feature = "openai")]
    fn block_next_load(
        &self,
        entered: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    ) {
        *self
            .next_load_gate
            .lock()
            .expect("vault load gate") = Some((entered, release));
    }

    fn operations(&self) -> usize {
        self.state.lock().expect("vault state").operations
    }

    #[cfg(any(feature = "openai", feature = "openai-compat"))]
    fn get_or_create_calls(&self) -> usize {
        self.state
            .lock()
            .expect("vault state")
            .get_or_create_calls
    }

    #[cfg(feature = "openai")]
    fn keys(&self) -> Vec<(String, String)> {
        self.state.lock().expect("vault state").keys.clone()
    }

    #[cfg(feature = "openai")]
    fn stored_value(&self) -> Option<Vec<u8>> {
        self.state
            .lock()
            .expect("vault state")
            .value
            .as_ref()
            .cloned()
    }

    fn record(state: &mut VaultState, _key: &VaultKey) {
        state.operations += 1;
        #[cfg(feature = "openai")]
        state
            .keys
            .push((_key.namespace().to_string(), _key.name().to_string()));
    }
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
impl Vault for TestVault {
    fn get<'a>(&'a self, key: &'a VaultKey) -> VaultFuture<'a, Option<VaultValue>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("vault state");
            Self::record(&mut state, key);
            if self.fail.load(Ordering::SeqCst) {
                return Err(VaultError::Unavailable);
            }
            state
                .value
                .as_ref()
                .map(|value| VaultValue::new(value.clone()).map_err(|_| VaultError::Corrupt))
                .transpose()
        })
    }

    fn put<'a>(&'a self, key: &'a VaultKey, value: VaultValue) -> VaultFuture<'a, ()> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("vault state");
            Self::record(&mut state, key);
            if self.fail.load(Ordering::SeqCst) {
                return Err(VaultError::Unavailable);
            }
            state.value = Some(value.expose().to_vec());
            Ok(())
        })
    }

    fn delete<'a>(&'a self, key: &'a VaultKey) -> VaultFuture<'a, bool> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("vault state");
            Self::record(&mut state, key);
            if self.fail.load(Ordering::SeqCst) {
                return Err(VaultError::Unavailable);
            }
            Ok(state.value.take().is_some())
        })
    }

    fn get_or_create<'a>(
        &'a self,
        key: &'a VaultKey,
        candidate: VaultValue,
    ) -> VaultFuture<'a, VaultValue> {
        Box::pin(async move {
            {
                let mut state = self.state.lock().expect("vault state");
                Self::record(&mut state, key);
                state.get_or_create_calls += 1;
            }
            let gate = self
                .next_load_gate
                .lock()
                .expect("vault load gate")
                .take();
            if let Some((entered, release)) = gate {
                let _ = entered.send(());
                let _ = release.await;
            }
            if self.fail.load(Ordering::SeqCst) {
                return Err(VaultError::Unavailable);
            }
            let mut state = self.state.lock().expect("vault state");
            if let Some(value) = state.value.as_ref() {
                return VaultValue::new(value.clone()).map_err(|_| VaultError::Corrupt);
            }
            state.value = Some(candidate.expose().to_vec());
            Ok(candidate)
        })
    }
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
async fn empty_scope_with_vault(vault: Arc<TestVault>) -> Scope {
    let scope = Scope::new_root(ConfigDocument::new());
    let service: Arc<dyn Vault> = vault;
    scope
        .register_service::<dyn Vault>(service)
        .expect("register isolated test vault");
    let extension = LlmProvidersExtension::with_env(Arc::new(MapEnv::default()))
        .expect("construct provider extension");
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize empty provider configuration");
    scope
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
#[tokio::test]
async fn empty_provider_set_does_not_access_vault() {
    let vault = Arc::new(TestVault::new());
    let scope = empty_scope_with_vault(Arc::clone(&vault)).await;

    assert!(scope
        .service::<ProviderRegistry>()
        .expect("provider registry")
        .list()
        .is_empty());
    assert_eq!(vault.operations(), 0);
}

#[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
#[tokio::test]
async fn empty_provider_set_without_native_features_starts_cleanly() {
    let scope = Scope::new_root(ConfigDocument::new());
    let extension = LlmProvidersExtension::with_env(Arc::new(MapEnv::default()))
        .expect("construct provider extension");
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize empty provider configuration without provider features");

    assert!(scope
        .service::<ProviderRegistry>()
        .expect("provider registry")
        .list()
        .is_empty());
}

#[cfg(any(feature = "openai", feature = "openai-compat"))]
fn config(entries: &[(&str, rcode_llm_providers::ProviderEntryConfig)]) -> ConfigDocument {
    let mut providers = std::collections::HashMap::new();
    for (id, provider) in entries {
        providers.insert((*id).to_string(), provider.clone());
    }
    let mut document = ConfigDocument::new();
    document.insert(
        "llm_providers".to_string(),
        serde_json::to_value(rcode_llm_providers::LlmProvidersConfig { providers, ..Default::default() })
            .expect("serialize provider config"),
    );
    document
}

#[cfg(any(feature = "openai", feature = "openai-compat"))]
fn automatic_entry(kind: &str, endpoint: &str) -> rcode_llm_providers::ProviderEntryConfig {
    rcode_llm_providers::ProviderEntryConfig {
        kind: kind.to_string(),
        chat_protocol: None,
        thinking_source: None,
        native_context_scope: None,
        prompt_cache: None,
        auto_discover: None,
        models: Vec::new(),
        base_url: Some(endpoint.to_string()),
        api_key: None,
        api_key_env: Some("NATIVE_TEST_API_KEY".to_string()),
        default_timeout_ms: None,
        default_max_retries: None,
        extra_headers: std::collections::HashMap::new(),
        native_tool_append: false,
    }
}

#[cfg(any(feature = "openai", feature = "openai-compat"))]
async fn activated_scope(
    config: ConfigDocument,
    env: &[(&str, &str)],
    vault: Arc<TestVault>,
) -> CoreResult<Scope> {
    let scope = Scope::new_root(config);
    let service: Arc<dyn Vault> = vault;
    scope.register_service::<dyn Vault>(service)?;
    let extension = LlmProvidersExtension::with_env(Arc::new(MapEnv::new(env)))?;
    initialize_llm_providers(&extension, &scope).await?;
    Ok(scope)
}

#[cfg(feature = "openai")]
fn native_scope(scope: &Scope, provider_id: &str) -> String {
    scope
        .service::<ProviderRegistry>()
        .expect("provider registry")
        .get(provider_id)
        .expect("configured provider")
        .native_continuation()
        .expect("supported native continuation")
        .scope
}

#[cfg(feature = "openai")]
#[tokio::test]
async fn automatic_identity_is_stable_across_extensions_and_tracks_observed_inputs() {
    let vault = Arc::new(TestVault::new());
    let endpoint = "http://127.0.0.1:9000/v1";
    let mut baseline_entry = automatic_entry("openai", endpoint);
    baseline_entry
        .extra_headers
        .insert("x-route".to_string(), "tenant-one".to_string());

    let first = activated_scope(
        config(&[("native", baseline_entry.clone())]),
        &[("NATIVE_TEST_API_KEY", "credential-one")],
        Arc::clone(&vault),
    )
    .await
    .expect("activate first provider instance");
    let baseline = native_scope(&first, "native");
    let second = activated_scope(
        config(&[("native", baseline_entry.clone())]),
        &[("NATIVE_TEST_API_KEY", "credential-one")],
        Arc::clone(&vault),
    )
    .await
    .expect("activate second provider instance");
    assert_eq!(native_scope(&second, "native"), baseline);

    let mut changed_endpoint = baseline_entry.clone();
    changed_endpoint.base_url = Some("http://127.0.0.1:9001/v1".to_string());
    let endpoint_scope = activated_scope(
        config(&[("native", changed_endpoint)]),
        &[("NATIVE_TEST_API_KEY", "credential-one")],
        Arc::clone(&vault),
    )
    .await
    .expect("activate changed endpoint");
    assert_ne!(native_scope(&endpoint_scope, "native"), baseline);

    let credential_scope = activated_scope(
        config(&[("native", baseline_entry.clone())]),
        &[("NATIVE_TEST_API_KEY", "credential-two")],
        Arc::clone(&vault),
    )
    .await
    .expect("activate changed environment credential");
    assert_ne!(native_scope(&credential_scope, "native"), baseline);

    let mut changed_headers = baseline_entry.clone();
    changed_headers
        .extra_headers
        .insert("x-route".to_string(), "tenant-two".to_string());
    let header_scope = activated_scope(
        config(&[("native", changed_headers)]),
        &[("NATIVE_TEST_API_KEY", "credential-one")],
        Arc::clone(&vault),
    )
    .await
    .expect("activate changed routing headers");
    assert_ne!(native_scope(&header_scope, "native"), baseline);

    let multi_provider_scope = activated_scope(
        config(&[
            ("native-left", baseline_entry.clone()),
            ("native-right", baseline_entry.clone()),
        ]),
        &[("NATIVE_TEST_API_KEY", "credential-one")],
        Arc::clone(&vault),
    )
    .await
    .expect("activate multiple automatic providers in one extension");
    assert_ne!(
        native_scope(&multi_provider_scope, "native-left"),
        native_scope(&multi_provider_scope, "native-right")
    );
    assert_eq!(vault.get_or_create_calls(), 6);
    assert!(vault
        .keys()
        .iter()
        .all(|key| key == &("llm_providers".to_string(), "native_scope_v1".to_string())));
    let stored_key = vault.stored_value().expect("persisted installation key");
    assert_eq!(stored_key.len(), 32);
    let credential_hash = Sha256::digest(b"credential-one");
    let direct_hash = credential_hash
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_ne!(baseline, "credential-one");
    assert!(!baseline.contains("credential-one"));
    assert_ne!(baseline, direct_hash);
    assert_ne!(stored_key.as_slice(), b"credential-one");
    assert_ne!(stored_key.as_slice(), credential_hash.as_slice());
}

#[cfg(feature = "openai")]
#[tokio::test]
async fn explicit_native_scope_is_independent_of_vault_key() {
    let mut entry = automatic_entry("openai", "http://127.0.0.1:9000/v1");
    entry.native_context_scope = Some("operator-native-scope".to_string());
    let first_vault = Arc::new(TestVault::with_value(b"first installation key"));
    let second_vault = Arc::new(TestVault::with_value(b"second installation key"));

    let first = activated_scope(
        config(&[("native", entry.clone())]),
        &[("NATIVE_TEST_API_KEY", "credential-one")],
        Arc::clone(&first_vault),
    )
    .await
    .expect("activate explicit provider with first vault key");
    let second = activated_scope(
        config(&[("native", entry)]),
        &[("NATIVE_TEST_API_KEY", "credential-one")],
        Arc::clone(&second_vault),
    )
    .await
    .expect("activate explicit provider with second vault key");

    assert_eq!(native_scope(&first, "native"), "operator-native-scope");
    assert_eq!(native_scope(&second, "native"), "operator-native-scope");
    assert_eq!(first_vault.operations(), 0);
    assert_eq!(second_vault.operations(), 0);
}

#[cfg(feature = "openai")]
#[tokio::test]
async fn vault_failure_keeps_explicit_provider_enabled() {
    let vault = Arc::new(TestVault::failing());
    let mut explicit = automatic_entry("openai", "http://127.0.0.1:9000/v1");
    explicit.native_context_scope = Some("operator-scope".to_string());
    let scope = Scope::new_root(config(&[
        (
            "automatic",
            automatic_entry("openai", "http://127.0.0.1:9001/v1"),
        ),
        ("explicit", explicit),
    ]));
    let service: Arc<dyn Vault> = vault.clone();
    scope
        .register_service::<dyn Vault>(service)
        .expect("register failing isolated vault");
    let extension = LlmProvidersExtension::with_env(Arc::new(MapEnv::new(&[(
        "NATIVE_TEST_API_KEY",
        "credential-one",
    )])))
    .expect("construct provider extension");

    initialize_llm_providers(&extension, &scope)
        .await
        .expect("Vault failure leaves the safe configured subset active");
    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry");
    assert!(registry.get("automatic").is_none());
    assert_eq!(
        registry
            .get("explicit")
            .expect("explicitly scoped provider")
            .native_continuation()
            .expect("explicit native capability")
            .scope,
        "operator-scope"
    );
    assert_eq!(registry.list(), vec!["explicit".to_string()]);
    assert_eq!(vault.get_or_create_calls(), 1);
}

#[cfg(feature = "openai-compat")]
#[tokio::test]
async fn vault_failure_keeps_generic_chat_enabled() {
    let vault = Arc::new(TestVault::failing());
    let scope = Scope::new_root(config(&[
        (
            "automatic",
            automatic_entry("deepseek_responses", "http://127.0.0.1:9000/v1"),
        ),
        (
            "generic",
            automatic_entry("openai_compat", "http://127.0.0.1:9001/v1"),
        ),
    ]));
    let service: Arc<dyn Vault> = vault.clone();
    scope
        .register_service::<dyn Vault>(service)
        .expect("register failing isolated vault");
    let extension = LlmProvidersExtension::with_env(Arc::new(MapEnv::new(&[(
        "NATIVE_TEST_API_KEY",
        "credential-one",
    )])))
    .expect("construct provider extension");

    initialize_llm_providers(&extension, &scope)
        .await
        .expect("Vault failure leaves generic Chat Completions enabled");
    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry");
    assert!(registry.get("automatic").is_none());
    let generic = registry.get("generic").expect("generic Chat provider");
    assert!(generic.native_continuation().is_none());
    assert_eq!(registry.list(), vec!["generic".to_string()]);
    assert_eq!(vault.get_or_create_calls(), 1);
}

#[cfg(feature = "openai")]
#[tokio::test]
async fn empty_configuration_reload_loads_key_when_automatic_provider_is_added() {
    let vault = Arc::new(TestVault::new());
    let (scope, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let service: Arc<dyn Vault> = vault.clone();
    scope
        .register_service::<dyn Vault>(service)
        .expect("register isolated test vault");
    let extension = Arc::new(
        LlmProvidersExtension::with_env(Arc::new(MapEnv::new(&[(
            "NATIVE_TEST_API_KEY",
            "credential-one",
        )])))
        .expect("construct provider extension"),
    );
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize empty provider configuration");
    assert_eq!(vault.operations(), 0);

    let runner = Arc::clone(&extension);
    let run_scope = scope.clone();
    let handle = tokio::spawn(async move { runner.run(run_scope).await });
    tokio::task::yield_now().await;

    authority
        .propose_reload(
            &scope,
            config(&[(
                "native",
                automatic_entry("openai", "http://127.0.0.1:9000/v1"),
            )]),
        )
        .await
        .expect("add automatic provider through configuration reload");
    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry");
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while registry.get("native").is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "provider extension did not apply the committed reload"
        );
        tokio::task::yield_now().await;
    }
    assert_eq!(vault.get_or_create_calls(), 1);
    assert!(registry
        .get("native")
        .expect("reloaded provider")
        .native_continuation()
        .is_some());

    scope.cancel();
    handle
        .await
        .expect("join provider extension run task")
        .expect("provider run task exits cleanly");
    extension.shutdown(&scope).await.expect("shut down provider extension");
}

#[cfg(feature = "openai")]
#[tokio::test]
async fn unfiltered_refresh_recovers_pending_activation_with_empty_registry() {
    let server = MockServer::start(vec![Reply::json(serde_json::json!({
        "data": [{"id": "fixture-model"}],
    }))])
    .await;
    let vault = Arc::new(TestVault::failing());
    let mut automatic = automatic_entry("openai", &format!("{}/v1", server.base_url()));
    automatic.auto_discover = Some(false);
    let scope = Scope::new_root(config(&[("automatic", automatic)]));
    let service: Arc<dyn Vault> = vault.clone();
    scope
        .register_service::<dyn Vault>(service)
        .expect("register recoverable isolated vault");
    let extension = Arc::new(
        LlmProvidersExtension::with_env(Arc::new(MapEnv::new(&[(
            "NATIVE_TEST_API_KEY",
            "credential-one",
        )])))
        .expect("construct provider extension"),
    );
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("Vault failure is recoverable during startup");
    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry");
    assert!(registry.list().is_empty());
    assert_eq!(vault.get_or_create_calls(), 1);

    let runner = Arc::clone(&extension);
    let run_scope = scope.clone();
    let handle = tokio::spawn(async move { runner.run(run_scope).await });
    tokio::task::yield_now().await;
    assert_eq!(
        vault.get_or_create_calls(),
        1,
        "run startup must not reprompt for the same failed config version"
    );

    vault.set_failure(false);
    let snapshot = registry
        .refresh_model_catalog(&scope, None)
        .await
        .expect("unfiltered refresh retries pending activation");
    assert!(registry.get("automatic").is_some());
    assert_eq!(vault.get_or_create_calls(), 2);
    assert_eq!(server.request_count(), 1);
    assert!(snapshot
        .providers
        .iter()
        .any(|provider| provider.provider_id == "automatic"));

    scope.cancel();
    handle
        .await
        .expect("join provider extension run task")
        .expect("provider run task exits cleanly");
    extension.shutdown(&scope).await.expect("shut down provider extension");
}

#[cfg(feature = "openai")]
#[tokio::test]
async fn changed_configuration_supersedes_failed_automatic_activation() {
    let vault = Arc::new(TestVault::failing());
    let (scope, authority) = Scope::new_root_with_config_source(config(&[(
        "superseded",
        automatic_entry("openai", "http://127.0.0.1:9000/v1"),
    )]));
    let service: Arc<dyn Vault> = vault.clone();
    scope
        .register_service::<dyn Vault>(service)
        .expect("register failing isolated vault");
    let extension = Arc::new(
        LlmProvidersExtension::with_env(Arc::new(MapEnv::new(&[(
            "NATIVE_TEST_API_KEY",
            "credential-one",
        )])))
        .expect("construct provider extension"),
    );
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("failed automatic activation does not abort startup");
    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry");
    assert!(registry.get("superseded").is_none());
    assert_eq!(vault.get_or_create_calls(), 1);

    let mut current = automatic_entry("openai", "http://127.0.0.1:9001/v1");
    current.native_context_scope = Some("current-explicit-scope".to_string());
    authority
        .propose_reload(&scope, config(&[("current", current)]))
        .await
        .expect("commit changed provider configuration");
    let runner = Arc::clone(&extension);
    let run_scope = scope.clone();
    let handle = tokio::spawn(async move { runner.run(run_scope).await });
    tokio::task::yield_now().await;

    assert!(registry.get("superseded").is_none());
    assert_eq!(registry.list(), vec!["current".to_string()]);
    assert_eq!(vault.get_or_create_calls(), 1);

    scope.cancel();
    handle
        .await
        .expect("join provider extension run task")
        .expect("provider run task exits cleanly");
    extension.shutdown(&scope).await.expect("shut down provider extension");
}

#[cfg(feature = "openai")]
#[tokio::test]
async fn provider_is_withdrawn_before_blocked_vault_load_and_latest_config_wins() {
    let vault = Arc::new(TestVault::new());
    let mut old = automatic_entry("openai", "http://127.0.0.1:9000/v1");
    old.native_context_scope = Some("old-explicit-scope".to_string());
    let (scope, authority) = Scope::new_root_with_config_source(config(&[("old", old)]));
    let service: Arc<dyn Vault> = vault.clone();
    scope
        .register_service::<dyn Vault>(service)
        .expect("register isolated test vault");
    let extension = Arc::new(
        LlmProvidersExtension::with_env(Arc::new(MapEnv::new(&[(
            "NATIVE_TEST_API_KEY",
            "credential-one",
        )])))
        .expect("construct provider extension"),
    );
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize explicit provider");
    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry");
    assert!(registry.get("old").is_some());
    assert_eq!(vault.operations(), 0);

    let runner = Arc::clone(&extension);
    let run_scope = scope.clone();
    let handle = tokio::spawn(async move { runner.run(run_scope).await });
    tokio::task::yield_now().await;
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    vault.block_next_load(entered_tx, release_rx);
    let mut superseded = automatic_entry("openai", "http://127.0.0.1:9001/v1");
    superseded.auto_discover = Some(false);
    let mut safe = automatic_entry("openai", "http://127.0.0.1:9003/v1");
    safe.native_context_scope = Some("safe-explicit-scope".to_string());
    authority
        .propose_reload(
            &scope,
            config(&[("superseded", superseded), ("safe", safe)]),
        )
        .await
        .expect("add automatic and explicitly scoped providers");
    tokio::time::timeout(std::time::Duration::from_secs(5), entered_rx)
        .await
        .expect("Vault load began")
        .expect("signal blocked Vault load");

    assert!(registry.get("old").is_none());
    assert!(registry.get("superseded").is_none());
    assert!(registry.get("safe").is_some());
    assert_eq!(registry.list(), vec!["safe".to_string()]);

    let mut latest = automatic_entry("openai", "http://127.0.0.1:9002/v1");
    latest.native_context_scope = Some("latest-explicit-scope".to_string());
    authority
        .propose_reload(&scope, config(&[("latest", latest)]))
        .await
        .expect("commit newer configuration while Vault load is blocked");
    let withdrawal_deadline =
        tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while registry.get("safe").is_some() {
        assert!(
            tokio::time::Instant::now() < withdrawal_deadline,
            "newer configuration did not withdraw the safe provider while Vault was blocked"
        );
        tokio::task::yield_now().await;
    }
    release_tx.send(()).expect("release blocked Vault load");

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while registry.get("latest").is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "provider extension did not reconcile the latest configuration"
        );
        tokio::task::yield_now().await;
    }
    assert!(registry.get("safe").is_none());
    assert!(registry.get("old").is_none());
    assert!(registry.get("superseded").is_none());
    assert_eq!(registry.list(), vec!["latest".to_string()]);
    assert_eq!(vault.get_or_create_calls(), 1);

    scope.cancel();
    handle
        .await
        .expect("join provider extension run task")
        .expect("provider run task exits cleanly");
    extension.shutdown(&scope).await.expect("shut down provider extension");
}

#[cfg(feature = "openai-compat")]
#[tokio::test]
async fn generic_chat_does_not_access_vault_or_advertise_native_continuation() {
    let vault = Arc::new(TestVault::new());
    let mut entry = automatic_entry("openai_compat", "http://127.0.0.1:9000/v1");
    entry.chat_protocol = None;
    let scope = activated_scope(
        config(&[("generic", entry)]),
        &[],
        Arc::clone(&vault),
    )
    .await
    .expect("activate generic chat provider");
    let provider = scope
        .service::<ProviderRegistry>()
        .expect("provider registry")
        .get("generic")
        .expect("generic provider");

    assert!(provider.native_continuation().is_none());
    assert_eq!(vault.operations(), 0);
}
