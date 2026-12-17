//! Provider registry ownership and hot-reload tests (`LLM-API-01`, `LLM-ACC-04`).

#![cfg(all(feature = "openai", feature = "anthropic"))]

mod common;

use common::{initialize_llm_providers, validate_startup, MapEnv, TestProviderPlugins};
use rcode_config_contract::{
    BindingRegistry, PersistenceSensitivity, PresentationBatch,
    PresentationEvidence, PresentationInput, PresentationRequest, PresentationView,
};
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, ConfigDocument, ConfigPath, ConfigReloadOutcome,
    ConfigReloadStatus, CoreError, CoreResult, Engine, EngineBuilder, Extension,
    InMemoryCheckpointBackend, Scope,
};
use rcode_llm_providers::{
    create_extension, LlmProvidersConfig, LlmProvidersExtension, PromptCacheConfig,
    ProviderEntryConfig,
    ThinkingSource,
};
use rcode_protocol::{
    LlmEventStream, LlmProvider, LlmRequest, LlmResponse, ProviderRegistry,
};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

struct MockProvider {
    id: String,
}

impl MockProvider {
    fn new(id: &str) -> Self {
        Self { id: id.to_string() }
    }
}

#[async_trait::async_trait]
impl LlmProvider for MockProvider {
    fn id(&self) -> &str {
        &self.id
    }

    async fn complete(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::External {
            extension: "rcode-llm-providers-tests".to_string(),
            message: "mock provider is registry-only".to_string(),
        })
    }

    async fn stream(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::External {
            extension: "rcode-llm-providers-tests".to_string(),
            message: "mock provider is registry-only".to_string(),
        })
    }
}

fn entry(kind: &str, base_url: &str) -> ProviderEntryConfig {
    ProviderEntryConfig {
        kind: kind.to_string(),
        chat_protocol: None,
        thinking_source: None,
        native_context_scope: None,
        prompt_cache: None,
        auto_discover: None,
        models: Vec::new(),
        base_url: Some(base_url.to_string()),
        api_key_env: Some("MOCK_CONFIG_KEY".to_string()),
        api_key: None,
        default_timeout_ms: None,
        default_max_retries: None,
        extra_headers: HashMap::new(),
    }
}

fn config(entries: &[(&str, ProviderEntryConfig)]) -> ConfigDocument {
    let mut providers = HashMap::new();
    for (id, provider) in entries {
        providers.insert((*id).to_string(), provider.clone());
    }
    let section = LlmProvidersConfig { providers };
    let mut document = ConfigDocument::new();
    document.insert(
        "llm_providers".to_string(),
        serde_json::to_value(&section).expect("serialize provider config"),
    );
    document
}

fn environment() -> Arc<MapEnv> {
    Arc::new(MapEnv::new(&[("MOCK_CONFIG_KEY", "unused-shape-only")]))
}

fn build_test_engine(
    config: ConfigDocument,
    extensions: Vec<Arc<dyn Extension>>,
    backend: &Arc<InMemoryCheckpointBackend>,
) -> Engine {
    let mut builder = EngineBuilder::new()
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_initial_config(config);
    for extension in extensions {
        builder = builder
            .register_arc(extension)
            .expect("register test extension");
    }
    let engine = builder.build().expect("build isolated engine");
    let backend_service: Arc<dyn CheckpointBackend> = backend.clone();
    engine
        .root_scope()
        .register_service::<dyn CheckpointBackend>(backend_service)
        .expect("register in-memory checkpoint backend");
    engine
}

#[tokio::test]
async fn factory_exposes_extension_identity_and_ordering() {
    let extension = create_extension().expect("create extension");
    assert_eq!(extension.name(), "llm_providers");
    assert!(extension.depends_on().is_empty());
    assert_eq!(extension.after(), &["config_loader"][..]);
}

#[tokio::test]
async fn init_preserves_third_party_providers_and_reload_upserts_and_removes() {
    let extension = Arc::new(LlmProvidersExtension::with_env(environment()).expect("extension"));
    let custom: Arc<dyn LlmProvider> = Arc::new(MockProvider::new("custom"));
    let late: Arc<dyn LlmProvider> = Arc::new(MockProvider::new("late"));
    let plugins = TestProviderPlugins::new(vec![
        (Arc::clone(&custom), true),
        (Arc::clone(&late), false),
    ]);
    let scope = Scope::new_root(config(&[
        ("alpha", entry("openai", "http://127.0.0.1:9/v1")),
        ("beta", entry("anthropic", "http://127.0.0.1:9/v1")),
    ]));
    plugins.init(&scope).await.expect("declare plugin providers");
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize configured providers");
    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry service");
    assert_eq!(
        registry.list(),
        vec!["alpha".to_string(), "beta".to_string(), "custom".to_string()]
    );
    let alpha_before = registry.get("alpha").expect("alpha provider");
    let beta_before = registry.get("beta").expect("beta provider");
    assert_eq!(alpha_before.id(), "alpha");
    assert_eq!(beta_before.id(), "beta");
    assert!(Arc::ptr_eq(&registry.get("custom").expect("custom"), &custom));

    let runner = Arc::clone(&extension);
    let run_scope = scope.clone();
    let handle = tokio::spawn(async move { runner.run(run_scope).await });
    tokio::task::yield_now().await;

    plugins.enable("late").expect("enable declared late plugin");


    #[cfg(feature = "openai-compat")]
    let gamma = entry("openai_compat", "http://127.0.0.1:9/v1");
    #[cfg(not(feature = "openai-compat"))]
    let gamma = entry("openai", "http://127.0.0.1:9/v1");

    let candidate = config(&[
        ("alpha", entry("openai", "http://127.0.0.1:9/v1/changed")),
        ("gamma", gamma),
    ]);
    // The spawned run loop registers its subscription before waiting for events; a
    // cooperative yield lets it reach that subscription point before we publish.
    tokio::task::yield_now().await;
    let outcome: ConfigReloadOutcome = scope
        .config_store()
        .propose_reload(&scope, candidate)
        .await
        .expect("valid reload commits");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !(registry.get("beta").is_none() && registry.get("gamma").is_some()) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "extension did not consume a committed config reload in time"
        );
        tokio::task::yield_now().await;
    }

    let alpha_after = registry.get("alpha").expect("updated alpha");
    assert!(
        !Arc::ptr_eq(&alpha_after, &alpha_before),
        "updated entries are replaced via upsert"
    );
    assert!(registry.get("beta").is_none(), "removed entries are unregistered");
    assert_eq!(registry.get("gamma").expect("gamma").id(), "gamma");
    assert!(
        Arc::ptr_eq(&registry.get("custom").expect("custom"), &custom),
        "third-party providers are never replaced"
    );
    assert!(
        Arc::ptr_eq(&registry.get("late").expect("late"), &late),
        "third-party providers registered after init are untouched"
    );

    let alpha_before_bad_reload = registry.get("alpha").expect("alpha provider");
    let bad = config(&[(
        "alpha",
        ProviderEntryConfig {
            kind: "openai".to_string(),
            chat_protocol: None,
            thinking_source: None,
            native_context_scope: None,
            prompt_cache: None,
            auto_discover: None,
            models: Vec::new(),
            base_url: Some("not a url".to_string()),
            api_key_env: Some("MOCK_CONFIG_KEY".to_string()),
            api_key: None,
            default_timeout_ms: None,
            default_max_retries: None,
            extra_headers: HashMap::new(),
        },
    )]);
    let error = scope
        .config_store()
        .propose_reload(&scope, bad)
        .await
        .expect_err("malformed base URL must be rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => assert!(reason.contains("base_url")),
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert!(
        Arc::ptr_eq(
            &registry.get("alpha").expect("alpha provider"),
            &alpha_before_bad_reload
        ),
        "rejected reloads leave the active provider set untouched"
    );
    assert!(registry.get("gamma").is_some());

    scope.cancel();
    handle
        .await
        .expect("join extension run task")
        .expect("run exits cleanly on root cancellation");

    extension.shutdown(&scope).await.expect("shutdown extension");
    assert!(registry.get("alpha").is_none());
    assert!(registry.get("gamma").is_none());
    assert!(Arc::ptr_eq(&registry.get("custom").expect("custom"), &custom));
    assert!(Arc::ptr_eq(&registry.get("late").expect("late"), &late));
    assert_eq!(
        registry.list(),
        vec!["custom".to_string(), "late".to_string()]
    );
}

#[tokio::test]
async fn disabled_plugin_reservation_rejects_configured_provider_hot_reload() {
    let extension = LlmProvidersExtension::with_env(environment()).expect("extension");
    let disabled: Arc<dyn LlmProvider> = Arc::new(MockProvider::new("disabled-owner"));
    let plugins = TestProviderPlugins::new(vec![(disabled, false)]);
    let scope = Scope::new_root(config(&[]));
    plugins.init(&scope).await.expect("declare disabled plugin owner");
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize configured provider owner");

    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry service");
    assert!(registry.get("disabled-owner").is_none());
    let candidate = config(&[(
        "disabled-owner",
        entry("openai", "http://127.0.0.1:9/v1"),
    )]);
    let error = scope
        .config_store()
        .propose_reload(&scope, candidate)
        .await
        .expect_err("disabled plugin IDs remain reserved during hot reload");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert!(reason.contains("reserved plugin ID"));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert!(registry.get("disabled-owner").is_none());
    assert!(registry.list().is_empty());
}

#[tokio::test]
async fn reload_validation_handles_unrelated_pending_paths() {
    let extension =
        Arc::new(LlmProvidersExtension::with_env(environment()).expect("extension"));
    let mut initial = config(&[("alpha", entry("openai", "http://127.0.0.1:9/v1"))]);
    initial.insert("unrelated".to_string(), json!({"mode": "a"}));
    let scope = Scope::new_root(initial);
    extension.init(&scope).await.expect("initialize extension");
    validate_startup(&scope)
        .await
        .expect("validate startup configuration");
    let pending_path = ConfigPath::new(["unrelated", "mode"]).expect("valid pending path");
    scope
        .config_store()
        .declare_restart_required(pending_path.clone())
        .expect("declare restart-required path");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup configuration");

    extension.post_init(&scope).await.expect("activate providers");
    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry service");

    let runner = Arc::clone(&extension);
    let run_scope = scope.clone();
    let handle = tokio::spawn(async move { runner.run(run_scope).await });
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    let alpha_before = registry.get("alpha").expect("alpha provider");
    let mut candidate =
        config(&[("alpha", entry("openai", "http://127.0.0.1:9/v1/changed"))]);
    candidate.insert("unrelated".to_string(), json!({"mode": "b"}));
    // The restart-required path is outside `llm_providers`, so core validates both the desired
    // and the reverted effective snapshot; the provider hook must accept both.
    let outcome: ConfigReloadOutcome = scope
        .config_store()
        .propose_reload(&scope, candidate)
        .await
        .expect("dual validation accepts a valid provider section");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert_eq!(outcome.pending_paths, vec![pending_path.clone()]);
    assert_eq!(
        scope.config().raw_section("unrelated"),
        Some(&json!({"mode": "a"})),
        "the pending unrelated field is not applied"
    );

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while registry
        .get("alpha")
        .map_or(true, |provider| Arc::ptr_eq(&provider, &alpha_before))
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "extension did not refresh the provider after a partial reload"
        );
        tokio::task::yield_now().await;
    }
    let alpha_after_valid = registry.get("alpha").expect("refreshed alpha");

    let mut invalid = config(&[("alpha", entry("openai", "not a url"))]);
    invalid.insert("unrelated".to_string(), json!({"mode": "b"}));
    let error = scope
        .config_store()
        .propose_reload(&scope, invalid)
        .await
        .expect_err("invalid provider section is rejected during pending reload");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert!(reason.contains("base_url"), "unexpected rejection: {reason}");
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert!(
        Arc::ptr_eq(
            &registry.get("alpha").expect("alpha after rejected reload"),
            &alpha_after_valid
        ),
        "rejected reload leaves the provider registry untouched"
    );

    scope.cancel();
    handle
        .await
        .expect("join extension run task")
        .expect("run exits cleanly on root cancellation");
    extension.shutdown(&scope).await.expect("shutdown extension");
}

#[tokio::test]
async fn startup_validation_rejects_invalid_configuration_before_activation() {
    let extension = LlmProvidersExtension::with_env(environment()).expect("extension");
    let scope = Scope::new_root(config(&[(
        "broken",
        ProviderEntryConfig {
            kind: "openai".to_string(),
            chat_protocol: None,
            thinking_source: None,
            native_context_scope: None,
            prompt_cache: None,
            auto_discover: None,
            models: Vec::new(),
            base_url: Some("not a url".to_string()),
            api_key_env: None,
            api_key: None,
            default_timeout_ms: None,
            default_max_retries: None,
            extra_headers: HashMap::new(),
        },
    )]));

    extension.init(&scope).await.expect("register validation hook");
    let error = validate_startup(&scope)
        .await
        .expect_err("invalid startup config fails validation before activation");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert!(reason.contains("base_url"));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert!(
        scope
            .service::<ProviderRegistry>()
            .expect("provider registry")
            .list()
            .is_empty(),
        "failed startup validation registers no providers"
    );
}

#[tokio::test]
async fn config_validate_rejects_unsupported_kinds_and_bad_timeouts() {
    let extension = LlmProvidersExtension::with_env(environment()).expect("extension");
    let scope = Scope::new_root(config(&[]));
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize extension");

    let bad_kind = config(&[(
        "mystery",
        ProviderEntryConfig {
            kind: "mystery".to_string(),
            chat_protocol: None,
            thinking_source: None,
            native_context_scope: None,
            prompt_cache: None,
            auto_discover: None,
            models: Vec::new(),
            base_url: Some("http://127.0.0.1:9/v1".to_string()),
            api_key_env: None,
            api_key: None,
            default_timeout_ms: None,
            default_max_retries: None,
            extra_headers: HashMap::new(),
        },
    )]);
    let error = scope
        .config_store()
        .propose_reload(&scope, bad_kind)
        .await
        .expect_err("unsupported kind is rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert!(reason.contains("unsupported kind"));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }

    let bad_timeout = config(&[(
        "openai",
        ProviderEntryConfig {
            kind: "openai".to_string(),
            chat_protocol: None,
            thinking_source: None,
            native_context_scope: None,
            prompt_cache: None,
            auto_discover: None,
            models: Vec::new(),
            base_url: Some("http://127.0.0.1:9/v1".to_string()),
            api_key: None,
            api_key_env: None,
            default_timeout_ms: Some(0),
            default_max_retries: None,
            extra_headers: HashMap::new(),
        },
    )]);
    let error = scope
        .config_store()
        .propose_reload(&scope, bad_timeout)
        .await
        .expect_err("zero timeout is rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert!(reason.contains("default_timeout_ms"));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }

    for api_key in ["", " \t\n"] {
        let bad_api_key = config(&[(
            "openai",
            ProviderEntryConfig {
                api_key: Some(api_key.to_string()),
                ..entry("openai", "http://127.0.0.1:9/v1")
            },
        )]);
        let error = scope
            .config_store()
            .propose_reload(&scope, bad_api_key)
            .await
            .expect_err("empty API keys are rejected");
        match error {
            CoreError::ConfigReloadRejected { reason } => {
                assert!(reason.contains("provider 'openai': api_key must not be empty"));
            }
            other => panic!("expected ConfigReloadRejected, got {other:?}"),
        }
    }

    let wrong_chat_kind = config(&[(
        "openai",
        ProviderEntryConfig {
            chat_protocol: Some("generic".to_string()),
            ..entry("openai", "http://127.0.0.1:9/v1")
        },
    )]);
    let error = scope
        .config_store()
        .propose_reload(&scope, wrong_chat_kind)
        .await
        .expect_err("chat_protocol is restricted to openai_compat");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert!(reason.contains("chat_protocol is only valid for kind"));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }

    let empty_scope = config(&[(
        "openai",
        ProviderEntryConfig {
            native_context_scope: Some("   ".to_string()),
            ..entry("openai", "http://127.0.0.1:9/v1")
        },
    )]);
    let error = scope
        .config_store()
        .propose_reload(&scope, empty_scope)
        .await
        .expect_err("an empty native_context_scope is rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert!(reason.contains("native_context_scope must not be empty"));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    let empty_prompt_cache_scope = config(&[(
        "openai",
        ProviderEntryConfig {
            prompt_cache: Some(PromptCacheConfig {
                scope: " \t ".to_string(),
                explicit_writes: true,
            }),
            ..entry("openai", "http://127.0.0.1:9/v1")
        },
    )]);
    let error = scope
        .config_store()
        .propose_reload(&scope, empty_prompt_cache_scope)
        .await
        .expect_err("an empty prompt-cache scope is rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert!(reason.contains("prompt_cache.scope must not be empty"));
            assert!(!reason.contains(" \t "));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }


    #[cfg(feature = "openai-compat")]
    {
        let missing_base_url = config(&[(
            "local",
            ProviderEntryConfig {
                kind: "openai_compat".to_string(),
                chat_protocol: None,
                thinking_source: None,
                native_context_scope: None,
                prompt_cache: None,
                auto_discover: None,
                models: Vec::new(),
                base_url: None,
                api_key_env: None,
                api_key: None,
                default_timeout_ms: None,
                default_max_retries: None,
                extra_headers: HashMap::new(),
            },
        )]);
        let error = scope
            .config_store()
            .propose_reload(&scope, missing_base_url)
            .await
            .expect_err("openai_compat without base_url is rejected");
        match error {
            CoreError::ConfigReloadRejected { reason } => {
                assert!(reason.contains("requires an explicit base_url"));
            }
            other => panic!("expected ConfigReloadRejected, got {other:?}"),
        }

        for chat_protocol in ["generic", "deepseek", "kimi"] {
            let valid_chat_protocol = config(&[(
                "local",
                ProviderEntryConfig {
                    chat_protocol: Some(chat_protocol.to_string()),
                    ..entry("openai_compat", "http://127.0.0.1:9/v1")
                },
            )]);
            let outcome = scope
                .config_store()
                .propose_reload(&scope, valid_chat_protocol)
                .await
                .expect("supported openai_compat chat_protocol is accepted");
            assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        }

        let invalid_chat_protocol = config(&[(
            "local",
            ProviderEntryConfig {
                chat_protocol: Some("unknown".to_string()),
                ..entry("openai_compat", "http://127.0.0.1:9/v1")
            },
        )]);
        let error = scope
            .config_store()
            .propose_reload(&scope, invalid_chat_protocol)
            .await
            .expect_err("unsupported chat_protocol is rejected");
        match error {
            CoreError::ConfigReloadRejected { reason } => {
                assert!(reason.contains("unsupported chat_protocol"));
            }
            other => panic!("expected ConfigReloadRejected, got {other:?}"),
        }

        let deepseek_responses = config(&[(
            "deepseek",
            ProviderEntryConfig {
                kind: "deepseek_responses".to_string(),
                base_url: None,
                api_key_env: None,
                ..entry("deepseek_responses", "http://127.0.0.1:9/v1")
            },
        )]);
        scope
            .config_store()
            .propose_reload(&scope, deepseek_responses)
            .await
            .expect("deepseek_responses is a supported openai-compat kind");
    }
}
#[tokio::test]
async fn reload_rejects_positional_prompt_cache_without_replacing_provider() {
    let extension = LlmProvidersExtension::with_env(environment()).expect("extension");
    let scope = Scope::new_root(config(&[(
        "openai",
        entry("openai", "https://api.openai.com/v1"),
    )]));
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize extension");

    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry");
    let original = registry.get("openai").expect("configured provider");
    let mut malformed = ConfigDocument::new();
    malformed.insert(
        "llm_providers".to_string(),
        json!({
            "providers": {
                "openai": {
                    "kind": "openai",
                    "base_url": "https://api.openai.com/v1",
                    "prompt_cache": ["account-route", true]
                }
            }
        }),
    );

    let error = scope
        .config_store()
        .propose_reload(&scope, malformed)
        .await
        .expect_err("positional prompt-cache config must be rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    let current = registry
        .get("openai")
        .expect("invalid reload keeps the current provider");
    assert!(Arc::ptr_eq(&current, &original));
}

#[tokio::test]
async fn provider_presentation_withholds_dynamic_settings_with_unknown_evidence() {
    let extension = LlmProvidersExtension::with_env(environment()).expect("extension");
    let mut configured = entry("openai", "https://endpoint-secret.invalid/private-path");
    configured.api_key = Some("provider-secret-sentinel".to_string());
    configured
        .extra_headers
        .insert("X-Secret-Sentinel".to_string(), "header-secret-sentinel".to_string());
    let scope = Scope::new_root(config(&[("configured", configured)]));
    extension.init(&scope).await.expect("initialize extension");

    let bindings = scope
        .service::<BindingRegistry>()
        .expect("owner binding registry");
    let graph = bindings.verify().expect("verified owner graph");
    let metadata = graph
        .presentation_metadata_iter()
        .find(|metadata| metadata.key().name() == "llm_providers")
        .expect("provider presentation metadata")
        .clone();
    let snapshot = scope.config();
    let batch = PresentationBatch::new(
        vec![(
            PresentationRequest {
                view: PresentationView::Effective,
                metadata,
            },
            PresentationInput::from_selected_view(
                PresentationView::Effective,
                Arc::clone(&snapshot),
                PresentationEvidence::unknown(),
            ),
        )],
        graph,
    )
    .expect("build unknown-evidence batch");
    assert!(
        batch
            .dispatch(&scope)
            .await
            .expect("unknown evidence is withheld")
            .is_empty()
    );
    assert_eq!(
        bindings
            .persistence_sensitivity(
                &ConfigPath::new(["llm_providers"]).expect("exact provider section path"),
            )
            .expect("provider field sensitivity"),
        Some(PersistenceSensitivity::Credential),
    );
}

#[tokio::test]
async fn shared_provider_extension_keeps_two_engine_owners_root_local() {
    let shared = Arc::new(
        LlmProvidersExtension::with_env(environment()).expect("construct shared extension"),
    );
    let extension_a: Arc<dyn Extension> = shared.clone();
    let extension_b: Arc<dyn Extension> = shared.clone();
    let reserved_a: Arc<dyn LlmProvider> = Arc::new(MockProvider::new("reserved-a"));
    let reserved_b: Arc<dyn LlmProvider> = Arc::new(MockProvider::new("reserved-b"));
    let plugin_a: Arc<dyn Extension> = Arc::new(TestProviderPlugins::new(vec![(
        reserved_a,
        false,
    )]));
    let plugin_b: Arc<dyn Extension> = Arc::new(TestProviderPlugins::new(vec![(
        reserved_b,
        false,
    )]));
    let backend_a = Arc::new(InMemoryCheckpointBackend::new());
    let backend_b = Arc::new(InMemoryCheckpointBackend::new());
    let engine_a = build_test_engine(
        config(&[(
            "provider-a",
            entry("openai", "http://127.0.0.1:9/v1"),
        )]),
        vec![extension_a, plugin_a],
        &backend_a,
    );
    let engine_b = build_test_engine(
        config(&[(
            "provider-b",
            entry("openai", "http://127.0.0.1:9/v1"),
        )]),
        vec![extension_b, plugin_b],
        &backend_b,
    );

    engine_a.init().await.expect("initialize first engine");
    engine_b.init().await.expect("initialize second engine");
    let scope_a = engine_a.root_scope();
    let registry_a = scope_a
        .service::<ProviderRegistry>()
        .expect("first provider registry");
    let registry_b = engine_b
        .root_scope()
        .service::<ProviderRegistry>()
        .expect("second provider registry");
    assert!(registry_a.get("provider-a").is_some());
    assert!(registry_b.get("provider-b").is_some());

    let candidate = config(&[(
        "reserved-a",
        entry("openai", "http://127.0.0.1:9/v1"),
    )]);
    let error = scope_a
        .config_store()
        .propose_reload(&scope_a, candidate)
        .await
        .expect_err("the first root's disabled plugin ID remains reserved");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert!(reason.contains("reserved plugin ID"));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }

    engine_a.shutdown().await.expect("shut down first engine");
    assert!(registry_a.get("provider-a").is_none());
    assert!(
        registry_b.get("provider-b").is_some(),
        "shutting down the first root leaves the second root's providers installed"
    );
    engine_b.shutdown().await.expect("shut down second engine");
    assert!(registry_b.get("provider-b").is_none());
}

#[tokio::test]
async fn thinking_source_is_restricted_to_openai_responses() {
    let extension = LlmProvidersExtension::with_env(environment()).expect("extension");
    let scope = Scope::new_root(config(&[]));
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize extension");

    let openai = config(&[(
        "openai",
        ProviderEntryConfig {
            thinking_source: Some(ThinkingSource::PreferSummary),
            ..entry("openai", "http://127.0.0.1:9/v1")
        },
    )]);
    scope
        .config_store()
        .propose_reload(&scope, openai)
        .await
        .expect("OpenAI Responses policy is accepted");

    let anthropic = config(&[(
        "anthropic",
        ProviderEntryConfig {
            thinking_source: Some(ThinkingSource::LiveFirst),
            ..entry("anthropic", "http://127.0.0.1:9/v1")
        },
    )]);
    let error = scope
        .config_store()
        .propose_reload(&scope, anthropic)
        .await
        .expect_err("explicit policy on a non-OpenAI kind is rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert!(reason.contains("thinking_source is only valid for kind"));
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
}
