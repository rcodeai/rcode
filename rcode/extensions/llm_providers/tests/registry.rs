//! Provider registry ownership and hot-reload tests (`LLM-API-01`, `LLM-ACC-04`).

#![cfg(all(feature = "openai", feature = "anthropic"))]

mod common;

use common::{initialize_llm_providers, validate_startup, ConfigSourceFixture, MapEnv, TestProviderPlugins};
use rcode_config_contract::{
    AuxiliaryInput, AuxiliaryRole, BindingGraph, BindingRegistry, Disclosure,
    FieldSourceEvidence, MemberSelection, PersistenceSensitivity, PresentationBatch,
    PresentationEvidence, PresentationInput, PresentationMetadata, PresentationProjection,
    PresentationRequest, PresentationRow, PresentationView, SafeDisplayValue, SourceFlags,
    CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::{
    ConfigDocument, ConfigPath, ConfigReloadOutcome, ConfigReloadStatus, ConfigSnapshot,
    CoreError, CoreResult, Engine, EngineBuilder, Extension, Scope,
};
use rcode_llm_providers::{
    create_extension, EnvSource, LlmProvidersConfig, LlmProvidersExtension, PromptCacheConfig,
    ProviderEntryConfig,
    ThinkingSource,
};
use rcode_protocol::{
    LlmEventStream, LlmProvider, LlmRequest, LlmResponse, ModelDiscoveryCapability,
    ProviderModelInfo, ProviderRegistry,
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

struct DynamicCatalogProvider {
    id: String,
}

#[async_trait::async_trait]
impl LlmProvider for DynamicCatalogProvider {
    fn id(&self) -> &str {
        &self.id
    }

    fn model_discovery(&self) -> ModelDiscoveryCapability {
        ModelDiscoveryCapability::AutoDiscover
    }

    async fn list_models(&self, _scope: &Scope) -> CoreResult<Option<Vec<ProviderModelInfo>>> {
        Ok(Some(vec![ProviderModelInfo {
            id: "dynamic-model".to_string(),
            display_name: None,
            context_window: None,
            max_output_tokens: None,
            thinking_levels: None,
            vision: None,
            tool_calling: None,
        }]))
    }

    async fn complete(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::External {
            extension: "rcode-llm-providers-tests".to_string(),
            message: "dynamic provider is registry-only".to_string(),
        })
    }

    async fn stream(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::External {
            extension: "rcode-llm-providers-tests".to_string(),
            message: "dynamic provider is registry-only".to_string(),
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
        native_tool_append: false,
    }
}

fn assert_rejected(error: CoreError, field: &str, code: &str) {
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "llm_providers", "unexpected owner: {reason}");
            assert_eq!(reason.field(), field, "unexpected field: {reason}");
            assert_eq!(reason.code(), code, "unexpected code: {reason}");
            assert!(!reason.guidance().is_empty(), "guidance must be actionable");
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
}

fn config(entries: &[(&str, ProviderEntryConfig)]) -> ConfigDocument {
    let mut providers = HashMap::new();
    for (id, provider) in entries {
        providers.insert((*id).to_string(), provider.clone());
    }
    let section = LlmProvidersConfig { providers, ..Default::default() };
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
    config_source: &Arc<ConfigSourceFixture>,
) -> Engine {
    let config_source_extension: Arc<dyn Extension> = config_source.clone();
    let mut builder = EngineBuilder::new()
        .with_initial_config(config)
        .with_config_source_coordinator(ConfigSourceFixture::EXTENSION_NAME);
    builder = builder
        .register_arc(config_source_extension)
        .expect("register config source fixture");
    for extension in extensions {
        builder = builder
            .register_arc(extension)
            .expect("register test extension");
    }
    builder.build().expect("build isolated engine")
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
    let (scope, authority) = Scope::new_root_with_config_source(config(&[
        ("alpha", entry("openai", "http://127.0.0.1:9/v1")),
        ("beta", entry("anthropic", "http://127.0.0.1:9/v1")),
    ]));
    plugins.init(&scope).await.expect("declare plugin providers");
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize configured providers");
    plugins.post_init(&scope).await.expect("activate plugin providers");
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
    let outcome: ConfigReloadOutcome = authority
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
            native_tool_append: false,
        },
    )]);
    let error = authority
        .propose_reload(&scope, bad)
        .await
        .expect_err("malformed base URL must be rejected");
    assert_rejected(error, "base_url", "invalid_url");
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
async fn external_dynamic_provider_catalog_is_stable_across_unrelated_reload() {
    let extension = Arc::new(LlmProvidersExtension::with_env(environment()).expect("extension"));
    let mut initial = config(&[]);
    initial.insert("unrelated".to_string(), json!({"mode": "a"}));
    let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
    extension.init(&scope).await.expect("initialize extension");
    let registry = scope
        .service::<ProviderRegistry>()
        .expect("provider registry service");
    let dynamic = registry
        .claim_dynamic_owner("external")
        .expect("claim dynamic owner");
    assert_eq!(dynamic.revision(), 0);
    validate_startup(&scope)
        .await
        .expect("validate startup configuration");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    extension.post_init(&scope).await.expect("activate providers");

    let provider: Arc<dyn LlmProvider> = Arc::new(DynamicCatalogProvider {
        id: "external-dynamic".to_string(),
    });
    let revision = dynamic
        .replace_all(0, vec![Arc::clone(&provider)])
        .await
        .expect("publish dynamic provider");
    assert_eq!(revision, 1);
    assert_eq!(dynamic.revision(), 1);
    assert!(Arc::ptr_eq(
        &registry.get("external-dynamic").expect("dynamic provider"),
        &provider
    ));

    let snapshot = registry
        .refresh_model_catalog(&scope, Some("external-dynamic"))
        .await
        .expect("refresh dynamic provider catalog");
    let row = snapshot
        .providers
        .iter()
        .find(|row| row.provider_id == "external-dynamic")
        .expect("dynamic catalog row");
    assert_eq!(
        row.models.iter().map(|model| model.id.as_str()).collect::<Vec<_>>(),
        vec!["dynamic-model"]
    );
    let catalog_generation = row.generation;
    let refreshed_at_ms = row.refreshed_at_ms;
    assert!(catalog_generation.is_some());

    let runner = Arc::clone(&extension);
    let run_scope = scope.clone();
    let handle = tokio::spawn(async move { runner.run(run_scope).await });
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    let mut changed = initial;
    changed.insert("unrelated".to_string(), json!({"mode": "b"}));
    let outcome = authority
        .propose_reload(&scope, changed)
        .await
        .expect("unrelated configuration reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(scope.config().version(), outcome.version);
    assert_eq!(registry.generation(), outcome.version);
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }

    assert_eq!(
        dynamic.revision(),
        revision,
        "unrelated reload must not republish the dynamic provider set"
    );
    assert!(Arc::ptr_eq(
        &registry
            .get("external-dynamic")
            .expect("preserved dynamic provider"),
        &provider
    ));
    let snapshot = registry.model_catalog_snapshot();
    let row = snapshot
        .providers
        .iter()
        .find(|row| row.provider_id == "external-dynamic")
        .expect("preserved dynamic catalog row");
    assert_eq!(row.generation, catalog_generation);
    assert_eq!(row.refreshed_at_ms, refreshed_at_ms);
    assert_eq!(
        row.models.iter().map(|model| model.id.as_str()).collect::<Vec<_>>(),
        vec!["dynamic-model"]
    );

    scope.cancel();
    handle
        .await
        .expect("join extension run task")
        .expect("run exits cleanly on root cancellation");
}

#[tokio::test]
async fn disabled_plugin_reservation_rejects_configured_provider_hot_reload() {
    let extension = LlmProvidersExtension::with_env(environment()).expect("extension");
    let disabled: Arc<dyn LlmProvider> = Arc::new(MockProvider::new("disabled-owner"));
    let plugins = TestProviderPlugins::new(vec![(disabled, false)]);
    let (scope, authority) = Scope::new_root_with_config_source(config(&[]));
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
    let error = authority
        .propose_reload(&scope, candidate)
        .await
        .expect_err("disabled plugin IDs remain reserved during hot reload");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "rcode-protocol");
            assert_eq!(reason.code(), "invalid_declarations");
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
    let (scope, authority) = Scope::new_root_with_config_source(initial);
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
    let outcome: ConfigReloadOutcome = authority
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
    let error = authority
        .propose_reload(&scope, invalid)
        .await
        .expect_err("invalid provider section is rejected during pending reload");
    assert_rejected(error, "base_url", "invalid_url");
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
            native_tool_append: false,
        },
    )]));

    extension.init(&scope).await.expect("register validation hook");
    let error = validate_startup(&scope)
        .await
        .expect_err("invalid startup config fails validation before activation");
    assert_rejected(error, "base_url", "invalid_url");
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
    let (scope, authority) = Scope::new_root_with_config_source(config(&[]));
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
            native_tool_append: false,
        },
    )]);
    let error = authority
        .propose_reload(&scope, bad_kind)
        .await
        .expect_err("unsupported kind is rejected");
    assert_rejected(error, "kind", "unsupported_kind");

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
            native_tool_append: false,
        },
    )]);
    let error = authority
        .propose_reload(&scope, bad_timeout)
        .await
        .expect_err("zero timeout is rejected");
    assert_rejected(error, "default_timeout_ms", "range");

    for api_key in ["", " \t\n"] {
        let bad_api_key = config(&[(
            "openai",
            ProviderEntryConfig {
                api_key: Some(api_key.to_string()),
                native_tool_append: false,
                ..entry("openai", "http://127.0.0.1:9/v1")
            },
        )]);
        let error = authority
            .propose_reload(&scope, bad_api_key)
            .await
            .expect_err("empty API keys are rejected");
        assert_rejected(error, "api_key", "empty");
    }

    let wrong_chat_kind = config(&[(
        "openai",
        ProviderEntryConfig {
            chat_protocol: Some("generic".to_string()),
            native_tool_append: false,
            ..entry("openai", "http://127.0.0.1:9/v1")
        },
    )]);
    let error = authority
        .propose_reload(&scope, wrong_chat_kind)
        .await
        .expect_err("chat_protocol is restricted to openai_compat");
    assert_rejected(error, "chat_protocol", "kind_restricted");

    let empty_scope = config(&[(
        "openai",
        ProviderEntryConfig {
            native_context_scope: Some("   ".to_string()),
            native_tool_append: false,
            ..entry("openai", "http://127.0.0.1:9/v1")
        },
    )]);
    let error = authority
        .propose_reload(&scope, empty_scope)
        .await
        .expect_err("an empty native_context_scope is rejected");
    assert_rejected(error, "native_context_scope", "empty");
    let empty_prompt_cache_scope = config(&[(
        "openai",
        ProviderEntryConfig {
            prompt_cache: Some(PromptCacheConfig {
                scope: " \t ".to_string(),
                explicit_writes: true,
            }),
            native_tool_append: false,
            ..entry("openai", "http://127.0.0.1:9/v1")
        },
    )]);
    let error = authority
        .propose_reload(&scope, empty_prompt_cache_scope)
        .await
        .expect_err("an empty prompt-cache scope is rejected");
    assert_rejected(error, "prompt_cache.scope", "empty");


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
                native_tool_append: false,
            },
        )]);
        let error = authority
            .propose_reload(&scope, missing_base_url)
            .await
            .expect_err("openai_compat without base_url is rejected");
        assert_rejected(error, "base_url", "required");

        for chat_protocol in ["generic", "deepseek", "kimi"] {
            let valid_chat_protocol = config(&[(
                "local",
                ProviderEntryConfig {
                    chat_protocol: Some(chat_protocol.to_string()),
                    native_tool_append: false,
                    ..entry("openai_compat", "http://127.0.0.1:9/v1")
                },
            )]);
            let outcome = authority
                .propose_reload(&scope, valid_chat_protocol)
                .await
                .expect("supported openai_compat chat_protocol is accepted");
            assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        }

        let invalid_chat_protocol = config(&[(
            "local",
            ProviderEntryConfig {
                chat_protocol: Some("unknown".to_string()),
                native_tool_append: false,
                ..entry("openai_compat", "http://127.0.0.1:9/v1")
            },
        )]);
        let error = authority
            .propose_reload(&scope, invalid_chat_protocol)
            .await
            .expect_err("unsupported chat_protocol is rejected");
        assert_rejected(error, "chat_protocol", "invalid_value");

        let deepseek_responses = config(&[(
            "deepseek",
            ProviderEntryConfig {
                kind: "deepseek_responses".to_string(),
                base_url: None,
                api_key_env: None,
                native_tool_append: false,
                ..entry("deepseek_responses", "http://127.0.0.1:9/v1")
            },
        )]);
        authority
            .propose_reload(&scope, deepseek_responses)
            .await
            .expect("deepseek_responses is a supported openai-compat kind");
    }
}
#[tokio::test]
async fn config_validate_reports_static_field_diagnostics_for_invalid_models_and_settings() {
    let extension = LlmProvidersExtension::with_env(environment()).expect("extension");
    let (scope, authority) = Scope::new_root_with_config_source(config(&[]));
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize extension");

    let cases = [
        (
            json!({ "providers": { "custom": {
                "kind": "openai",
                "models": [{ "id": "model", "unknown_metadata": "secret-model-marker" }]
            } } }),
            "models",
            "unknown_field",
            "secret-model-marker",
        ),
        (
            json!({ "providers": { "custom": {
                "kind": "openai",
                "models": [{ "id": "model", "thinking_levels": ["secret level"] }]
            } } }),
            "models.thinking_levels",
            "invalid_value",
            "secret level",
        ),
        (
            json!({ "providers": { "custom": {
                "kind": "openai",
                "default_timeout_ms": "1.5s"
            } } }),
            "default_timeout_ms",
            "invalid_syntax",
            "1.5s",
        ),
        (
            json!({ "providers": { "custom": {
                "kind": "openai",
                "prompt_cache": ["secret-cache-scope", true]
            } } }),
            "prompt_cache",
            "invalid_type",
            "secret-cache-scope",
        ),
    ];
    for (section, field, code, forbidden) in cases {
        let mut candidate = ConfigDocument::new();
        candidate.insert("llm_providers".to_string(), section);
        let error = authority
            .propose_reload(&scope, candidate)
            .await
            .expect_err("invalid model metadata or settings must be rejected");
        match error {
            CoreError::ConfigReloadRejected { reason } => {
                assert_eq!(reason.owner(), "llm_providers");
                assert_eq!(reason.field(), field, "unexpected diagnostic: {reason}");
                assert_eq!(reason.code(), code, "unexpected diagnostic: {reason}");
                assert!(!reason.guidance().is_empty());
                assert!(
                    !reason.to_string().contains(forbidden),
                    "diagnostic must not echo submitted values: {reason}"
                );
            }
            other => panic!("expected ConfigReloadRejected, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn reload_rejects_positional_prompt_cache_without_replacing_provider() {
    let extension = LlmProvidersExtension::with_env(environment()).expect("extension");
    let (scope, authority) = Scope::new_root_with_config_source(config(&[(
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

    let error = authority
        .propose_reload(&scope, malformed)
        .await
        .expect_err("positional prompt-cache config must be rejected");
    assert_rejected(error, "prompt_cache", "invalid_type");
    let current = registry
        .get("openai")
        .expect("invalid reload keeps the current provider");
    assert!(Arc::ptr_eq(&current, &original));
}

fn member_field_sources(metadata: &PresentationMetadata) -> Vec<FieldSourceEvidence> {
    metadata
        .field_closure()
        .iter()
        .map(|field| FieldSourceEvidence {
            path: *field.path(),
            source: SourceFlags {
                file: true,
                ..SourceFlags::default()
            },
        })
        .collect()
}

async fn dispatch_member_origin(
    scope: &Scope,
    graph: &BindingGraph,
    metadata: &PresentationMetadata,
    snapshot: &Arc<ConfigSnapshot>,
    lower: Arc<ConfigSnapshot>,
) -> PresentationRow {
    let evidence = PresentationEvidence::from_member_selection(
        Arc::clone(snapshot),
        metadata,
        PresentationView::Effective,
        member_field_sources(metadata),
        None,
    );
    let input = PresentationInput::from_selected_view(
        PresentationView::Effective,
        Arc::clone(snapshot),
        evidence,
    )
    .with_auxiliary(
        AuxiliaryRole::Origin,
        AuxiliaryInput::from_member_sources(
            lower,
            metadata,
            PresentationView::Effective,
            PresentationProjection::Origin,
            member_field_sources(metadata),
        ),
    );
    let batch = PresentationBatch::new(
        vec![(
            PresentationRequest {
                view: PresentationView::Effective,
                metadata: metadata.clone(),
            },
            input,
        )],
        graph.clone(),
    )
    .expect("origin presentation batch");
    let rows = batch
        .dispatch(scope)
        .await
        .expect("origin presentation dispatch");
    assert_eq!(rows.len(), 1);
    rows.into_iter().next().expect("origin presentation row")
}

#[tokio::test]
async fn provider_section_keeps_credential_classification_and_projects_safe_providers() {
    struct PanicEnv;

    impl EnvSource for PanicEnv {
        fn get(&self, _name: &str) -> Option<String> {
            panic!("provider presentation must not look up environment variables");
        }
    }

    let mut document = ConfigDocument::new();
    document.insert(
        "llm_providers".to_string(),
        json!({
            "providers": {
                "zeta": {
                    "kind": "openai",
                    "thinking_source": "prefer_summary",
                    "native_context_scope": "scope-secret-zeta",
                    "prompt_cache": {
                        "scope": "cache-scope-secret-zeta",
                        "explicit_writes": true
                    },
                    "auto_discover": false,
                    "models": [
                        {
                            "id": "manual-zeta",
                            "display_name": "Manual Zeta",
                            "context_window": 128000,
                            "max_output_tokens": 4096,
                            "thinking_levels": ["low", "custom-effort"],
                            "vision": true,
                            "tool_calling": false
                        },
                        {
                            "id": "manual-null",
                            "thinking_levels": null
                        }
                    ],
                    "base_url": "https://endpoint-secret-zeta.invalid/v1",
                    "api_key_env": "ENV_SECRET_NAME_ZETA",
                    "api_key": "!command-secret-zeta",
                    "default_timeout_ms": 30000,
                    "default_max_retries": 2,
                    "extra_headers": {
                        "X-Header-Secret-Zeta": "!header-command-secret-zeta"
                    },
                    "unknown_member": "unknown-secret-zeta"
                },
                "alpha": {
                    "kind": "openai_compat",
                    "chat_protocol": "deepseek",
                    "thinking_source": null,
                    "native_context_scope": "scope-secret-alpha",
                    "prompt_cache": null,
                    "auto_discover": true,
                    "models": [],
                    "base_url": "http://127.0.0.1:11434/v1",
                    "api_key_env": "ENV_SECRET_NAME_ALPHA",
                    "api_key": "inline-secret-alpha",
                    "default_timeout_ms": "2m",
                    "default_max_retries": 1,
                    "extra_headers": {
                        "X-Header-Secret-Alpha": "header-value-secret-alpha"
                    }
                }
            }
        }),
    );
    let extension = LlmProvidersExtension::with_env(Arc::new(PanicEnv)).expect("extension");
    let scope = Scope::new_root(document);
    extension.init(&scope).await.expect("initialize extension");
    assert!(scope.hooks().has_handlers(&CONFIG_CONTRACT_PRESENTATION));
    assert!(
        scope
            .service::<ProviderRegistry>()
            .expect("provider registry")
            .list()
            .is_empty(),
        "registration alone must not construct providers"
    );

    let bindings = scope
        .service::<BindingRegistry>()
        .expect("owner binding registry");
    let graph = bindings.verify().expect("verified owner graph");
    let providers_path = ConfigPath::new(["llm_providers"]).expect("exact provider section path");
    let providers_map_path =
        ConfigPath::new(["llm_providers", "providers"]).expect("exact providers map path");
    assert_eq!(
        bindings
            .persistence_sensitivity(&providers_path)
            .expect("provider field sensitivity"),
        Some(PersistenceSensitivity::Credential),
    );
    assert_eq!(
        bindings
            .persistence_sensitivity(&providers_map_path)
            .expect("providers map sensitivity"),
        Some(PersistenceSensitivity::Credential),
    );
    let usage_path = ConfigPath::new(["llm_providers", "usage_cache_secs"])
        .expect("exact usage cache path");
    assert_eq!(
        bindings.persistence_sensitivity(&usage_path).expect("usage cache sensitivity"),
        Some(PersistenceSensitivity::Ordinary),
    );
    assert!(graph
        .select_protected_entries(&["llm_providers".to_string()])
        .is_empty());

    let metadata = graph.select_presentation_metadata(&["llm_providers".to_string()]);
    assert_eq!(
        metadata
            .iter()
            .map(|metadata| (
                metadata.key().name(),
                metadata.key().path().segments(),
            ))
            .collect::<Vec<_>>(),
        vec![
            ("llm_providers.providers", &["llm_providers", "providers"][..]),
            ("llm_providers.usage_cache_secs", &["llm_providers", "usage_cache_secs"][..]),
        ],
        "completion exposes the providers map and usage cache setting"
    );
    assert!(graph
        .select_presentation_metadata(&[
            "llm_providers".to_string(),
            "providers".to_string(),
            "alpha".to_string(),
        ])
        .is_empty());
    let providers_metadata = metadata[0].clone();
    assert!(providers_metadata.fact_closure().is_empty());
    assert_eq!(providers_metadata.field_closure().len(), 1);
    assert_eq!(
        providers_metadata.field_closure()[0].path().segments(),
        &["llm_providers", "providers"][..]
    );
    assert!(providers_metadata.member_selection().is_some());
    assert!(providers_metadata.member_schema().is_none());
    let MemberSelection::Map(MemberSelection::Fields(provider_fields)) =
        *providers_metadata.member_selection().expect("member selection")
    else {
        panic!("provider member selection must be a map of known provider fields");
    };
    for hidden in [
        "base_url",
        "api_key",
        "api_key_env",
        "native_context_scope",
        "extra_headers",
    ] {
        assert!(
            provider_fields.iter().any(|(name, selection)| {
                *name == hidden && matches!(selection, MemberSelection::Hidden)
            }),
            "provider hidden member must be declared: {hidden}"
        );
    }
    let prompt_cache = provider_fields
        .iter()
        .find(|(name, _)| *name == "prompt_cache")
        .expect("prompt_cache member");
    let MemberSelection::Fields(prompt_cache_fields) = prompt_cache.1 else {
        panic!("prompt_cache must select nested members");
    };
    assert!(
        prompt_cache_fields.iter().any(|(name, selection)| {
            *name == "scope" && matches!(selection, MemberSelection::Hidden)
        })
    );
    assert!(
        prompt_cache_fields.iter().any(|(name, selection)| {
            *name == "explicit_writes" && matches!(selection, MemberSelection::Scalar)
        })
    );
    assert!(bindings
        .presentation_for_path(&providers_map_path)
        .expect("presentation lookup")
        .is_some());
    assert!(bindings
        .presentation_for_path(
            &ConfigPath::new(["llm_providers", "providers", "alpha"])
                .expect("dynamic provider path")
        )
        .expect("dynamic lookup")
        .is_none());

    let snapshot = scope.config();
    let evidence = PresentationEvidence::from_member_selection(
        Arc::clone(&snapshot),
        &providers_metadata,
        PresentationView::Effective,
        member_field_sources(&providers_metadata),
        None,
    );
    let input =
        PresentationInput::from_selected_view(PresentationView::Effective, snapshot.clone(), evidence);
    let batch = PresentationBatch::new(
        vec![
            (
                PresentationRequest {
                    view: PresentationView::Effective,
                    metadata: providers_metadata.clone(),
                },
                input,
            ),
        ],
        graph.clone(),
    )
    .expect("presentation batch");
    let rows = batch.dispatch(&scope).await.expect("presentation dispatch");
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(
        row.key.name(),
        "llm_providers.providers",
        "presentation row key"
    );
    let Disclosure::Known(effective) = &row.effective else {
        panic!("effective providers projection must be disclosed");
    };
    let text = effective.as_str();
    let alpha = text.find("alpha = {").expect("sorted alpha provider entry");
    let zeta = text.find("zeta = {").expect("sorted zeta provider entry");
    assert!(alpha < zeta, "provider IDs must be deterministically sorted");
    for expected in [
        "kind = \"openai_compat\"",
        "chat_protocol = \"deepseek\"",
        "chat_protocol = absent",
        "thinking_source = \"live_first\"",
        "thinking_source = \"prefer_summary\"",
        "auto_discover = true",
        "auto_discover = false",
        "default_timeout_ms = 120000",
        "default_timeout_ms = 30000",
        "default_max_retries = 1",
        "default_max_retries = 2",
        "prompt_cache = { explicit_writes = false }",
        "prompt_cache = { explicit_writes = true }",
        "models = []",
        "models = [{ id = \"manual-zeta\", display_name = \"Manual Zeta\", context_window = 128000, max_output_tokens = 4096, thinking_levels = [\"low\", \"custom-effort\"], vision = true, tool_calling = false }, { id = \"manual-null\", display_name = absent, context_window = absent, max_output_tokens = absent, thinking_levels = absent, vision = absent, tool_calling = absent }]",
    ] {
        assert!(text.contains(expected), "missing approved projection: {expected}");
    }
    for excluded in [
        "inline-secret-alpha",
        "command-secret-zeta",
        "endpoint-secret-zeta",
        "127.0.0.1",
        "ENV_SECRET_NAME_ZETA",
        "ENV_SECRET_NAME_ALPHA",
        "scope-secret-zeta",
        "scope-secret-alpha",
        "cache-scope-secret-zeta",
        "X-Header-Secret-Zeta",
        "header-command-secret-zeta",
        "X-Header-Secret-Alpha",
        "header-value-secret-alpha",
        "unknown-secret-zeta",
        "base_url",
        "api_key",
        "api_key_env",
        "extra_headers",
        "native_context_scope",
    ] {
        assert!(
            !text.contains(excluded),
            "unapproved member leaked into projection: {excluded}"
        );
    }
    assert_eq!(
        row.default,
        Disclosure::Known(Some(SafeDisplayValue::inline_table(Vec::new())))
    );
    assert_eq!(row.apply, Disclosure::Known(rcode_config_contract::ApplyTiming::NextUse));
    assert_eq!(
        row.source,
        Disclosure::Known(SourceFlags {
            file: true,
            ..SourceFlags::default()
        })
    );

    let origin_snapshot = |provider: serde_json::Value| {
        let mut document = ConfigDocument::new();
        document.insert(
            "llm_providers".to_string(),
            json!({ "providers": { "lower": provider } }),
        );
        Scope::new_root(document).config()
    };
    let valid_origin = dispatch_member_origin(
        &scope,
        &graph,
        &providers_metadata,
        &snapshot,
        origin_snapshot(json!({
            "kind": "openai_compat",
            "chat_protocol": "generic",
            "thinking_source": null,
            "models": []
        })),
    )
    .await;
    assert!(matches!(valid_origin.effective, Disclosure::Known(_)));
    let Disclosure::Known(Some(valid_origin_value)) = valid_origin.origin else {
        panic!("valid lower origin must be projected");
    };
    assert_eq!(
        valid_origin_value.as_str(),
        "{ lower = { kind = \"openai_compat\", chat_protocol = \"generic\", thinking_source = \"live_first\", auto_discover = absent, default_timeout_ms = absent, default_max_retries = absent, prompt_cache = { explicit_writes = false }, models = [] } }"
    );
    for invalid_provider in [
        json!({ "kind": "unsupported_kind", "models": [] }),
        json!({ "kind": "openai", "chat_protocol": "generic", "models": [] }),
        json!({
            "kind": "openai_compat",
            "thinking_source": "live_first",
            "models": []
        }),
        json!({ "kind": "openai", "default_timeout_ms": 0, "models": [] }),
        json!({
            "kind": "openai",
            "models": [{ "id": "duplicate" }, { "id": "duplicate" }]
        }),
        json!({
            "kind": "openai",
            "models": [{ "id": "bad-window", "context_window": 0 }]
        }),
        json!({
            "kind": "openai",
            "models": [{ "id": "bad-level", "thinking_levels": ["auto"] }]
        }),
    ] {
        let invalid_origin = dispatch_member_origin(
            &scope,
            &graph,
            &providers_metadata,
            &snapshot,
            origin_snapshot(invalid_provider),
        )
        .await;
        assert!(
            matches!(invalid_origin.effective, Disclosure::Known(_)),
            "invalid origin must not hide the proven effective row"
        );
        assert_eq!(
            invalid_origin.origin,
            Disclosure::Withheld,
            "invalid lower origin must be omitted"
        );
    }

    let default_input = PresentationInput::from_selected_view(
        PresentationView::Effective,
        snapshot,
        PresentationEvidence::unknown(),
    );
    let default_batch = PresentationBatch::new(
        vec![
            (
                PresentationRequest {
                    view: PresentationView::Effective,
                    metadata: providers_metadata,
                },
                default_input,
            ),
        ],
        graph,
    )
    .expect("default-only batch");
    let default_rows = default_batch
        .dispatch(&scope)
        .await
        .expect("default-only dispatch");
    assert_eq!(default_rows.len(), 1);
    assert_eq!(
        default_rows[0].default,
        Disclosure::Known(Some(SafeDisplayValue::inline_table(Vec::new())))
    );
    assert_eq!(default_rows[0].effective, Disclosure::Withheld);
    assert_eq!(default_rows[0].apply, Disclosure::Withheld);
    assert_eq!(default_rows[0].source, Disclosure::Withheld);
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
    let source_a = Arc::new(ConfigSourceFixture::new());
    let source_b = Arc::new(ConfigSourceFixture::new());
    let engine_a = build_test_engine(
        config(&[(
            "provider-a",
            entry("openai", "http://127.0.0.1:9/v1"),
        )]),
        vec![extension_a, plugin_a],
        &source_a,
    );
    let engine_b = build_test_engine(
        config(&[(
            "provider-b",
            entry("openai", "http://127.0.0.1:9/v1"),
        )]),
        vec![extension_b, plugin_b],
        &source_b,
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
    let error = source_a
        .propose_reload(&scope_a, candidate)
        .await
        .expect_err("the first root's disabled plugin ID remains reserved");
    assert_rejected(error, "providers", "reserved_provider_id");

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
    let (scope, authority) = Scope::new_root_with_config_source(config(&[]));
    initialize_llm_providers(&extension, &scope)
        .await
        .expect("initialize extension");

    let openai = config(&[(
        "openai",
        ProviderEntryConfig {
            thinking_source: Some(ThinkingSource::PreferSummary),
            native_tool_append: false,
            ..entry("openai", "http://127.0.0.1:9/v1")
        },
    )]);
    authority
        .propose_reload(&scope, openai)
        .await
        .expect("OpenAI Responses policy is accepted");

    let anthropic = config(&[(
        "anthropic",
        ProviderEntryConfig {
            thinking_source: Some(ThinkingSource::LiveFirst),
            native_tool_append: false,
            ..entry("anthropic", "http://127.0.0.1:9/v1")
        },
    )]);
    let error = authority
        .propose_reload(&scope, anthropic)
        .await
        .expect_err("explicit policy on a non-OpenAI kind is rejected");
    assert_rejected(error, "thinking_source", "kind_restricted");
}
