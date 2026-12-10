//! Provider registry ownership and hot-reload tests (`LLM-API-01`, `LLM-ACC-04`).

#![cfg(all(feature = "openai", feature = "anthropic"))]

mod common;

use common::MapEnv;
use rcode_core::{
    ConfigDocument, ConfigPath, ConfigReloadOutcome, ConfigReloadStatus, CoreError, CoreResult,
    Extension, Scope,
};
use rcode_llm_providers::{
    create_extension, LlmProvidersConfig, LlmProvidersExtension, PromptCacheConfig,
    ProviderEntryConfig,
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
        native_context_scope: None,
        prompt_cache: None,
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
    let scope = Scope::new_root(config(&[
        ("alpha", entry("openai", "http://127.0.0.1:9/v1")),
        ("beta", entry("anthropic", "http://127.0.0.1:9/v1")),
    ]));
    let registry: Arc<ProviderRegistry> =
        scope.get_or_init_service(|| Arc::new(ProviderRegistry::new()));
    let custom: Arc<dyn LlmProvider> = Arc::new(MockProvider::new("custom"));
    registry
        .register(Arc::clone(&custom))
        .expect("register third-party provider before init");

    extension.init(&scope).await.expect("initialize extension");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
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

    let late: Arc<dyn LlmProvider> = Arc::new(MockProvider::new("late"));
    registry
        .register(Arc::clone(&late))
        .expect("register third-party provider after init");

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
            native_context_scope: None,
            prompt_cache: None,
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
async fn reload_validation_handles_unrelated_pending_paths() {
    let extension =
        Arc::new(LlmProvidersExtension::with_env(environment()).expect("extension"));
    let mut initial = config(&[("alpha", entry("openai", "http://127.0.0.1:9/v1"))]);
    initial.insert("unrelated".to_string(), json!({"mode": "a"}));
    let scope = Scope::new_root(initial);
    let registry: Arc<ProviderRegistry> =
        scope.get_or_init_service(|| Arc::new(ProviderRegistry::new()));

    extension.init(&scope).await.expect("initialize extension");
    let pending_path = ConfigPath::new(["unrelated", "mode"]).expect("valid pending path");
    scope
        .config_store()
        .declare_restart_required(pending_path.clone())
        .expect("declare restart-required path");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup configuration");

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
async fn init_rejects_invalid_startup_configuration() {
    let extension = LlmProvidersExtension::with_env(environment()).expect("extension");
    let scope = Scope::new_root(config(&[(
        "broken",
        ProviderEntryConfig {
            kind: "openai".to_string(),
            chat_protocol: None,
            native_context_scope: None,
            prompt_cache: None,
            base_url: Some("not a url".to_string()),
            api_key_env: None,
            api_key: None,
            default_timeout_ms: None,
            default_max_retries: None,
            extra_headers: HashMap::new(),
        },
    )]));

    let error = extension
        .init(&scope)
        .await
        .expect_err("invalid startup config fails init");
    match error {
        CoreError::Config(message) => assert!(message.contains("base_url")),
        other => panic!("expected CoreError::Config, got {other:?}"),
    }
    assert!(
        scope
            .service::<ProviderRegistry>()
            .map_or(true, |registry| registry.list().is_empty()),
        "failed init registers no providers"
    );
}

#[tokio::test]
async fn config_validate_rejects_unsupported_kinds_and_bad_timeouts() {
    let extension = LlmProvidersExtension::with_env(environment()).expect("extension");
    let scope = Scope::new_root(config(&[]));
    extension.init(&scope).await.expect("initialize extension");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup configuration");

    let bad_kind = config(&[(
        "mystery",
        ProviderEntryConfig {
            kind: "mystery".to_string(),
            chat_protocol: None,
            native_context_scope: None,
            prompt_cache: None,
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
            native_context_scope: None,
            prompt_cache: None,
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
                native_context_scope: None,
                prompt_cache: None,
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
    extension.init(&scope).await.expect("initialize extension");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup configuration");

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
