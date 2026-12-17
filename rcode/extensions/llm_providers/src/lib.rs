//! `rcode-llm-providers`: pure-Rust rustls LLM adapters registered into `ProviderRegistry`.
//!
//! The extension ships feature-gated OpenAI Responses, Anthropic Messages, OpenAI-compatible Chat
//! Completions, and DeepSeek Responses adapters. Every adapter is a thin wire-protocol
//! implementation behind `rcode_protocol::LlmProvider` (`PROTO-API-05`): no conversation history,
//! no tool execution, and no sibling extension coupling (`LLM-EXC-01`, `LLM-EXC-02`, `LLM-EXC-04`).
//!
//! Spec: LLM-API-01, LLM-API-02, LLM-API-03, LLM-API-04, LLM-ACC-01..06

#![forbid(unsafe_code)]

#[cfg(feature = "anthropic")]
mod anthropic;
mod config;
mod catalog;
mod config_bindings;
#[cfg(feature = "openai-compat")]
mod openai;
#[cfg(any(feature = "openai", feature = "openai-compat"))]
mod responses;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
mod schema;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
mod sse;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
mod transport;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
use transport::ObservedHttpClient;

#[cfg(feature = "anthropic")]
pub use anthropic::AnthropicProvider;
pub use config::{
    ApiKeySource, EnvSource, LlmProvidersConfig, PromptCacheConfig, ProviderEntryConfig,
    ProviderSettings, SystemEnv, ThinkingSource,
};
#[cfg(feature = "openai-compat")]
pub use openai::OpenAiCompatProvider;
#[cfg(any(feature = "openai", feature = "openai-compat"))]
pub use responses::{ResponsesDialect, ResponsesProvider};

use catalog::{BuiltinDiscoveryHandle, CatalogProducer, CatalogProviderBinding};
use config::validate_config;
use rcode_config_contract::{BindingRegistry, OwnerRegistration};
use rcode_core::{
    BoxFuture, CheckpointParticipation, ConfigSnapshot, ConfigValidationPayload, CoreError,
    CoreResult, Extension, HookOutcome, QuiescePhase, Scope, ScopeFilter, HOOK_CONFIG_VALIDATE,
    TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::{ConfiguredProviderOwner, LlmProvider, ModelCatalogProducer, ProviderRegistry};
use secrecy::SecretString;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

/// Configuration namespace owned by this extension (`LLM-API-02`).
pub const CONFIG_NAMESPACE: &str = "llm_providers";

const EXTENSION_NAME: &str = "rcode-llm-providers";

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
type ProviderHttpClient = ObservedHttpClient;
#[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
type ProviderHttpClient = reqwest::Client;

type ProviderFactory = fn(
    ProviderHttpClient,
    &str,
    ProviderSettings,
    Arc<dyn EnvSource>,
    Option<PromptCacheConfig>,
) -> CoreResult<BuiltProvider>;

struct BuiltProvider {
    provider: Arc<dyn LlmProvider>,
    discovery: Option<BuiltinDiscoveryHandle>,
}

#[derive(Clone, Copy)]
enum EndpointRequirement {
    BuiltInDefault(&'static str),
    Explicit,
}

#[derive(Clone, Copy)]
pub(crate) struct ProviderKindDescriptor {
    kind: &'static str,
    endpoint: EndpointRequirement,
    default_api_key_env: Option<&'static str>,
    feature: &'static str,
    enabled: bool,
    chat_protocols: &'static [&'static str],
    factory: Option<ProviderFactory>,
}

impl ProviderKindDescriptor {
    pub(crate) const fn kind(&self) -> &'static str {
        self.kind
    }

    pub(crate) const fn enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) const fn feature(&self) -> &'static str {
        self.feature
    }

    pub(crate) const fn default_api_key_env(&self) -> Option<&'static str> {
        self.default_api_key_env
    }

    pub(crate) const fn default_base_url(&self) -> Option<&'static str> {
        match self.endpoint {
            EndpointRequirement::BuiltInDefault(url) => Some(url),
            EndpointRequirement::Explicit => None,
        }
    }

    pub(crate) const fn requires_explicit_base_url(&self) -> bool {
        matches!(self.endpoint, EndpointRequirement::Explicit)
    }

    pub(crate) const fn chat_protocols(&self) -> &'static [&'static str] {
        self.chat_protocols
    }

    pub(crate) fn supports_chat_protocol(&self) -> bool {
        !self.chat_protocols.is_empty()
    }

    pub(crate) fn supports_chat_protocol_value(&self, value: &str) -> bool {
        self.chat_protocols.contains(&value)
    }

    fn factory(&self) -> Option<ProviderFactory> {
        self.factory
    }
}

const NO_CHAT_PROTOCOLS: &[&str] = &[];
const OPENAI_COMPAT_PROTOCOLS: &[&str] = &["generic", "deepseek", "kimi"];

static PROVIDER_KIND_DESCRIPTORS: &[ProviderKindDescriptor] = &[
    ProviderKindDescriptor {
        kind: "openai",
        endpoint: EndpointRequirement::BuiltInDefault("https://api.openai.com/v1"),
        default_api_key_env: Some("OPENAI_API_KEY"),
        feature: "openai",
        enabled: cfg!(feature = "openai"),
        chat_protocols: NO_CHAT_PROTOCOLS,
        factory: openai_factory(),
    },
    ProviderKindDescriptor {
        kind: "anthropic",
        endpoint: EndpointRequirement::BuiltInDefault("https://api.anthropic.com/v1"),
        default_api_key_env: Some("ANTHROPIC_API_KEY"),
        feature: "anthropic",
        enabled: cfg!(feature = "anthropic"),
        chat_protocols: NO_CHAT_PROTOCOLS,
        factory: anthropic_factory(),
    },
    ProviderKindDescriptor {
        kind: "openai_compat",
        endpoint: EndpointRequirement::Explicit,
        default_api_key_env: None,
        feature: "openai-compat",
        enabled: cfg!(feature = "openai-compat"),
        chat_protocols: OPENAI_COMPAT_PROTOCOLS,
        factory: openai_compat_factory(),
    },
    ProviderKindDescriptor {
        kind: "deepseek_responses",
        endpoint: EndpointRequirement::BuiltInDefault("https://api.deepseek.com"),
        default_api_key_env: Some("DEEPSEEK_API_KEY"),
        feature: "openai-compat",
        enabled: cfg!(feature = "openai-compat"),
        chat_protocols: NO_CHAT_PROTOCOLS,
        factory: deepseek_responses_factory(),
    },
];

pub(crate) fn provider_kind_descriptor(kind: &str) -> Option<&'static ProviderKindDescriptor> {
    PROVIDER_KIND_DESCRIPTORS.iter().find(|descriptor| descriptor.kind == kind)
}

pub(crate) fn provider_kind_names() -> impl Iterator<Item = &'static str> {
    PROVIDER_KIND_DESCRIPTORS.iter().map(|descriptor| descriptor.kind)
}

#[cfg(feature = "openai")]
const fn openai_factory() -> Option<ProviderFactory> {
    Some(build_openai_provider)
}
#[cfg(not(feature = "openai"))]
const fn openai_factory() -> Option<ProviderFactory> {
    None
}

#[cfg(feature = "anthropic")]
const fn anthropic_factory() -> Option<ProviderFactory> {
    Some(build_anthropic_provider)
}
#[cfg(not(feature = "anthropic"))]
const fn anthropic_factory() -> Option<ProviderFactory> {
    None
}

#[cfg(feature = "openai-compat")]
const fn openai_compat_factory() -> Option<ProviderFactory> {
    Some(build_openai_compat_provider)
}
#[cfg(not(feature = "openai-compat"))]
const fn openai_compat_factory() -> Option<ProviderFactory> {
    None
}

#[cfg(feature = "openai-compat")]
const fn deepseek_responses_factory() -> Option<ProviderFactory> {
    Some(build_deepseek_responses_provider)
}
#[cfg(not(feature = "openai-compat"))]
const fn deepseek_responses_factory() -> Option<ProviderFactory> {
    None
}



/// Static extension factory discovered by `rcode-build` (`LLM-API-01`, `BLD-API-01`).
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(LlmProvidersExtension::new()?))
}

/// `ProviderRegistry` contributor for the `"llm_providers"` namespace (`LLM-API-01`).
pub struct LlmProvidersExtension {
    env: Arc<dyn EnvSource>,
}

#[derive(Default)]
struct ProviderRuntime {
    client: Mutex<Option<ProviderHttpClient>>,
    bindings: Mutex<Option<(Arc<BindingRegistry>, OwnerRegistration)>>,
    configured_owner: Mutex<Option<ConfiguredProviderOwner>>,
    catalog: Mutex<Option<Arc<CatalogProducer>>>,
    applied_config_version: Mutex<Option<u64>>,
}

impl LlmProvidersExtension {
    /// Production extension using process environment lookups.
    pub fn new() -> CoreResult<Self> {
        Self::with_env(Arc::new(SystemEnv))
    }

    /// Testable constructor with an injectable environment source (`CTR-INV-07`).
    pub fn with_env(env: Arc<dyn EnvSource>) -> CoreResult<Self> {
        Ok(Self { env })
    }

    fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn runtime(scope: &Scope) -> CoreResult<Arc<ProviderRuntime>> {
        scope.service::<ProviderRuntime>().ok_or_else(|| {
            CoreError::Config("llm_providers: provider owner is not initialized".to_string())
        })
    }

    fn catalog(runtime: &ProviderRuntime) -> CoreResult<Arc<CatalogProducer>> {
        Self::lock(&runtime.catalog)
            .as_ref()
            .map(Arc::clone)
            .ok_or_else(|| {
                CoreError::Config("llm_providers: model catalog owner is not initialized".to_string())
            })
    }

    fn provider_config(
        &self,
        runtime: &ProviderRuntime,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<Arc<LlmProvidersConfig>> {
        let (registry, owner) = {
            let bindings = Self::lock(&runtime.bindings);
            let Some((registry, owner)) = bindings.as_ref() else {
                return Err(CoreError::Config(
                    "llm_providers: configuration owner is not initialized".to_string(),
                ));
            };
            (Arc::clone(registry), owner.clone())
        };
        config_bindings::evaluate(&registry, &owner, snapshot)
    }

    fn client(&self, runtime: &ProviderRuntime) -> CoreResult<ProviderHttpClient> {
        let mut client = Self::lock(&runtime.client);
        if let Some(client) = client.as_ref() {
            return Ok(client.clone());
        }
        let created = build_http_client()?;
        *client = Some(created.clone());
        Ok(created)
    }

    fn build_plan(
        &self,
        runtime: &ProviderRuntime,
        config: &LlmProvidersConfig,
    ) -> CoreResult<Vec<BuiltProvider>> {
        if config.providers.is_empty() {
            return Ok(Vec::new());
        }
        let client = self.client(runtime)?;
        let mut entries: Vec<(&String, &ProviderEntryConfig)> = config.providers.iter().collect();
        entries.sort_by(|left, right| left.0.cmp(right.0));
        let mut planned = Vec::with_capacity(entries.len());
        for (provider_id, entry) in entries {
            planned.push(self.build_provider(&client, provider_id, entry)?);
        }
        Ok(planned)
    }

    fn build_provider(
        &self,
        client: &ProviderHttpClient,
        provider_id: &str,
        entry: &ProviderEntryConfig,
    ) -> CoreResult<BuiltProvider> {
        let descriptor = provider_kind_descriptor(&entry.kind).ok_or_else(|| {
            CoreError::Config(format!(
                "provider '{provider_id}': unsupported kind '{}'",
                entry.kind
            ))
        })?;
        let settings = provider_settings(provider_id, entry)?;
        let factory = descriptor.factory().ok_or_else(|| {
            CoreError::Config(format!(
                "provider '{provider_id}': kind '{}' is not enabled in this build",
                entry.kind
            ))
        })?;
        factory(
            client.clone(),
            provider_id,
            settings,
            Arc::clone(&self.env),
            entry.prompt_cache.clone(),
        )
    }

    fn apply_config(
        &self,
        runtime: &ProviderRuntime,
        config: &LlmProvidersConfig,
    ) -> CoreResult<()> {
        let mut ids: Vec<String> = config.providers.keys().cloned().collect();
        ids.sort();
        {
            let owner = Self::lock(&runtime.configured_owner);
            let owner = owner.as_ref().ok_or_else(configured_owner_missing)?;
            owner.validate_ids(&ids).map_err(|_| {
                CoreError::Config(
                    "llm_providers: configured provider ID conflicts with a reserved plugin ID"
                        .to_string(),
                )
            })?;
        }
        let built = self.build_plan(runtime, config)?;
        let catalog_bindings = built
            .iter()
            .map(|built| {
                let entry = config
                    .providers
                    .get(built.provider.id())
                    .expect("built provider came from configuration");
                CatalogProviderBinding::new(
                    Arc::clone(&built.provider),
                    built.discovery.clone(),
                    entry,
                )
            })
            .collect();
        let providers = built
            .into_iter()
            .map(|built| built.provider)
            .collect();
        {
            let owner = Self::lock(&runtime.configured_owner);
            let owner = owner.as_ref().ok_or_else(configured_owner_missing)?;
            owner.replace_all(providers)?;
        }
        Self::catalog(runtime)?.bind(catalog_bindings);
        Ok(())
    }


    fn refresh(&self, scope: &Scope) -> CoreResult<()> {
        let runtime = Self::runtime(scope)?;
        let snapshot = scope.config();
        let version = snapshot.version();
        if *Self::lock(&runtime.applied_config_version) == Some(version) {
            return Ok(());
        }
        let config = self.provider_config(&runtime, snapshot)?;
        self.apply_config(&runtime, &config)?;
        *Self::lock(&runtime.applied_config_version) = Some(version);
        Ok(())
    }
}

fn configured_owner_missing() -> CoreError {
    CoreError::Config("llm_providers: configured provider ownership is unavailable".to_string())
}

fn provider_settings(
    provider_id: &str,
    entry: &ProviderEntryConfig,
) -> CoreResult<ProviderSettings> {
    let descriptor = provider_kind_descriptor(&entry.kind).ok_or_else(|| {
        CoreError::Config(format!(
            "provider '{provider_id}': unsupported kind '{}'",
            entry.kind
        ))
    })?;
    if !descriptor.enabled() {
        return Err(CoreError::Config(format!(
            "provider '{provider_id}': kind '{}' is not enabled in this build",
            entry.kind
        )));
    }
    let base_url = entry
        .base_url
        .clone()
        .or_else(|| descriptor.default_base_url().map(str::to_string))
        .ok_or_else(|| {
            CoreError::Config(format!(
                "provider '{provider_id}': kind \"{}\" requires an explicit base_url",
                entry.kind
            ))
        })?;
    let env_name = entry
        .api_key_env
        .clone()
        .or_else(|| descriptor.default_api_key_env().map(str::to_string));
    let api_key = match (env_name, &entry.api_key) {
        (Some(env), Some(inline)) => Some(config::ApiKeySource::EnvThenSecret {
            env,
            secret: SecretString::from(inline.clone()),
        }),
        (Some(env), None) => Some(config::ApiKeySource::Env(env)),
        (None, Some(inline)) => Some(config::ApiKeySource::Secret(SecretString::from(
            inline.clone(),
        ))),
        (None, None) => None,
    };
    Ok(ProviderSettings {
        base_url,
        chat_protocol: entry.chat_protocol.clone(),
        thinking_source: entry.thinking_source.unwrap_or_default(),
        native_context_scope: entry.native_context_scope.clone(),
        api_key,
        default_timeout_ms: entry.default_timeout_ms,
        default_max_retries: entry.default_max_retries,
        extra_headers: entry.extra_headers.clone(),
    })
}

fn build_http_client() -> CoreResult<ProviderHttpClient> {
    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    {
        ObservedHttpClient::build(USER_AGENT).map_err(|error| {
            external(format!(
                "failed to build shared HTTP client: {}",
                error.without_url()
            ))
        })
    }
    #[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
    {
        reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .build()
            .map_err(|error| {
                external(format!(
                    "failed to build shared HTTP client: {}",
                    error.without_url()
                ))
            })
    }
}

#[cfg(feature = "openai")]
fn build_openai_provider(
    client: ProviderHttpClient,
    provider_id: &str,
    settings: ProviderSettings,
    env: Arc<dyn EnvSource>,
    prompt_cache: Option<PromptCacheConfig>,
) -> CoreResult<BuiltProvider> {
    let concrete = Arc::new(ResponsesProvider::with_client(
        client,
        provider_id,
        settings,
        ResponsesDialect::Openai,
        env,
        prompt_cache,
    )?);
    let discovery: BuiltinDiscoveryHandle = concrete.clone();
    let provider: Arc<dyn LlmProvider> = concrete;
    Ok(BuiltProvider { provider, discovery: Some(discovery) })
}

#[cfg(feature = "anthropic")]
fn build_anthropic_provider(
    client: ProviderHttpClient,
    provider_id: &str,
    settings: ProviderSettings,
    env: Arc<dyn EnvSource>,
    prompt_cache: Option<PromptCacheConfig>,
) -> CoreResult<BuiltProvider> {
    let concrete = Arc::new(AnthropicProvider::with_client(
        client,
        provider_id,
        settings,
        env,
        prompt_cache,
    )?);
    let discovery: BuiltinDiscoveryHandle = concrete.clone();
    let provider: Arc<dyn LlmProvider> = concrete;
    Ok(BuiltProvider { provider, discovery: Some(discovery) })
}

#[cfg(feature = "openai-compat")]
fn build_openai_compat_provider(
    client: ProviderHttpClient,
    provider_id: &str,
    settings: ProviderSettings,
    env: Arc<dyn EnvSource>,
    prompt_cache: Option<PromptCacheConfig>,
) -> CoreResult<BuiltProvider> {
    let concrete = Arc::new(OpenAiCompatProvider::with_client(
        client,
        provider_id,
        settings,
        env,
        prompt_cache,
    )?);
    let discovery: BuiltinDiscoveryHandle = concrete.clone();
    let provider: Arc<dyn LlmProvider> = concrete;
    Ok(BuiltProvider { provider, discovery: Some(discovery) })
}

#[cfg(feature = "openai-compat")]
fn build_deepseek_responses_provider(
    client: ProviderHttpClient,
    provider_id: &str,
    settings: ProviderSettings,
    env: Arc<dyn EnvSource>,
    prompt_cache: Option<PromptCacheConfig>,
) -> CoreResult<BuiltProvider> {
    let concrete = Arc::new(ResponsesProvider::with_client(
        client,
        provider_id,
        settings,
        ResponsesDialect::Deepseek,
        env,
        prompt_cache,
    )?);
    let discovery: BuiltinDiscoveryHandle = concrete.clone();
    let provider: Arc<dyn LlmProvider> = concrete;
    Ok(BuiltProvider { provider, discovery: Some(discovery) })
}
#[async_trait::async_trait]
impl Extension for LlmProvidersExtension {
    fn name(&self) -> &str {
        CONFIG_NAMESPACE
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &["config_loader"]
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        let Some(runtime) = scope.service::<ProviderRuntime>() else {
            return Ok(());
        };
        let catalog = Self::catalog(&runtime)?;
        match phase {
            QuiescePhase::StopIngress => {
                catalog.stop_automatic();
                Ok(())
            }
            QuiescePhase::DrainProducers => {
                catalog.seal_and_drain().await;
                Ok(())
            }
            QuiescePhase::DrainObservers => self.refresh(scope),
        }
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let runtime = scope.get_or_init_service(|| Arc::new(ProviderRuntime::default()));
        let (bindings, binding_owner) = config_bindings::register(scope)?;
        let registry = scope.get_or_init_service(|| Arc::new(ProviderRegistry::new(scope)));
        let configured_owner = registry.claim_configured_owner()?;
        let catalog = Arc::new(CatalogProducer::new(
            scope.clone(),
            Arc::clone(&registry),
        ));
        let producer: Arc<dyn ModelCatalogProducer> = catalog.clone();
        configured_owner.install_catalog(Arc::downgrade(&producer))?;
        *Self::lock(&runtime.catalog) = Some(catalog);
        *Self::lock(&runtime.configured_owner) = Some(configured_owner);
        *Self::lock(&runtime.bindings) =
            Some((Arc::clone(&bindings), binding_owner.clone()));

        let validation_runtime = Arc::clone(&runtime);
        scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
            validate_hook(
                payload,
                Arc::clone(&bindings),
                binding_owner.clone(),
                Arc::clone(&validation_runtime),
            )
        })?;
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        self.refresh(scope)
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let runtime = Self::runtime(&scope)?;
        let catalog = Self::catalog(&runtime)?;
        let mut receiver = scope
            .event_bus()
            .subscribe(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?;
        match self.refresh(&scope) {
            Ok(()) => catalog.schedule_automatic(&scope),
            Err(error) => tracing::warn!(
                %error,
                "llm_providers: failed to reconcile providers after run started"
            ),
        }
        loop {
            let deadline = catalog.next_automatic_deadline();
            tokio::select! {
                _ = scope.cancellation().cancelled() => return Ok(()),
                _ = scope.shutdown_signal().cancelled() => {
                    catalog.stop_automatic();
                    return Ok(());
                }
                _ = async {
                    if let Some(deadline) = deadline {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        futures_util::future::pending::<()>().await;
                    }
                } => catalog.schedule_automatic(&scope),
                _ = catalog.wait_schedule_changed() => catalog.schedule_automatic(&scope),
                event = receiver.recv() => match event {
                    None => return Ok(()),
                    Some(_) => match self.refresh(&scope) {
                        Ok(()) => catalog.schedule_automatic(&scope),
                        Err(error) => tracing::warn!(
                            %error,
                            "llm_providers: failed to refresh providers after config reload"
                        ),
                    },
                }
            }
        }
    }

    async fn shutdown(&self, scope: &Scope) -> CoreResult<()> {
        let Some(runtime) = scope.service::<ProviderRuntime>() else {
            return Ok(());
        };
        let catalog = Self::catalog(&runtime)?;
        catalog.stop_automatic();
        catalog.seal_and_drain().await;
        let result = {
            let owner = Self::lock(&runtime.configured_owner);
            match owner.as_ref() {
                Some(owner) => owner.replace_all(Vec::new()),
                None => Ok(()),
            }
        };
        *Self::lock(&runtime.catalog) = None;
        result
    }
}

/// Validates the exact candidate without activating or mutating provider registrations.
fn validate_hook<'a>(
    payload: &'a mut ConfigValidationPayload,
    registry: Arc<BindingRegistry>,
    owner: OwnerRegistration,
    runtime: Arc<ProviderRuntime>,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let graph = match registry.verify() {
            Ok(graph) => graph,
            Err(error) => {
                payload.rejection_reason = Some(error.to_string());
                return Ok(HookOutcome::ShortCircuit);
            }
        };
        let config = match config_bindings::evaluate_verified(
            &owner,
            &graph,
            Arc::clone(&payload.candidate),
        ) {
            Ok(config) => config,
            Err(_) => {
                payload.rejection_reason =
                    Some("llm_providers: invalid configuration".to_string());
                return Ok(HookOutcome::ShortCircuit);
            }
        };
        if let Err(reason) = validate_config(&config) {
            payload.rejection_reason = Some(format!("{CONFIG_NAMESPACE}: {reason}"));
            return Ok(HookOutcome::ShortCircuit);
        }
        let mut ids: Vec<String> = config.providers.keys().cloned().collect();
        ids.sort();
        let configured_owner = LlmProvidersExtension::lock(&runtime.configured_owner);
        let Some(configured_owner) = configured_owner.as_ref() else {
            payload.rejection_reason =
                Some("llm_providers: configured provider ownership is unavailable".to_string());
            return Ok(HookOutcome::ShortCircuit);
        };
        if configured_owner.validate_ids(&ids).is_err() {
            payload.rejection_reason = Some(
                "llm_providers: configured provider ID conflicts with a reserved plugin ID"
                    .to_string(),
            );
            return Ok(HookOutcome::ShortCircuit);
        }
        Ok(HookOutcome::Continue)
    })
}


/// `User-Agent` for provider HTTP requests.
#[allow(dead_code)]
pub(crate) const USER_AGENT: &str = concat!("rcode-llm-providers/", env!("CARGO_PKG_VERSION"));

/// Structured provider error without leaking credentials (`CTR-ERR-01`, `LLM-EXC-03`).
#[allow(dead_code)]
pub(crate) fn external(message: impl Into<String>) -> CoreError {
    CoreError::External {
        extension: EXTENSION_NAME.to_string(),
        message: message.into(),
    }
}

/// Current wall-clock milliseconds for assembled `DialogMessage` timestamps.
#[allow(dead_code)]
pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::{provider_kind_descriptor, provider_settings, LlmProvidersExtension};
    use crate::config::{ApiKeySource, EnvSource, ProviderEntryConfig};
    #[cfg(feature = "openai")]
    use crate::config::ThinkingSource;
    use rcode_core::{
        ConfigDocument, ConfigValidationPayload, Extension, HookOutcome, Scope,
        HOOK_CONFIG_VALIDATE,
    };
    use rcode_protocol::ProviderRegistry;
    use std::sync::Arc;

    struct EmptyEnv;

    impl EnvSource for EmptyEnv {
        fn get(&self, _name: &str) -> Option<String> {
            panic!("provider environment is only read at request time")
        }
    }

    fn openai_entry() -> ProviderEntryConfig {
        ProviderEntryConfig {
            kind: "openai".to_string(),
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
            extra_headers: Default::default(),
        }
    }

    #[cfg(feature = "openai")]
    #[test]
    fn same_kind_entries_share_static_endpoint_and_environment_defaults() {
        assert_eq!(
            provider_kind_descriptor("openai")
                .expect("static OpenAI descriptor")
                .feature(),
            "openai"
        );
        let first = provider_settings("first", &openai_entry()).expect("first settings");
        let second = provider_settings("second", &openai_entry()).expect("second settings");
        assert_eq!(first.base_url, "https://api.openai.com/v1");
        assert_eq!(first.base_url, second.base_url);
        assert_eq!(
            first.api_key.as_ref().and_then(ApiKeySource::env_name),
            Some("OPENAI_API_KEY")
        );
        assert_eq!(
            first.api_key.as_ref().and_then(ApiKeySource::env_name),
            second.api_key.as_ref().and_then(ApiKeySource::env_name)
        );
    }

    #[cfg(feature = "openai")]
    #[test]
    fn provider_thinking_source_is_resolved_per_settings_snapshot() {
        let live_first = provider_settings("live", &openai_entry()).expect("default settings");
        let mut summary_entry = openai_entry();
        summary_entry.thinking_source = Some(ThinkingSource::PreferSummary);
        let prefer_summary =
            provider_settings("summary", &summary_entry).expect("configured settings");

        assert_eq!(live_first.thinking_source, ThinkingSource::LiveFirst);
        assert_eq!(
            prefer_summary.thinking_source,
            ThinkingSource::PreferSummary
        );
    }

    #[cfg(feature = "openai")]
    #[tokio::test]
    async fn invalid_startup_configuration_never_constructs_http_client() {
        let mut document = ConfigDocument::new();
        document.insert(
            super::CONFIG_NAMESPACE.to_string(),
            serde_json::json!({
                "providers": {
                    "broken": { "kind": "openai", "base_url": "not a url" }
                }
            }),
        );
        let scope = Scope::new_root(document);
        let extension = LlmProvidersExtension::with_env(Arc::new(EmptyEnv))
            .expect("construct extension");
        extension.init(&scope).await.expect("initialize extension");

        let snapshot = scope.config();
        let mut payload = ConfigValidationPayload {
            current: Arc::clone(&snapshot),
            candidate: snapshot,
            changed_sections: vec![super::CONFIG_NAMESPACE.to_string()],
            rejection_reason: None,
        };
        assert_eq!(
            scope
                .hooks()
                .trigger(&HOOK_CONFIG_VALIDATE, &scope, &mut payload)
                .await
                .expect("validation returns a fixed rejection"),
            HookOutcome::ShortCircuit
        );
        assert!(
            payload
                .rejection_reason
                .as_deref()
                .is_some_and(|reason| reason.contains("base_url"))
        );
        assert!(LlmProvidersExtension::lock(
            &scope
                .service::<super::ProviderRuntime>()
                .expect("provider runtime")
                .client
        )
        .is_none());
        assert!(
            scope
                .service::<ProviderRegistry>()
                .expect("provider registry")
                .list()
                .is_empty()
        );
    }
}
