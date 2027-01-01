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
mod native_append;
mod catalog;
mod commands;
mod usage;
mod config_bindings;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
mod images;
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
mod volatile_tail;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
mod native_scope;
#[cfg(feature = "anthropic")]
mod turn_injection;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
use transport::ObservedHttpClient;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
use native_scope::NativeKey;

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
use config::{diagnose_invalid_section, validate_config};
use rcode_config_contract::{BindingRegistry, OwnerRegistration};
use rcode_core::{
    BoxFuture, ConfigDiagnostic, ConfigReloadedEvent, ConfigSnapshot,
    ConfigValidationPayload, CoreError, CoreResult, EventReceiver, Extension, HookOutcome,
    QuiescePhase, Scope, ScopeFilter, HOOK_CONFIG_VALIDATE, TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::{ProviderDeclaration, ProviderOwner, LlmProvider, ModelCatalogProducer, ProviderRegistry};
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
use rcode_protocol::NativeContinuationDialect;
use secrecy::SecretString;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::{Arc, Mutex, MutexGuard};
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Configuration namespace owned by this extension (`LLM-API-02`).
pub const CONFIG_NAMESPACE: &str = "llm_providers";

const EXTENSION_NAME: &str = "rcode-llm-providers";

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
type ProviderHttpClient = ObservedHttpClient;
#[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
type ProviderHttpClient = reqwest::Client;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
type NativeSeed = Option<Arc<NativeKey>>;
#[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
type NativeSeed = ();


type ProviderFactory = fn(
    ProviderHttpClient,
    &str,
    ProviderSettings,
    Arc<dyn EnvSource>,
    Option<PromptCacheConfig>,
    NativeSeed,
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
    protocol: &'static str,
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

    pub(crate) const fn protocol(&self) -> &'static str {
        self.protocol
    }

    pub(crate) const fn chat_protocols(&self) -> &'static [&'static str] {
        self.chat_protocols
    }

    pub(crate) fn supports_thinking_source(&self) -> bool {
        matches!(self.kind, "openai")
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

    pub(crate) fn supports_chat_protocol(&self) -> bool {
        !self.chat_protocols.is_empty()
    }

    pub(crate) fn supports_chat_protocol_value(&self, value: &str) -> bool {
        self.chat_protocols.contains(&value)
    }

    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    fn native_dialect(&self, entry: &ProviderEntryConfig) -> Option<NativeContinuationDialect> {
        if !self.enabled {
            return None;
        }
        match self.kind {
            "openai" => Some(NativeContinuationDialect::OpenaiResponses),
            "anthropic" => Some(NativeContinuationDialect::AnthropicMessages),
            "deepseek_responses" => Some(NativeContinuationDialect::DeepseekResponses),
            "openai_compat" => match entry.chat_protocol.as_deref().unwrap_or("generic") {
                "deepseek" => Some(NativeContinuationDialect::DeepseekChat),
                "kimi" => Some(NativeContinuationDialect::KimiChat),
                _ => None,
            },
            _ => None,
        }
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
        protocol: "OpenAI Responses API",
        endpoint: EndpointRequirement::BuiltInDefault("https://api.openai.com/v1"),
        default_api_key_env: Some("OPENAI_API_KEY"),
        feature: "openai",
        enabled: cfg!(feature = "openai"),
        chat_protocols: NO_CHAT_PROTOCOLS,
        factory: openai_factory(),
    },
    ProviderKindDescriptor {
        kind: "anthropic",
        protocol: "Anthropic Messages API",
        endpoint: EndpointRequirement::BuiltInDefault("https://api.anthropic.com/v1"),
        default_api_key_env: Some("ANTHROPIC_API_KEY"),
        feature: "anthropic",
        enabled: cfg!(feature = "anthropic"),
        chat_protocols: NO_CHAT_PROTOCOLS,
        factory: anthropic_factory(),
    },
    ProviderKindDescriptor {
        kind: "openai_compat",
        protocol: "OpenAI-compatible Chat Completions",
        endpoint: EndpointRequirement::Explicit,
        default_api_key_env: None,
        feature: "openai-compat",
        enabled: cfg!(feature = "openai-compat"),
        chat_protocols: OPENAI_COMPAT_PROTOCOLS,
        factory: openai_compat_factory(),
    },
    ProviderKindDescriptor {
        kind: "deepseek_responses",
        protocol: "DeepSeek Responses API",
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

pub(crate) fn provider_kind_descriptors() -> &'static [ProviderKindDescriptor] {
    PROVIDER_KIND_DESCRIPTORS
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
    configured_owner: Mutex<Option<ProviderOwner>>,
    registry: Mutex<Option<Arc<ProviderRegistry>>>,
    catalog: Mutex<Option<Arc<CatalogProducer>>>,
    applied_config_version: Mutex<Option<u64>>,
    config_publication_lock: Mutex<()>,
    env: Mutex<Option<Arc<dyn EnvSource>>>,
    pre_run_config_reloads: Mutex<Option<EventReceiver<ConfigReloadedEvent>>>,
    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    native_key: tokio::sync::OnceCell<Arc<NativeKey>>,
    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    native_activation_pending: AtomicBool,
    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    native_activation_attempt_version: Mutex<Option<u64>>,
    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    native_activation_lock: tokio::sync::Mutex<()>,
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

    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    async fn native_key(
        &self,
        scope: &Scope,
        runtime: &ProviderRuntime,
        config: &LlmProvidersConfig,
    ) -> CoreResult<NativeSeed> {
        let needed = config.providers.values().any(|entry| {
            provider_kind_descriptor(&entry.kind)
                .and_then(|descriptor| descriptor.native_dialect(entry))
                .is_some()
                && entry.native_context_scope.is_none()
        });
        if !needed {
            return Ok(None);
        }

        let key = runtime
            .native_key
            .get_or_try_init(|| async {
                match scope.service::<dyn rcode_vault_contract::Vault>() {
                    Some(vault) => NativeKey::load_or_create(vault.as_ref()).await,
                    None => NativeKey::ephemeral(),
                }
            })
            .await?;
        Ok(Some(Arc::clone(key)))
    }

    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    async fn native_key_with_reload_reconciliation(
        &self,
        scope: &Scope,
        runtime: &ProviderRuntime,
        config: &LlmProvidersConfig,
        version: u64,
        mut reloads: EventReceiver<ConfigReloadedEvent>,
    ) -> CoreResult<NativeSeed> {
        let load = self.native_key(scope, runtime, config);
        tokio::pin!(load);
        let mut reloads_open = true;
        let mut reconciled_version = version;
        loop {
            tokio::select! {
                result = &mut load => return result,
                event = reloads.recv(), if reloads_open => match event {
                    None => reloads_open = false,
                    Some(event) => {
                        if event.payload.changed_sections.iter().any(|section| section == CONFIG_NAMESPACE) {
                            let snapshot = scope.config();
                            let current_version = snapshot.version();
                            if current_version != reconciled_version {
                                let current_config = self.provider_config(runtime, snapshot)?;
                                let skip_automatic_native = config_requires_native_key(&current_config);
                                let native_key = runtime.native_key.get().cloned();
                                self.install_config_if_current(
                                    scope,
                                    runtime,
                                    &current_config,
                                    current_version,
                                    native_key,
                                    skip_automatic_native,
                                )?;
                                if scope.config().version() == current_version {
                                    reconciled_version = current_version;
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    fn build_plan(
        &self,
        runtime: &ProviderRuntime,
        config: &LlmProvidersConfig,
        native_key: NativeSeed,
        skip_automatic_native: bool,
    ) -> CoreResult<Vec<BuiltProvider>> {
        if config.providers.is_empty() {
            return Ok(Vec::new());
        }
        let mut entries: Vec<(&String, &ProviderEntryConfig)> = config.providers.iter().collect();
        entries.sort_by(|left, right| left.0.cmp(right.0));
        if skip_automatic_native {
            entries.retain(|(_, entry)| !requires_native_key(entry));
        }
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let client = self.client(runtime)?;
        let mut planned = Vec::with_capacity(entries.len());
        for (provider_id, entry) in entries {
            let registry = Self::lock(&runtime.registry).as_ref().cloned().ok_or_else(configured_owner_missing)?;
            if let Some(provider) = registry.get(provider_id) {
                let discovery = Self::catalog(runtime)?.discovery_for(provider_id, &provider);
                planned.push(BuiltProvider { provider, discovery });
            } else {
                planned.push(self.build_provider(&client, provider_id, entry, native_key.clone())?);
            }
        }
        Ok(planned)
    }

    fn build_provider(
        &self,
        client: &ProviderHttpClient,
        provider_id: &str,
        entry: &ProviderEntryConfig,
        native_key: NativeSeed,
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
            native_key,
        )
    }

    fn install_config(
        &self,
        runtime: &ProviderRuntime,
        config: &LlmProvidersConfig,
        generation: u64,
        native_key: NativeSeed,
        skip_automatic_native: bool,
    ) -> CoreResult<()> {
        let built = self.build_plan(runtime, config, native_key, skip_automatic_native)?;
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
            owner.replace_all(generation, providers)?;
        }
        Self::catalog(runtime)?.bind(catalog_bindings);
        Ok(())
    }

    fn install_config_if_current(
        &self,
        scope: &Scope,
        runtime: &ProviderRuntime,
        config: &LlmProvidersConfig,
        version: u64,
        native_key: NativeSeed,
        skip_automatic_native: bool,
    ) -> CoreResult<()> {
        let _publication = Self::lock(&runtime.config_publication_lock);
        if scope.config().version() != version {
            return Ok(());
        }
        let registry = Self::lock(&runtime.registry).as_ref().cloned().ok_or_else(configured_owner_missing)?;
        if registry.generation() != version {
            return Ok(());
        }
        match self.install_config(runtime, config, version, native_key, skip_automatic_native) {
            Err(_) if registry.generation() != version => Ok(()),
            result => result,
        }
    }

    async fn apply_config(
        &self,
        scope: &Scope,
        runtime: &ProviderRuntime,
        config: &LlmProvidersConfig,
        version: u64,
        _retry_pending: bool,
        _manual_retry: bool,
    ) -> CoreResult<()> {

        #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
        if config_requires_native_key(config) {
            if let Some(native_key) = runtime.native_key.get() {
                return self.install_config_if_current(
                    scope,
                    runtime,
                    config,
                    version,
                    Some(Arc::clone(native_key)),
                    false,
                );
            }

            if scope.service::<dyn rcode_vault_contract::Vault>().is_some() {
                let reloads = scope
                    .event_bus()
                    .subscribe(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?;
                let already_applied =
                    *Self::lock(&runtime.applied_config_version) == Some(version);
                if !already_applied {
                    self.install_config_if_current(
                        scope,
                        runtime,
                        config,
                        version,
                        None,
                        true,
                    )?;
                }

                let _activation = runtime.native_activation_lock.lock().await;
                if let Some(native_key) = runtime.native_key.get() {
                    return self.install_config_if_current(
                        scope,
                        runtime,
                        config,
                        version,
                        Some(Arc::clone(native_key)),
                        false,
                    );
                }
                if runtime.native_activation_pending.load(Ordering::Acquire) {
                    if !_retry_pending {
                        return Ok(());
                    }
                    if !_manual_retry
                        && *Self::lock(&runtime.native_activation_attempt_version) == Some(version)
                    {
                        return Ok(());
                    }
                }
                if scope.config().version() != version {
                    return Ok(());
                }

                runtime
                    .native_activation_pending
                    .store(true, Ordering::Release);
                *Self::lock(&runtime.native_activation_attempt_version) = Some(version);
                return match self
                    .native_key_with_reload_reconciliation(
                        scope,
                        runtime,
                        config,
                        version,
                        reloads,
                    )
                    .await
                {
                    Ok(Some(native_key)) => {
                        runtime
                            .native_activation_pending
                            .store(false, Ordering::Release);
                        self.install_config_if_current(
                            scope,
                            runtime,
                            config,
                            version,
                            Some(native_key),
                            false,
                        )
                    }
                    Ok(None) => unreachable!("automatic native providers require a native key"),
                    Err(_) => {
                        tracing::warn!(
                            "llm_providers: automatic native identity activation is pending; \
                             unlock or repair Vault, then run /model refresh"
                        );
                        Ok(())
                    }
                }
            } else {
                let native_key = self.native_key(scope, runtime, config).await?;
                return self.install_config_if_current(
                    scope,
                    runtime,
                    config,
                    version,
                    native_key,
                    false,
                );
            }
        }

        if scope.config().version() != version {
            return Ok(());
        }
        #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
        let native_key = None;
        #[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
        let native_key = ();
        self.install_config_if_current(scope, runtime, config, version, native_key, false)
    }

    async fn refresh(&self, scope: &Scope) -> CoreResult<()> {
        self.refresh_with_retry(scope, false, false).await
    }

    async fn refresh_with_retry(
        &self,
        scope: &Scope,
        retry_pending: bool,
        manual_retry: bool,
    ) -> CoreResult<()> {
        let runtime = Self::runtime(scope)?;
        let mut retry_pending = retry_pending;
        let mut manual_retry = manual_retry;
        loop {
            let snapshot = scope.config();
            let version = snapshot.version();
            let already_applied =
                *Self::lock(&runtime.applied_config_version) == Some(version);
            if already_applied && !retry_pending {
                return Ok(());
            }
            let config = self.provider_config(&runtime, snapshot)?;
            #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
            if already_applied && !config_requires_native_key(&config) {
                return Ok(());
            }
            self.apply_config(
                scope,
                &runtime,
                &config,
                version,
                retry_pending,
                manual_retry,
            )
            .await?;
            if scope.config().version() != version {
                retry_pending = false;
                manual_retry = false;
                continue;
            }
            *Self::lock(&runtime.applied_config_version) = Some(version);
            return Ok(());
        }
    }

    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    async fn retry_pending(&self, scope: &Scope, runtime: &ProviderRuntime) -> CoreResult<()> {
        let mut retry_key = true;
        let mut manual_retry = true;
        loop {
            let snapshot = scope.config();
            let version = snapshot.version();
            let config = self.provider_config(runtime, snapshot)?;
            let already_applied =
                *Self::lock(&runtime.applied_config_version) == Some(version);
            if already_applied && !config_requires_native_key(&config) {
                return Ok(());
            }
            self.apply_config(
                scope,
                runtime,
                &config,
                version,
                retry_key,
                manual_retry,
            )
            .await?;
            if scope.config().version() == version {
                *Self::lock(&runtime.applied_config_version) = Some(version);
                return Ok(());
            }
            retry_key = false;
            manual_retry = false;
        }
    }
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
fn requires_native_key(entry: &ProviderEntryConfig) -> bool {
    entry.native_context_scope.is_none()
        && provider_kind_descriptor(&entry.kind)
            .and_then(|descriptor| descriptor.native_dialect(entry))
            .is_some()
}

#[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
fn requires_native_key(_entry: &ProviderEntryConfig) -> bool {
    false
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
fn config_requires_native_key(config: &LlmProvidersConfig) -> bool {
    config.providers.values().any(requires_native_key)
}

fn retry_pending_after_provider_change(runtime: &ProviderRuntime, version: u64) -> bool {
    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    {
        runtime.native_activation_pending.load(Ordering::Acquire)
            && *LlmProvidersExtension::lock(&runtime.native_activation_attempt_version)
                != Some(version)
    }
    #[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
    {
        let _ = (runtime, version);
        false
    }
}

pub(crate) async fn retry_pending_activation(scope: &Scope) -> CoreResult<()> {
    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    {
        if !scope.config_store().is_startup_frozen() {
            return Ok(());
        }
        let Some(runtime) = scope.service::<ProviderRuntime>() else {
            return Ok(());
        };
        if !runtime.native_activation_pending.load(Ordering::Acquire) {
            return Ok(());
        }
        let env = LlmProvidersExtension::lock(&runtime.env)
            .as_ref()
            .map(Arc::clone)
            .ok_or_else(|| {
                CoreError::Config("llm_providers: provider environment is unavailable".to_string())
            })?;
        LlmProvidersExtension { env }
            .retry_pending(scope, &runtime)
            .await
    }
    #[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
    {
        let _ = scope;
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
        native_tool_append: entry.native_tool_append,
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
    native_key: NativeSeed,
) -> CoreResult<BuiltProvider> {
    let concrete = Arc::new(ResponsesProvider::with_client(
        client,
        provider_id,
        settings,
        ResponsesDialect::Openai,
        env,
        prompt_cache,
        native_key,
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
    native_key: NativeSeed,
) -> CoreResult<BuiltProvider> {
    let concrete = Arc::new(AnthropicProvider::with_client(
        client,
        provider_id,
        settings,
        env,
        prompt_cache,
        native_key,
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
    native_key: NativeSeed,
) -> CoreResult<BuiltProvider> {
    let concrete = Arc::new(OpenAiCompatProvider::with_client(
        client,
        provider_id,
        settings,
        env,
        prompt_cache,
        native_key,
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
    native_key: NativeSeed,
) -> CoreResult<BuiltProvider> {
    let concrete = Arc::new(ResponsesProvider::with_client(
        client,
        provider_id,
        settings,
        ResponsesDialect::Deepseek,
        env,
        prompt_cache,
        native_key,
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
            QuiescePhase::DrainObservers => self.refresh(scope).await,
        }
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        commands::register(scope)?;
        let runtime = scope.get_or_init_service(|| Arc::new(ProviderRuntime::default()));
        *Self::lock(&runtime.env) = Some(Arc::clone(&self.env));
        *Self::lock(&runtime.pre_run_config_reloads) = Some(
            scope
                .event_bus()
                .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?,
        );
        let (bindings, binding_owner) = config_bindings::register(scope)?;
        let registry = scope.get_or_init_service(|| Arc::new(ProviderRegistry::new(scope)));
        let identities = std::collections::hash_map::RandomState::new();
        let declaration = ProviderDeclaration::physical(move |snapshot| {
            let config = config::resolve_section_value(snapshot.raw_section(CONFIG_NAMESPACE))?;
            let mut result = Vec::with_capacity(config.providers.len());
            for (id, entry) in config.providers {
                let value = serde_json::to_value(entry).map_err(|_| CoreError::Config(
                    "llm_providers: unable to evaluate provider identity".to_string(),
                ))?;
                let mut hasher = identities.build_hasher();
                value.to_string().hash(&mut hasher);
                result.push((id, format!("{:016x}", hasher.finish())));
            }
            Ok(result)
        });
        let configured_owner = registry.claim_owner(CONFIG_NAMESPACE, declaration)?;
        usage::install(scope, &registry)?;
        *Self::lock(&runtime.registry) = Some(Arc::clone(&registry));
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

        config_bindings::register_presentation_hook(scope, binding_owner.clone())?;

        scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
            validate_hook(payload, Arc::clone(&bindings), binding_owner.clone())
        })?;
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let runtime = Self::runtime(scope)?;
        let registry = Self::lock(&runtime.registry).as_ref().cloned().ok_or_else(configured_owner_missing)?;
        registry.publish_initial()?;
        self.refresh(scope).await
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let runtime = Self::runtime(&scope)?;
        let catalog = Self::catalog(&runtime)?;
        let _registry_watch = catalog.watch_registry();
        let mut receiver = scope
            .event_bus()
            .subscribe(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?;
        let provider_config_changed = Self::lock(&runtime.pre_run_config_reloads)
            .take()
            .and_then(|mut receiver| receiver.drain_observer_snapshot())
            .is_some_and(|events| {
                events.iter().any(|event| {
                    event
                        .payload
                        .changed_sections
                        .iter()
                        .any(|section| section == CONFIG_NAMESPACE)
                })
            });
        let retry_pending = provider_config_changed
            && retry_pending_after_provider_change(&runtime, scope.config().version());
        if let Err(error) = self
            .refresh_with_retry(&scope, retry_pending, false)
            .await
        {
            tracing::warn!(
                error = %error.diagnostic(),
                "llm_providers: failed to reconcile providers after run started"
            );
        }
        catalog.schedule_automatic(&scope);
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
                    Some(event) => {
                        let provider_config_changed = event
                            .payload
                            .changed_sections
                            .iter()
                            .any(|section| section == CONFIG_NAMESPACE);
                        let retry_pending = provider_config_changed
                            && retry_pending_after_provider_change(
                                &runtime,
                                scope.config().version(),
                            );
                        if let Err(error) = self.refresh_with_retry(&scope, retry_pending, false).await {
                            tracing::warn!(
                                error = %error.diagnostic(),
                                "llm_providers: failed to refresh providers after config reload"
                            );
                        }
                        catalog.schedule_automatic(&scope);
                    }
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
        Self::lock(&runtime.pre_run_config_reloads).take();
        let result = {
            let owner = Self::lock(&runtime.configured_owner);
            match owner.as_ref() {
                Some(owner) => {
                    let registry = Self::lock(&runtime.registry);
                    owner.replace_all(registry.as_ref().ok_or_else(configured_owner_missing)?.generation(), Vec::new())
                },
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
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let graph = match registry.verify() {
            Ok(graph) => graph,
            Err(error) => {
                payload.rejection_reason = Some(error.diagnostic(CONFIG_NAMESPACE));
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
                let diagnostic = diagnose_invalid_section(
                    payload.candidate.raw_section(CONFIG_NAMESPACE),
                )
                .unwrap_or_else(|| {
                    ConfigDiagnostic::new(
                        CONFIG_NAMESPACE,
                        "",
                        "evaluation_failed",
                        "check the llm_providers configuration binding declaration",
                    )
                });
                payload.rejection_reason = Some(diagnostic);
                return Ok(HookOutcome::ShortCircuit);
            }
        };
        if let Err(diagnostic) = validate_config(&config) {
            payload.rejection_reason = Some(diagnostic);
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

#[cfg(all(test, feature = "openai"))]
mod tests {
    use super::{provider_kind_descriptor, provider_settings, LlmProvidersExtension};
    use crate::config::{ApiKeySource, EnvSource, ProviderEntryConfig};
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
            native_tool_append: false,
        }
    }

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
        let diagnostic = payload
            .rejection_reason
            .expect("validation rejection must include a diagnostic");
        assert_eq!(diagnostic.owner(), "llm_providers");
        assert_eq!(diagnostic.field(), "base_url");
        assert_eq!(diagnostic.code(), "invalid_url");
        assert!(!diagnostic.guidance().is_empty());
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
