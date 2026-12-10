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
    ProviderSettings, SystemEnv,
};
#[cfg(feature = "openai-compat")]
pub use openai::OpenAiCompatProvider;
#[cfg(any(feature = "openai", feature = "openai-compat"))]
pub use responses::{ResponsesDialect, ResponsesProvider};

use config::{
    default_api_key_env, default_base_url, kind_enabled, load_config, resolve_section,
    validate_config,
};
use rcode_core::{
    BoxFuture, CheckpointParticipation, ConfigValidationPayload, CoreError, CoreResult, Extension,
    HookOutcome, QuiescePhase, Scope, ScopeFilter, HOOK_CONFIG_VALIDATE, TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::{LlmProvider, ProviderRegistry};
use secrecy::SecretString;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

/// Configuration namespace owned by this extension (`LLM-API-02`).
pub const CONFIG_NAMESPACE: &str = "llm_providers";

const EXTENSION_NAME: &str = "rcode-llm-providers";


/// Static extension factory discovered by `rcode-build` (`LLM-API-01`, `BLD-API-01`).
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(LlmProvidersExtension::new()?))
}

/// `ProviderRegistry` contributor for the `"llm_providers"` namespace (`LLM-API-01`).
pub struct LlmProvidersExtension {
    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    client: ObservedHttpClient,
    #[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
    client: reqwest::Client,
    env: Arc<dyn EnvSource>,
    /// Providers this extension currently owns, used to remove only its own registrations.
    owned: Mutex<HashMap<String, Arc<dyn LlmProvider>>>,
}

impl LlmProvidersExtension {
    /// Production extension using process environment lookups.
    pub fn new() -> CoreResult<Self> {
        Self::with_env(Arc::new(SystemEnv))
    }

    /// Testable constructor with an injectable environment source (`CTR-INV-07`).
    pub fn with_env(env: Arc<dyn EnvSource>) -> CoreResult<Self> {
        #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
        let client = ObservedHttpClient::build(USER_AGENT).map_err(|error| {
            external(format!(
                "failed to build shared HTTP client: {}",
                error.without_url()
            ))
        })?;
        #[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
        let client = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .build()
            .map_err(|error| {
                external(format!(
                    "failed to build shared HTTP client: {}",
                    error.without_url()
                ))
            })?;
        Ok(Self {
            client,
            env,
            owned: Mutex::new(HashMap::new()),
        })
    }

    fn owned(&self) -> MutexGuard<'_, HashMap<String, Arc<dyn LlmProvider>>> {
        self.owned
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn build_plan(
        &self,
        config: &LlmProvidersConfig,
    ) -> CoreResult<Vec<(String, Arc<dyn LlmProvider>)>> {
        let mut entries: Vec<(&String, &ProviderEntryConfig)> = config.providers.iter().collect();
        entries.sort_by(|left, right| left.0.cmp(right.0));
        let mut planned = Vec::with_capacity(entries.len());
        for (provider_id, entry) in entries {
            planned.push((provider_id.clone(), self.build_provider(provider_id, entry)?));
        }
        Ok(planned)
    }

    fn build_provider(
        &self,
        provider_id: &str,
        entry: &ProviderEntryConfig,
    ) -> CoreResult<Arc<dyn LlmProvider>> {
        if !kind_enabled(&entry.kind) {
            return Err(CoreError::Config(format!(
                "provider '{provider_id}': kind '{}' is not enabled in this build",
                entry.kind
            )));
        }
        let base_url = entry
            .base_url
            .clone()
            .or_else(|| default_base_url(&entry.kind).map(str::to_string))
            .ok_or_else(|| {
                CoreError::Config(format!(
                    "provider '{provider_id}': kind \"{}\" requires an explicit base_url",
                    entry.kind
                ))
            })?;
        let env_name = entry
            .api_key_env
            .clone()
            .or_else(|| default_api_key_env(&entry.kind).map(str::to_string));
        let api_key = match (env_name, &entry.api_key) {
            (Some(env), Some(inline)) => Some(ApiKeySource::EnvThenSecret {
                env,
                secret: SecretString::from(inline.clone()),
            }),
            (Some(env), None) => Some(ApiKeySource::Env(env)),
            (None, Some(inline)) => Some(ApiKeySource::Secret(SecretString::from(inline.clone()))),
            (None, None) => None,
        };
        let settings = ProviderSettings {
            base_url,
            chat_protocol: entry.chat_protocol.clone(),
            native_context_scope: entry.native_context_scope.clone(),
            api_key,
            default_timeout_ms: entry.default_timeout_ms,
            default_max_retries: entry.default_max_retries,
            extra_headers: entry.extra_headers.clone(),
        };
        let env = Arc::clone(&self.env);
        let prompt_cache = entry.prompt_cache.clone();
        match entry.kind.as_str() {
            #[cfg(feature = "openai")]
            "openai" => Ok(Arc::new(ResponsesProvider::with_client(
                self.client.clone(),
                provider_id,
                settings,
                ResponsesDialect::Openai,
                env,
                prompt_cache,
            )?)),
            #[cfg(feature = "openai-compat")]
            "openai_compat" => Ok(Arc::new(OpenAiCompatProvider::with_client(
                self.client.clone(),
                provider_id,
                settings,
                env,
                prompt_cache,
            )?)),
            #[cfg(feature = "openai-compat")]
            "deepseek_responses" => Ok(Arc::new(ResponsesProvider::with_client(
                self.client.clone(),
                provider_id,
                settings,
                ResponsesDialect::Deepseek,
                env,
                prompt_cache,
            )?)),
            #[cfg(feature = "anthropic")]
            "anthropic" => Ok(Arc::new(AnthropicProvider::with_client(
                self.client.clone(),
                provider_id,
                settings,
                env,
                prompt_cache,
            )?)),
            other => Err(CoreError::Config(format!(
                "provider '{provider_id}': unsupported kind '{other}'"
            ))),
        }
    }

    /// Rebuilds the configured provider set and applies it without dropping in-flight handles.
    fn refresh(&self, scope: &Scope) -> CoreResult<()> {
        let config = load_config(&scope.config())?;
        let mut planned: HashMap<String, Arc<dyn LlmProvider>> = self
            .build_plan(&config)?
            .into_iter()
            .collect();
        let registry = scope.get_or_init_service(|| Arc::new(ProviderRegistry::new()));
        let mut owned = self.owned();

        let retired: Vec<String> = owned
            .keys()
            .filter(|provider_id| !planned.contains_key(*provider_id))
            .cloned()
            .collect();
        for provider_id in retired {
            let Some(ours) = owned.remove(&provider_id) else {
                continue;
            };
            let still_ours = registry
                .get(&provider_id)
                .is_some_and(|current| Arc::ptr_eq(&current, &ours));
            if still_ours {
                registry.remove(&provider_id);
            }
        }
        for (provider_id, provider) in planned.drain() {
            registry.upsert(Arc::clone(&provider));
            owned.insert(provider_id, provider);
        }
        Ok(())
    }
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

    /// Providers, endpoints, clients, and credentials are rebuilt from the current
    /// configuration/environment at startup; nothing is captured or restored (`LLM-API-04`).
    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    /// No external ingress, independent producer loop, or read-only observer is owned here, so
    /// every phase is a no-op that never aborts caller-owned `complete`/`stream` work
    /// (`LLM-API-04`, `CORE-API-09`).
    async fn quiesce(&self, _scope: &Scope, _phase: QuiescePhase) -> CoreResult<()> {
        Ok(())
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        scope
            .hooks()
            .register(&HOOK_CONFIG_VALIDATE, 0, validate_hook)?;
        let config = load_config(&scope.config())?;
        let planned = self.build_plan(&config)?;
        let registry = scope.get_or_init_service(|| Arc::new(ProviderRegistry::new()));
        let mut owned = self.owned();
        owned.clear();
        for (provider_id, provider) in planned {
            registry.upsert(Arc::clone(&provider));
            owned.insert(provider_id, provider);
        }
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let mut receiver = scope
            .event_bus()
            .subscribe(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?;
        loop {
            match scope
                .cancellation()
                .run_until_cancelled(receiver.recv())
                .await
            {
                // Root cancellation ends the extension cleanly (`CTR-INV-01`).
                None | Some(None) => return Ok(()),
                Some(Some(_event)) => {
                    if let Err(error) = self.refresh(&scope) {
                        // A committed snapshot was already validated; keep the active provider
                        // set unchanged if an unexpected refresh failure occurs.
                        tracing::warn!(
                            %error,
                            "llm_providers: failed to refresh providers after config reload"
                        );
                    }
                }
            }
        }
    }

    async fn shutdown(&self, scope: &Scope) -> CoreResult<()> {
        let registry = match scope.service::<ProviderRegistry>() {
            Some(registry) => registry,
            None => return Ok(()),
        };
        let mut owned = self.owned();
        for (provider_id, ours) in owned.drain() {
            let still_ours = registry
                .get(&provider_id)
                .is_some_and(|current| Arc::ptr_eq(&current, &ours));
            if still_ours {
                registry.remove(&provider_id);
            }
        }
        Ok(())
    }
}

/// `config.validate` gatekeeper for startup and hot reloads (`LLM-API-01`, `LLM-ACC-04`).
fn validate_hook<'a>(
    _scope: &'a Scope,
    payload: &'a mut ConfigValidationPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        match resolve_section(&payload.candidate) {
            Ok(config) => match validate_config(&config) {
                Ok(()) => Ok(HookOutcome::Continue),
                Err(reason) => {
                    payload.rejection_reason =
                        Some(format!("{CONFIG_NAMESPACE}: {reason}"));
                    Ok(HookOutcome::ShortCircuit)
                }
            },
            Err(error) => {
                payload.rejection_reason =
                    Some(format!("{CONFIG_NAMESPACE}: {error}"));
                Ok(HookOutcome::ShortCircuit)
            }
        }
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
