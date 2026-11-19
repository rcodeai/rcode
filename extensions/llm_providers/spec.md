# LLM Providers Extension Specification (`rcode-llm-providers`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `LLM`

## Purpose

Implements pure-Rust (`rustls`) LLM provider adapters (`rcode-llm-providers`) conforming to `rcode_protocol::LlmProvider` (`PROTO-API-05`) and registers them into `ProviderRegistry`. Feature-gated provider modules (`openai`, `anthropic`, `openai-compat`) keep binaries lean while supporting structured JSON tool calling, streaming SSE responses, transient retries, hierarchical cancellation, strict secret redaction, and hot-reloadable provider endpoints/timeouts (`DIR-INV-02`, `DIR-INV-03`, `CTR-INV-06`).

## Responsibilities

- Provide feature-gated `LlmProvider` implementations (`openai`, `anthropic`, `openai-compat`) over `reqwest` with `default-features = false` and `features = ["rustls-tls-webpki-roots", "json", "stream"]` (pure-Rust `rustls` + `ring` + bundled WebPKI roots, `CTR-INV-06`).
- Register enabled providers into root `ProviderRegistry` (`CTR-API-02`) during `init` (using `get_or_init_service` so user provider extensions can coexist regardless of ordering).
- Translate `rcode_protocol::LlmRequest` (including `system_prompt`, `messages`, and structured JSON `ToolDefinition` schemas) into provider-specific wire payloads and stream back `LlmEventStream` (`LlmStreamEvent::TextDelta` + `LlmStreamEvent::Completed`).
- Observe `scope.cancellation()` to abort in-flight HTTP/SSE streams immediately, apply exponential backoff retries on transient errors (`429`, `5xx`, network resets) within `timeout_ms`, and never expose API keys in logs or `Debug` output.
- Participate in atomic hot reload for the `"llm_providers"` namespace (updating base URLs, env-var references, default headers, timeouts, and retry policies without dropping in-flight pinned turns).

## Public Contract

### `LLM-API-01`: Extension Identity, Cargo Features, & Factory

```rust
// Spec: LLM-API-01
pub fn create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>;
```

Cargo features:
- `openai`: OpenAI Chat Completions / Responses compatible adapter (`id() -> "openai"`).
- `anthropic`: Anthropic Messages API adapter (`id() -> "anthropic"`, maps `LlmRequest::system_prompt` to top-level `system` field).
- `openai-compat`: Generic OpenAI-compatible custom provider endpoints (e.g., Ollama, vLLM, DeepSeek, corporate gateways).
- `default = ["openai", "anthropic", "openai-compat"]` (presets MAY set `default-features = false` to compile only selected providers).

`LlmProvidersExtension` implements `rcode_core::Extension`:
- `name() -> "llm_providers"`
- `depends_on() -> &[]`
- `after() -> &["config_loader"]`
- `init(&self, scope: &Scope)`: Validates/loads `"llm_providers"` config, registers `HOOK_CONFIG_VALIDATE`, obtains `ProviderRegistry` via `scope.get_or_init_service`, and registers all enabled configured providers.
- `run(&self, scope: Scope)`: Subscribes to `TOPIC_CONFIG_RELOADED` to refresh configured providers atomically via `ProviderRegistry::upsert` and `ProviderRegistry::remove` (`PROTO-API-05`, removing only IDs previously owned by `llm_providers` so third-party user providers remain untouched); exits cleanly on root cancellation.

### `LLM-API-02`: Redacted Credential & Provider Configuration (`"llm_providers"`)

```rust
// Spec: LLM-API-02
#[derive(Clone)]
pub enum ApiKeySource {
    /// Reads API key from the named environment variable at request/refresh time.
    Env(String),
    /// Redacted in-memory secret wrapper (`secrecy::SecretString`).
    Secret(secrecy::SecretString),
}
// Manual Debug implementation MUST redact `Secret` variants as `"[REDACTED]"`.

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ProviderEntryConfig {
    pub kind: String, // "openai" | "anthropic" | "openai_compat"
    pub base_url: Option<String>,
    pub api_key_env: Option<String>,
    pub default_timeout_ms: Option<u64>,
    pub default_max_retries: Option<u32>,
    #[serde(default)]
    pub extra_headers: std::collections::HashMap<String, String>,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct LlmProvidersConfig {
    /// Map of provider registration ID (e.g. "openai", "anthropic", "local-ollama") to config.
    pub providers: std::collections::HashMap<String, ProviderEntryConfig>,
}
```

- Single canonical URL field (`base_url`) per provider entry (no duplicate `endpoint_override`).
- Default environment variable fallbacks when `api_key_env` is omitted: `OPENAI_API_KEY` for `"openai"`, `ANTHROPIC_API_KEY` for `"anthropic"`.
- Serialized config snapshots MUST store `api_key_env` (env var names) and NEVER serialize plaintext secrets.

### `LLM-API-03`: Wire Protocol & Structured Tool-Call Mapping

- **Tool Schema Translation**: Converts `ToolDefinition` (`ParameterSpec` list or `raw_json_schema`) to provider JSON Schema tool definitions without lossy string flattening.
- **Tool-Call Response Parsing**: Parses provider tool-call JSON payloads directly into `ToolCallRequest { id, name, arguments: serde_json::Map<String, Value> }`. Non-object JSON arguments return `CoreError::External` with a clear diagnostic.
- **Streaming**: Returns `LlmEventStream` yielding `LlmStreamEvent::TextDelta(String)` incrementally as SSE frames arrive, followed by a single terminal `LlmStreamEvent::Completed(LlmResponse)` carrying assembled content, parsed `tool_calls`, `FinishReason`, and `TokenUsage`.
- **Cancellation, Retries, & Extra Slots**: Every HTTP request and SSE read races against `scope.cancellation().cancelled()` via `tokio::select!`. Transient `429` / `5xx` / connection failures retry up to `req.max_retries` with bounded jittered exponential backoff; `4xx` auth/bad-request errors fail immediately without retry. Unknown provider-specific options/fields MAY be read from `LlmRequest::extra` and emitted into `LlmResponse::extra` without modifying `rcode-protocol`.

## What It MUST NOT Do

- **`LLM-EXC-01`**: MUST NOT manage conversation history, session state, or multi-iteration tool loops (`rcode-agent-runtime` owns those).
- **`LLM-EXC-02`**: MUST NOT execute tools or render terminal output, and MUST NOT depend on sibling extensions.
- **`LLM-EXC-03`**: MUST NOT log, print in `Debug`/`Display`, or emit in events any plaintext API key or Authorization header (`CTR-INV-06`).
- **`LLM-EXC-04`**: MUST NOT depend on `native-tls` or `openssl-sys`; all TLS MUST use pure-Rust `rustls` (`DIR-INV-03`, `CTR-INV-06`).

## Extension Points

- **Services Populated**: `ProviderRegistry` (`CTR-API-02`, `PROTO-API-05`). User extensions register additional custom `LlmProvider`s into the exact same registry without touching `rcode-llm-providers` (`DIR-INV-04`).
- **Hooks Registered**: `config.validate` (validates URL syntax, supported `kind`, and positive timeout bounds for `"llm_providers"`).
- **Events Consumed**: `config.reloaded`.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-core`, `rcode-protocol`, `tokio` (`time`, `sync`), `reqwest` (`default-features = false`, features = `["rustls-tls-webpki-roots", "json", "stream"]`), `futures-core`, `futures-util`, `serde`, `serde_json`, `secrecy`, `async-trait`, `tracing`.
- **Cargo Metadata**: Declares `[package.metadata.rcode] entry = "create_extension"` (`BLD-API-01`).
- **Configuration Namespace**: `"llm_providers"`.

## Acceptance / Verification

- **`LLM-ACC-01`**: `Debug` formatting of `ApiKeySource` and provider structs strictly redacts secret material and never leaks plaintext keys.
- **`LLM-ACC-02`**: Local ephemeral `127.0.0.1:0` mock HTTP/SSE server tests (zero external network access, injectable env lookup per `CTR-INV-07`) verify OpenAI and Anthropic adapters serialize `system_prompt` and structured JSON `ToolDefinition`s, stream ordered `LlmStreamEvent::TextDelta` frames, and assemble final `LlmResponse` with `tool_calls` and `TokenUsage`.
- **`LLM-ACC-03`**: Cancelling `scope.cancellation()` mid-stream aborts the HTTP stream promptly with `CoreError::Cancelled`; transient `503`/`429` responses retry up to `max_retries` while `401` fails immediately.
- **`LLM-ACC-04`**: Hot-reloading `"llm_providers"` dynamically adds, updates (`upsert`), and removes (`remove`) configured providers in `ProviderRegistry` without disturbing third-party providers registered by other extensions, and rejects malformed URLs in `HOOK_CONFIG_VALIDATE`.
- **`LLM-ACC-05`**: `cargo tree -p rcode-llm-providers` contains zero `openssl-sys` or `native-tls` crates, and `--no-default-features --features openai` compiles cleanly without Anthropic code.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `LLM-DEC-01` | Single `extensions/llm_providers/` crate with Cargo features (`openai`, `anthropic`, `openai-compat`) | Separate crate per LLM vendor | Keeps workspace ergonomic while still allowing presets to compile out unused providers and letting third parties add new providers via `ProviderRegistry`. |
| `LLM-DEC-02` | Pure wire-protocol adapters registering into `ProviderRegistry`, decoupled from `AgentLoop` | Combine HTTP clients + history + agent loop in one `dialog_llm` crate | Allows swapping/adding providers without touching orchestration and enables per-subagent model/provider overrides cleanly. |
