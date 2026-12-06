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
- `checkpoint_participation() -> rcode_core::CheckpointParticipation::Stateless` (`LLM-API-04`): providers, endpoints, clients, and credentials are rebuilt from current configuration and environment, never restored from a generation.
- `quiesce(&self, scope: &Scope, phase: QuiescePhase)`: all phases are no-ops that never cancel caller-owned streams (`LLM-API-04`, `CORE-API-09`).

### `LLM-API-02`: Redacted Credential & Provider Configuration (`"llm_providers"`)

```rust
// Spec: LLM-API-02
#[derive(Clone)]
pub enum ApiKeySource {
    /// Reads API key from the named environment variable at request/refresh time.
    Env(String),
    /// Redacted in-memory secret wrapper (`secrecy::SecretString`).
    Secret(secrecy::SecretString),
    /// Checks the named environment variable first at request time, falling back to the
    /// redacted in-memory secret when the environment variable is unset or empty.
    EnvThenSecret {
        env: String,
        secret: secrecy::SecretString,
    },
}
// Manual Debug implementation MUST redact `Secret` and `EnvThenSecret.secret` as `"[REDACTED]"`.

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct ProviderEntryConfig {
    pub kind: String, // "openai" | "anthropic" | "openai_compat"
    pub base_url: Option<String>,
    pub api_key: Option<String>,
    pub api_key_env: Option<String>,
    pub default_timeout_ms: Option<u64>,
    pub default_max_retries: Option<u32>,
    #[serde(default)]
    pub extra_headers: std::collections::HashMap<String, String>,
}
// Manual Debug implementation MUST redact `api_key` as `Some("[REDACTED]")` (never plaintext).

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct LlmProvidersConfig {
    /// Map of provider registration ID (e.g. "openai", "anthropic", "local-ollama") to config.
    pub providers: std::collections::HashMap<String, ProviderEntryConfig>,
}
```

- Single canonical URL field (`base_url`) per provider entry (no duplicate `endpoint_override`).
- Default environment variable fallbacks when `api_key_env` is omitted: `OPENAI_API_KEY` for `"openai"`, `ANTHROPIC_API_KEY` for `"anthropic"`.
- Credential resolution precedence (`LLM-API-02`): an explicit or default environment variable (`api_key_env` or the kind's default env var) **always takes precedence** over `api_key` configured in `ProviderEntryConfig` (`EnvThenSecret`); if that environment variable is unset or empty, the configured `api_key` fallback is used. `api_key_env` only names which environment variable to read; it does not disable `api_key`, and when `api_key` is omitted without `api_key_env`, built-in kinds still read their default env var (`OPENAI_API_KEY` / `ANTHROPIC_API_KEY`) while `openai_compat` without either field uses no API key. When `api_key` is supplied, empty/whitespace-only values are rejected by validation (`HOOK_CONFIG_VALIDATE`).
- Default base URL fallbacks when `base_url` is omitted on a configured entry: `https://api.openai.com/v1` for `"openai"`, `https://api.anthropic.com/v1` for `"anthropic"`.
- Only entries explicitly present in the `LlmProvidersConfig.providers` map are registered during `init`; an absent or empty `"llm_providers"` section registers no providers (no implicit OpenAI or Anthropic registration).
- Effective per-request limits (`PROTO-API-05`):
  - `LlmRequest.timeout_ms = None` uses the configured provider entry's `default_timeout_ms`; when that is also `None`, the request has no deadline. `Some(0)` explicitly disables the deadline even when the provider default is nonzero, and `Some(n > 0)` overrides it with `n` milliseconds.
  - `LlmRequest.max_retries = None` uses `default_max_retries`; when that is also `None`, the request performs no retries. `Some(0)` explicitly disables retries even when the provider default is nonzero, and `Some(n > 0)` overrides it with `n` retries after the initial attempt.
- Inline `api_key` values (including `!command`-resolved secrets cached in `ConfigSnapshot`) MUST NEVER be written into `Debug`/`Display` output, logs, events, error messages, or checkpoints (`CTR-INV-06`, `LLM-EXC-03`).

### `LLM-API-03`: Wire Protocol & Structured Tool-Call Mapping

- **Tool Schema Translation**: Converts `ToolDefinition` (`ParameterSpec` list or `raw_json_schema`) to provider JSON Schema tool definitions without lossy string flattening.
- **Tool-Call Response Parsing & IDs**: Parses provider tool-call JSON payloads directly into `ToolCallRequest { id, name, arguments: serde_json::Map<String, Value> }`. Each completed call MUST carry a non-empty ID, and IDs MUST be unique within the response's `tool_calls`; a call with a missing or empty ID, or two completed calls sharing an ID, returns `CoreError::External` with a clear diagnostic. Streaming tool-call data arrives in fragments; an ID may be supplied in only one fragment (typically the opening delta or `content_block_start`) and is not required on every chunk, so adapters accumulate per-index call state and validate only the fully assembled completed calls.
- **Tool-Call Arguments**: A missing argument payload (OpenAI `arguments` absent, Anthropic `input` absent) or empty/whitespace-only argument text maps to an empty object (`{}`). Explicit JSON `null`, any other non-object JSON value, and malformed JSON return `CoreError::External` with a clear diagnostic. Streaming argument fragments are concatenated and validated once when the call completes.
- **Streaming**: Returns `LlmEventStream` yielding answer `LlmStreamEvent::TextDelta` and readable `LlmStreamEvent::ThinkingDelta` in provider order as SSE frames arrive, followed on success by a single terminal `LlmStreamEvent::Completed(LlmResponse)` carrying assembled answer content, parsed `tool_calls`, `FinishReason`, and `TokenUsage`.
- **Readable Thinking** (`PROTO-API-05`): The Chat Completions adapters read optional `message.reasoning_content` / `delta.reasoning_content` from the selected choice when the endpoint supplies it. Anthropic extracts readable `thinking` blocks and streamed `thinking_delta` fragments (including nonempty initial block text). Both assemble nonempty thinking into `LlmResponse.extra["thinking"]` in complete and stream modes. Neither infers thinking from ordinary answer text nor displays Anthropic signatures or `redacted_thinking`. This display transport does not change request encoding or add provider-specific reasoning continuation.
- **Anthropic Output Cap**: the Anthropic Messages API requires an explicit output cap; when `LlmRequest::max_tokens` is `None`, the Anthropic adapter sends `4096`.
- **Thinking / Reasoning Level (`LlmRequest::thinking_level`)**:
  - **OpenAI / OpenAI-compatible**: when `Some(level)`, maps `ThinkingLevel` (`none`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`) to `"reasoning_effort"` (`None` -> `"none"`, `Minimal` -> `"minimal"`, `Low` -> `"low"`, `Medium` -> `"medium"`, `High` -> `"high"`, `Xhigh` -> `"xhigh"`, `Max` -> `"max"`). When `None`, omits `"reasoning_effort"`.
  - **Anthropic**: when `Some(ThinkingLevel::None)`, omits thinking configuration (or disables adaptive thinking if explicit); when `Some(level)` for `Minimal | Low | Medium | High | Xhigh | Max`, sets `"thinking": { "type": "adaptive" }` and `"output_config": { "effort": "<level>" }` (where `Minimal | Low -> "low"`, `Medium -> "medium"`, `High -> "high"`, `Xhigh | Max -> "max"`). When `None`, omits `"thinking"` and `"output_config"`.
- **Timeout Semantics**: The effective timeout is resolved from `LlmRequest.timeout_ms` and the provider entry's `default_timeout_ms` (`LLM-API-02`). For non-streaming `complete`, it is one whole-operation deadline covering connection establishment, retries/backoff, response headers, and body completion. For `stream`, it bounds connection establishment, all retries/backoff, and response headers as one pre-body deadline; once the body starts, every SSE data read has an independently reset idle timeout of the same duration, so a stream that keeps making progress is not cut off by total elapsed time. `Some(0)` or no effective timeout means no deadline in either mode. A timed-out SSE read yields `Err(CoreError::Timeout { .. })` on the `LlmEventStream`; `scope.cancellation()` remains effective in every phase and aborts with `CoreError::Cancelled`.
- **Cancellation, Retries, & Extra Slots**: Every HTTP request and SSE read races against `scope.cancellation().cancelled()` via `tokio::select!`. Transient `408` (request timeout) / `429` (rate limit) / `5xx` responses and connection failures retry up to the effective `max_retries` (retries after the initial attempt) with bounded jittered exponential backoff; other `4xx` auth/bad-request errors (e.g., `400`, `401`, `403`, `404`) fail immediately without retry. Unknown provider-specific options/fields MAY be read from `LlmRequest::extra` and emitted into `LlmResponse::extra` without modifying `rcode-protocol`.

### `LLM-API-04`: Checkpoint Participation & Graceful Quiescence

- **Participation**: `CheckpointParticipation::Stateless` (`CORE-API-09`, `EXT-INV-07`). Every mutable resource owned here is configuration-derived or process-lifetime wiring: `ProviderRegistry` entries planned from the effective `"llm_providers"` section (`LLM-API-02`), the owned-provider bookkeeping used to remove only this extension's registrations, HTTP clients/connection pools/TLS state, and the `config.reloaded` refresh subscription. A committed generation MUST contain no payload for `llm_providers`, no `ProviderEntryConfig`, no endpoint, timeout, retry, header, or `api_key_env` name/value, and no `ApiKeySource::Secret` material (`CTR-INV-06`). Provider configuration is never copied into a checkpoint, and restore never resurrects a previous registry.
- **Restore semantics**: after restore, providers are rebuilt exclusively from the then-current effective configuration and environment. A provider present in the previous process but absent from current config is not registered; a provider added or changed meanwhile is registered/updated; third-party providers registered by other extensions are untouched (`LLM-ACC-04`). An `ApiKeySource::Secret` wrapper is re-supplied by its owner after startup and is never serialized, logged, or checkpointed; an `api_key_env` reference is resolved from the environment only at request/refresh time. Because restore completes before admission, there is no live turn whose pinned provider must be recreated.
- **Quiesce**: `llm_providers` owns no external ingress, independent producer loop, or read-only observer; its `run` loop only applies committed `config.reloaded` snapshots. All three phases therefore use the default no-op and MUST return `Ok(())` promptly, including when `run` already exited naturally, without blocking on an exited receiver. No phase may trigger a provider refresh, cancel or abort an in-flight `complete`/`stream`/SSE read, close a connection pool, mutate the registry, or emit events. In-flight provider work belongs to caller `Turn`/`Session` scopes: it is drained by its owning producer (`agent_runtime` `DrainProducers`) under its effective timeout/cancellation and is aborted only by core's post-checkpoint work cancellation (`CTR-INV-01`). A `config.reloaded` already published before `config_loader` sealed ingress may still be applied by this extension's `run` loop; that refresh is current configuration-derived state and is never captured.
- **Isolated tests**: `LLM-ACC-06`.

## What It MUST NOT Do

- **`LLM-EXC-01`**: MUST NOT manage conversation history, session state, or multi-iteration tool loops (`rcode-agent-runtime` owns those).
- **`LLM-EXC-02`**: MUST NOT execute tools or render terminal output, and MUST NOT depend on sibling extensions.
- **`LLM-EXC-03`**: MUST NOT log, print in `Debug`/`Display`, or emit in events any plaintext API key or Authorization header (`CTR-INV-06`).
- **`LLM-EXC-04`**: MUST NOT depend on `native-tls` or `openssl-sys`; all TLS MUST use pure-Rust `rustls` (`DIR-INV-03`, `CTR-INV-06`).

## Extension Points

- **Services Populated**: `ProviderRegistry` (`CTR-API-02`, `PROTO-API-05`). User extensions register additional custom `LlmProvider`s into the exact same registry without touching `rcode-llm-providers` (`DIR-INV-04`).
- **Hooks Registered**: `config.validate` (validates URL syntax, supported `kind`, and positive timeout bounds for `"llm_providers"`).
- **Events Consumed**: `config.reloaded`.
- **Checkpoint Participation**: `CheckpointParticipation::Stateless` (`LLM-API-04`); providers and credentials rebuild from current configuration/environment, and `quiesce` is a no-op that never aborts caller-owned streams.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-core`, `rcode-protocol`, `tokio` (`time`, `sync`), `reqwest` (`default-features = false`, features = `["rustls-tls-webpki-roots", "json", "stream"]`), `futures-core`, `futures-util`, `serde`, `serde_json`, `secrecy`, `async-trait`, `tracing`.
- **Test-Only Dependencies** (`[dev-dependencies]`): `tokio` (`rt`, `macros`, `net`, `io-util`, `test-util`) for `#[tokio::test]`, `tokio::spawn`/`yield_now`, loopback HTTP/SSE mock listeners, async read/write, and deterministic virtual-time timeout tests via `tokio::time::pause`/`advance`; the declared dev-dependency also repeats the runtime `time` and `sync` features. `test-util` is enabled only for this test-only dependency: no production Tokio feature is added and no new crate is introduced.
- **Cargo Metadata**: Declares `[package.metadata.rcode] entry = "create_extension"` (`BLD-API-01`).
- **Configuration Namespace**: `"llm_providers"`.

## Acceptance / Verification

- **`LLM-ACC-01`**: `Debug` formatting of `ApiKeySource`, `ProviderEntryConfig`, and provider structs strictly redacts secret material (`api_key`, `Secret`, `EnvThenSecret`) and never leaks plaintext keys; `EnvThenSecret` resolves the environment variable first (overriding `api_key`) and falls back to `api_key` when the environment variable is unset or empty, while validation rejects empty `api_key` values.
- **`LLM-ACC-02`**: Local ephemeral `127.0.0.1:0` mock HTTP/SSE server tests (zero external network access, injectable env lookup per `CTR-INV-07`) verify OpenAI and Anthropic adapters serialize `system_prompt` and structured JSON `ToolDefinition`s, stream ordered `LlmStreamEvent::TextDelta` frames, and assemble final `LlmResponse` with `tool_calls` and `TokenUsage`. Deterministic tool-call wire cases also verify:
  - Completed responses whose tool calls have an absent ID, an empty ID, or an ID duplicated across two calls yield `CoreError::External` for both OpenAI and Anthropic, in both `complete` and assembled `stream` modes; streaming fixtures supply the ID only in the opening tool-call fragment or `content_block_start`, with later argument-only fragments still assembling successfully (no per-chunk ID requirement).
  - Missing argument payloads and empty/whitespace-only argument text parse to `{}`; explicit JSON `null`, JSON arrays/strings/numbers/booleans, and malformed JSON each yield `CoreError::External`; streamed argument fragments are concatenated and validated only after the call completes.
  - `LlmRequest::thinking_level` maps to OpenAI `"reasoning_effort"` and Anthropic `"thinking"` + `"output_config.effort"`, and is omitted when `None`.
  - Tagged thinking is decoded separately in both complete and SSE responses; interleaved deltas preserve order, assembled answer content excludes thinking, and absent/redacted thinking does not produce a readable fragment.
- **`LLM-ACC-03`**: Cancelling `scope.cancellation()` mid-stream aborts the HTTP stream promptly with `CoreError::Cancelled`; transient `408`/`429`/`5xx` responses retry up to the effective `max_retries` (after the initial attempt) while `401` fails immediately. Deterministic local mock cases verify:
  - `None` with configured provider defaults uses `default_timeout_ms` and `default_max_retries` (a non-streaming response slower than the default timeout yields `CoreError::Timeout`; a configured retry budget of `R` allows `R` retries, so `R` transient failures followed by success make `R + 1` requests).
  - `None` with no configured provider defaults means no deadline and no retries (a delayed non-streaming response still succeeds; a first transient failure returns after exactly one request).
  - `Some(0)` disables both despite nonzero provider defaults (a non-streaming response delayed beyond those defaults still succeeds; a first transient failure returns after exactly one request).
  - Positive `Some(n)` overrides provider defaults (a timeout larger than the provider default lets a response that would otherwise time out succeed; `max_retries = Some(k)` recovers from `k` transient failures even when `default_max_retries` is absent or zero).
  - HTTP `408` is retryable under the same effective budget during both `complete` and stream connection/header acquisition: with a budget of `R`, `R` consecutive `408` responses followed by a success make `R + 1` requests, while `Some(0)` or no effective budget fails after exactly one request.
  - Streaming applies the effective timeout to connection/retry/header acquisition; each SSE data read resets its idle timeout, so inter-frame gaps individually below it may accumulate beyond it and still deliver, while one idle gap exceeding it yields `Err(CoreError::Timeout { .. })`; `Some(0)` or no effective timeout leaves a long idle gap with no deadline; non-streaming `complete` still times out a slow whole body.
- **`LLM-ACC-04`**: Hot-reloading `"llm_providers"` dynamically adds, updates (`upsert`), and removes (`remove`) configured providers in `ProviderRegistry` without disturbing third-party providers registered by other extensions, and rejects malformed URLs in `HOOK_CONFIG_VALIDATE`.
- **`LLM-ACC-05`**: `cargo tree -p rcode-llm-providers` contains zero `openssl-sys` or `native-tls` crates, and `--no-default-features --features openai` compiles cleanly without Anthropic code.
- **`LLM-ACC-06`**: In an isolated `Engine` composition that explicitly registers `rcode_core::InMemoryCheckpointBackend` on the root scope and declares `Stateless` root participation (`CORE-API-10`, `CTR-INV-07`, `CTR-INV-08`), deterministic tests with fake providers, injected env lookup, and gates/barriers verify:
  - `llm_providers` declares `Stateless`; its committed generation contains no participant snapshot or payload for the extension and no provider configuration, endpoint, timeout/retry, header, `api_key_env` name/value, or `ApiKeySource::Secret` material.
  - After a restart with a changed effective `"llm_providers"` section, `ProviderRegistry` contains exactly the providers planned from current config (previous-only providers are not resurrected, newly configured providers appear, and another extension's third-party provider remains untouched); an `ApiKeySource::Secret` supplied at runtime is not required for restore and never appears in the generation.
  - All three `quiesce` phases return `Ok(())` promptly, including after the `run` task returned `Ok` naturally, do not refresh the registry or mutate it, and do not cancel an in-flight gated `complete`/`stream` call; the stream then observes cancellation only when core's post-checkpoint work cancellation fires.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `LLM-DEC-01` | Single `extensions/llm_providers/` crate with Cargo features (`openai`, `anthropic`, `openai-compat`) | Separate crate per LLM vendor | Keeps workspace ergonomic while still allowing presets to compile out unused providers and letting third parties add new providers via `ProviderRegistry`. |
| `LLM-DEC-02` | Pure wire-protocol adapters registering into `ProviderRegistry`, decoupled from `AgentLoop` | Combine HTTP clients + history + agent loop in one `dialog_llm` crate | Allows swapping/adding providers without touching orchestration and enables per-subagent model/provider overrides cleanly. |
| `LLM-DEC-03` | Declare `Stateless` and rebuild providers, endpoints, clients, and credential references from current configuration/environment at every startup; `quiesce` is a no-op that never aborts caller-owned streams | Checkpointing provider registries, endpoint configs, or secret material; restoring a previous provider set over changed current config; draining or cancelling LLM streams during quiesce | Keeps credentials out of checkpoints, makes current configuration authoritative after restart, and leaves stream cancellation to the owning turn/producer and core's post-checkpoint work cancellation. |
