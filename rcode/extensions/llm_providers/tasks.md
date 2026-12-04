# LLM Providers Tasks (`rcode-llm-providers`)

- [x] Crate scaffolding at `extensions/llm_providers/Cargo.toml` (with `[package.metadata.rcode]` and `openai`/`anthropic`/`openai-compat` features, `reqwest` with `default-features = false`, `rustls-tls-webpki-roots`) (`LLM-API-01`, `LLM-EXC-04`)
- [x] `ApiKeySource` (redacted `Debug`), `LlmProvidersConfig`, and `HOOK_CONFIG_VALIDATE` / `TOPIC_CONFIG_RELOADED` hot-reload support using `ProviderRegistry::upsert` / `remove` (`LLM-API-02`, `LLM-EXC-03`, `PROTO-API-05`)
- [x] OpenAI & OpenAI-compatible `LlmProvider` adapter with SSE streaming, structured JSON tool calls, retries, and cancellation (`LLM-API-03`)
- [x] Anthropic `LlmProvider` adapter with top-level `system` mapping, SSE streaming, structured JSON tool calls, retries, and cancellation (`LLM-API-03`)
- [x] Registration into root `ProviderRegistry` via `get_or_init_service` (`LLM-API-01`)
- [x] Local `127.0.0.1:0` mock HTTP/SSE unit tests (injectable env lookup) and dependency tree audit covering `LLM-ACC-01..05` (`CTR-INV-07`)
- [x] Stateless checkpoint participation, no-op `quiesce`, and isolated `Engine` restart/quiescence tests covering `LLM-ACC-06` (`LLM-API-04`)
