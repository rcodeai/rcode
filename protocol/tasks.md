# Shared Domain Protocol Tasks (`rcode-protocol`)

- [ ] Crate scaffolding at `protocol/Cargo.toml` and `protocol/src/lib.rs` (`rcode-core`, `serde`, `serde_json`, `async-trait`, `futures-core` only) (`PROTO-EXC-01..04`)
- [ ] Domain IDs, extensible DTOs (`Role`, `DialogMessage` + `extra`, `ToolCallRequest`, `ToolCallResult`, `TokenUsage`, `FinishReason`, `ContextMode`, `SessionMeta` + `tags`/`metadata`/`extra`, `AgentContextState`, `TurnState`), and `WorkspacePolicy::narrow` (`PROTO-API-01`, `PROTO-INV-02`)
- [ ] Typed `keys::*` `StateKey<T>` constants, `ArtifactStore`, and bounded `AgentMailbox` (`PROTO-API-02`)
- [ ] Typed `topics::*`, `hooks::*`, and all canonical event/hook payload structs (`PROTO-API-03`)
- [ ] Structured JSON `Tool` trait, `ParameterSpec`/`ToolDefinition`, `ToolRegistry` (with allowlist filtering & duplicate rejection), and `ToolExecutor` service trait (`PROTO-API-04`)
- [ ] `LlmRequest` (+ `extra`), `LlmResponse` (+ `extra`), `LlmStreamEvent`, `LlmProvider` trait, and `ProviderRegistry` (`register`/`upsert`/`remove`) (`PROTO-API-05`)
- [ ] `SessionStore`, `SessionController`, and `SubagentSpawner` traits with `SubagentSpec` (+ `extra`) / `SubagentResult` (`PROTO-API-06`)
- [ ] `AgentMetrics` DTO and read-only `MetricsReader` service trait (`PROTO-API-07`)
- [ ] Unit tests covering `PROTO-ACC-01..04`
