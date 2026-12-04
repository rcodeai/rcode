# Shared Domain Protocol Tasks (`rcode-protocol`)

- [x] Crate scaffolding at `protocol/Cargo.toml` and `protocol/src/lib.rs` (`rcode-core`, `serde`, `serde_json`, `async-trait`, `futures-core` only) (`PROTO-EXC-01..04`)
- [x] Domain IDs, extensible DTOs (`Role`, `DialogMessage` + `extra`, `ToolCallRequest`, `ToolCallResult`, `TokenUsage`, `FinishReason`, `ContextMode`, `SessionMeta` + `tags`/`metadata`/`extra`, `AgentContextState`, `TurnState`), and `WorkspacePolicy` with a shared root-first `ancestor_roots` chain plus parent-derived `WorkspacePolicy::narrow` (`PROTO-API-01`, `PROTO-INV-02`)
- [x] Typed `keys::*` `StateKey<T>` constants, `ArtifactStore`, and bounded `AgentMailbox` (`PROTO-API-02`)
- [x] Typed `topics::*`, `hooks::*`, and all canonical event/hook payload structs (`PROTO-API-03`)
- [x] Structured JSON `Tool` trait, `ParameterSpec`/`ToolDefinition`, `ToolRegistry` (with allowlist filtering & duplicate rejection), and `ToolExecutor` service trait (`PROTO-API-04`)
- [x] `LlmRequest` (+ `extra`), `LlmResponse` (+ `extra`), `LlmStreamEvent`, `LlmProvider` trait, and `ProviderRegistry` (`register`/`upsert`/`remove`) (`PROTO-API-05`)
- [x] `SessionStore`, `SessionController`, and `SubagentSpawner` traits with `SubagentSpec` (+ `extra`) / `SubagentResult` (`PROTO-API-06`)
- [x] `AgentMetrics` DTO and read-only `MetricsReader` service trait (`PROTO-API-07`)
- [x] Unit tests covering `PROTO-ACC-01..04`, including required `ancestor_roots` serialization, ordered multi-level chain derivation, requested-chain isolation, and explicit `.` preservation
