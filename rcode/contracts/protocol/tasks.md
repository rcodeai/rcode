# Shared Domain Protocol Tasks (`rcode-protocol`)

- [x] Crate scaffolding at `contracts/protocol/Cargo.toml` and `contracts/protocol/src/lib.rs` (`rcode-core`, `serde`, `serde_json`, `async-trait`, `futures-core` only) (`PROTO-EXC-01..04`)
- [x] Domain IDs, extensible DTOs (`Role`, `DialogMessage` + `extra`, `ToolCallRequest`, `ToolCallResult`, `TokenUsage`, `FinishReason`, `ContextMode`, `SessionMeta` + `tags`/`metadata`/`extra`, `AgentContextState`, `TurnState`), and `WorkspacePolicy` with a shared root-first `ancestor_roots` chain plus parent-derived `WorkspacePolicy::narrow` (`PROTO-API-01`, `PROTO-INV-02`)
- [x] Typed `keys::*` `StateKey<T>` constants, `ArtifactStore`, and bounded `AgentMailbox` (`PROTO-API-02`)
- [x] Typed `topics::*`, `hooks::*`, and all canonical event/hook payload structs (`PROTO-API-03`)
- [x] Structured JSON `Tool` trait, `ParameterSpec`/`ToolDefinition`, `ToolRegistry` (with allowlist filtering & duplicate rejection), and `ToolExecutor` service trait (`PROTO-API-04`)
- [x] `LlmRequest` (+ `extra`), `LlmResponse` (+ `extra`), `LlmStreamEvent`, and async `LlmProvider` trait (`PROTO-API-05`)
- [x] Root-bound `ProviderRegistry` with permanently reserved plugin IDs, init-only declarations, single configured-provider owner, enabled-only lookup, and atomic configured-set updates (`PROTO-API-05`)
- [x] `SessionStore`, `SessionController`, and `SubagentSpawner` traits with `SubagentSpec` (+ `extra`) / `SubagentResult` (`PROTO-API-06`)
- [x] `AgentMetrics` DTO and read-only `MetricsReader` service trait (`PROTO-API-07`)
- [ ] Unit tests covering `PROTO-ACC-01..04`, including required `ancestor_roots` serialization, ordered multi-level chain derivation, requested-chain isolation, explicit `.` preservation, and the revised root-bound provider-registry ownership behavior
- [x] Provider reservation, owner-capability, freeze-cutoff, atomic batch, and native-continuation identity tests (`PROTO-ACC-04`, `PROTO-ACC-10`)
- [x] Tolerant generic slash-command-name classification using the shared lexer, without registered or hardcoded business names (`PROTO-API-10`, `PROTO-ACC-19`)
- [x] Uniform generic status variable declarations, typed projection, and demand, including `busy` and `live_session_count` (`PROTO-API-11`, `PROTO-ACC-20`)
- [x] Three-state `ModelDiscoveryCapability` enum and `LlmProvider::model_discovery()` default `Unsupported` contract with round-trip and legacy default tests (`PROTO-API-05`, `PROTO-ACC-04`)
- [x] Extend `RouteRequest`/`RouteSelection` segment/native-pin fields and defaulted `RouteLoadScope`/`RouteLoadGuard`/`ProviderRouter::retain_load` API with `usage_identity` contract docs (`PROTO-API-05`, `PROTO-ACC-28`).
