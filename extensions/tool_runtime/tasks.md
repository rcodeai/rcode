# Tool Runtime Tasks (`rcode-tool-runtime`)

- [x] Crate scaffolding at `extensions/tool_runtime/Cargo.toml` (with `[package.metadata.rcode]`) and `src/lib.rs` (`TOOL-API-01`, `TOOL-EXC-01..05`)
- [x] `ToolRuntimeConfig`, `HOOK_CONFIG_VALIDATE`, and hot-reload update of the trusted root `keys::WORKSPACE_POLICY` with an empty `ancestor_roots` chain (`TOOL-API-02`)
- [x] Structured JSON `ToolCallRequest` validator (`ParamType`, required checks, defaults, unknown keys) (`TOOL-API-03`, `TOOL-ACC-02`)
- [x] `dyn ToolExecutor` concurrent ordered batch executor using caller's `&Scope`, enforcing per-operation canonical `ancestor_roots` boundary adjacency, firing `tool.before_execute`/`after_execute`/`on_error`, and publishing observational `tool.batch.*` / `tool.call.*` events (`TOOL-API-03`, `TOOL-ACC-05`)
- [x] Built-in `read_file` and `write_file` tools with canonical target-path and multi-level `ancestor_roots` boundary containment (parent-chain adjacency, symlink-safe) and same-directory temp-file atomic rename (`TOOL-API-04`, `TOOL-ACC-03`)
- [x] Built-in `execute_command` (deny-by-default, direct argv, timeout/cancel kill, UTF-8 safe byte cap) and `spawn_subagent` bridge tool (`TOOL-API-04`, `TOOL-ACC-04`)
- [x] Unit tests covering `TOOL-ACC-01..05`
- [x] `CheckpointParticipation::Stateless` declaration with no-op `quiesce` phases, empty participant generations, current-config restart authority, and in-flight call/process preservation tests (`TOOL-API-05`, `TOOL-ACC-08`)
- [x] Public `execute_batch` context precondition: inherited `keys::AGENT_CONTEXT` and `keys::TURN_STATE` are required even for an empty batch; `CoreError::StateKeyMissing` precedes every `tool.*` event, hook, resolution, execution, and other side effect; explicitly empty `SessionId`/`AgentId`/`TurnId` remain valid and verbatim; deterministic consumer-visible coverage in `tests/context.rs` (`TOOL-API-01`, `TOOL-API-03`, `TOOL-ACC-09`, `PROTO-API-01`)
