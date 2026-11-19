# Agent Runtime Tasks (`rcode-agent-runtime`)

- [ ] Crate scaffolding at `extensions/agent_runtime/Cargo.toml` (with `[package.metadata.rcode]`) and `src/lib.rs` (`AGT-API-01`, `AGT-EXC-01..05`)
- [ ] `AgentRuntimeConfig` (including `auto_create_session` and `mailbox_capacity`) and `HOOK_CONFIG_VALIDATE` registration (`AGT-API-02`)
- [ ] `SessionManager` & `dyn SessionController` with forked `Session Scope` isolation, per-agent `AgentMailbox` routing (`agent.mailbox.message`), concurrent session limits, and single-turn vs. session cancellation (`AGT-API-03`, `AGT-ACC-01`, `AGT-ACC-04`)
- [ ] Homogeneous multi-iteration `AgentLoop` with `fork_pinned()` config pinning, mailbox draining, streaming delta forwarding, hook invocation, and direct `dyn ToolExecutor::execute_batch(&turn_scope, ...)` calls (`AGT-API-04`, `AGT-ACC-02`)
- [ ] `SubagentSpawner` implementation with `Isolated`/`ForkedSnapshot`/`SharedWorkspace`, depth/concurrency quotas, and monotonic tool allowlist narrowing (`AGT-API-05`, `AGT-ACC-03`)
- [ ] Unit/component tests with mock `LlmProvider` and mock `ToolExecutor` covering `AGT-ACC-01..05`
