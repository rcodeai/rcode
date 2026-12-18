# Root Implementation Tasks

## Component Task Trackers

- [Core Engine (`rcode-core`)](core/tasks.md)
- [Build-Time Codegen (`rcode-build`)](build_support/tasks.md)
- [Shared Protocol (`rcode-protocol`)](contracts/protocol/tasks.md)
- [Shared Configuration Contract (`rcode-config-contract`)](contracts/config/tasks.md)
- [Shared Command Contract (`rcode-command-contract`)](contracts/command/tasks.md)
- [Vault Contract (`rcode-vault-contract`)](contracts/vault/tasks.md)
- [Checkpoint Support (`rcode-checkpoint-support`)](checkpoint_support/tasks.md)
- [Agent Runtime (`rcode-agent-runtime`)](extensions/agent_runtime/tasks.md)
- [Session Store (`rcode-session-store`)](extensions/session_store/tasks.md)
- [LLM Providers (`rcode-llm-providers`)](extensions/llm_providers/tasks.md)
- [Tool Runtime (`rcode-tool-runtime`)](extensions/tool_runtime/tasks.md)
- [Config Loader (`rcode-config-loader`)](extensions/config_loader/tasks.md)
- [CLI / TUI Frontend (`rcode-frontend-cli`)](extensions/frontend_cli/tasks.md)
- [Daemon Frontend (`rcode-frontend-daemon`)](extensions/frontend_daemon/tasks.md)
- [Observability (`rcode-observability`)](extensions/observability/tasks.md)
- [Local Vault (`rcode-vault`)](extensions/vault/tasks.md)

## Workspace & Architecture

- [x] Workspace manifest `rcode/Cargo.toml` (workspace root; `[workspace]` members: `core`, `checkpoint_support`, `config_command`, `build_support`, `extensions/*`, `user_extensions/*`; contract packages join automatically through path dependencies from real in-workspace consumers, with no `contracts/*` glob, explicit contract-member list, contract-specific exclusion, or placeholder/spec-only packages; `exclude = ["presets/*"]`; shared `[workspace.dependencies]`, `resolver = "2"`)
- [x] `rcode/rust-toolchain.toml` (`stable` channel) and workspace minimum `rust-version = "1.99"` (edition 2021; standalone presets declare their own `rust-version`)
- [x] Workspace dependency audit (`cargo tree`, run from `rcode/`, confirms pure-Rust `rustls` TLS and zero `openssl-sys` / `native-tls`)
- [x] Workspace test hygiene verified against `CTR-INV-07` (`cargo test --workspace`, run from `rcode/`, passes in parallel offline with zero `std::env::set_var` races, zero hardcoded test ports, and isolated temp dirs)
- [x] Shared checkpoint component (`checkpoint_support/` → `rcode-checkpoint-support` workspace member; file-backed `CheckpointBackend` explicitly registered by each composition, never `[package.metadata.rcode]`-discovered, and only the `presets/*` → `checkpoint_support/` → `core/` dependency edge) (`ARCH-INV-02`, `CSP-API-01`)

## Presets (`presets/spec.md`)

- [x] Chatbot preset scaffolding (`presets/chatbot/`, `presets/chatbot/spec.md`, `build.rs` calling `rcode_build::generate_registry()`, cooperative `SIGINT`/`SIGTERM` wiring)
- [x] Daemon preset scaffolding (`presets/daemon/`, `presets/daemon/spec.md`, `build.rs` calling `rcode_build::generate_registry()`, cooperative `SIGINT`/`SIGTERM` wiring)
- [x] Minimal template scaffolding (`presets/minimal/`, `presets/minimal/spec.md`, `build.rs` calling `rcode_build::generate_registry()`)
- [x] Single-binary static release verification (`cargo build --release` per preset, zero OpenSSL/native-tls)

## User Extensions (`user_extensions/spec.md`)

- [x] `user_extensions/` directory structure & zero-modification onboarding verified
- [x] Reference starter template for a custom user extension (with `[package.metadata.rcode]`, custom tool/hook, optional `*-contract` crate example, and hot-reloadable config namespace)
- [x] User authoring guide referencing `core.spec.md` (`DIR-INV-04`), `contracts.spec.md` (`CTR-API-04`), and `user_extensions/spec.md`
