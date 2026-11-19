# Root Implementation Tasks

## Component Task Trackers

- [Core Engine (`rcode-core`)](core/tasks.md)
- [Build-Time Codegen (`rcode-build`)](build_support/tasks.md)
- [Shared Protocol (`rcode-protocol`)](protocol/tasks.md)
- [Agent Runtime (`rcode-agent-runtime`)](extensions/agent_runtime/tasks.md)
- [Session Store (`rcode-session-store`)](extensions/session_store/tasks.md)
- [LLM Providers (`rcode-llm-providers`)](extensions/llm_providers/tasks.md)
- [Tool Runtime (`rcode-tool-runtime`)](extensions/tool_runtime/tasks.md)
- [Config Loader (`rcode-config-loader`)](extensions/config_loader/tasks.md)
- [CLI / TUI Frontend (`rcode-frontend-cli`)](extensions/frontend_cli/tasks.md)
- [Daemon Frontend (`rcode-frontend-daemon`)](extensions/frontend_daemon/tasks.md)
- [Observability (`rcode-observability`)](extensions/observability/tasks.md)

## Workspace & Architecture

- [ ] Root `Cargo.toml` (`[workspace]` members: `core`, `build_support`, `protocol`, `extensions/*`, `user_extensions/*`; `exclude = ["presets/*"]`; shared `[workspace.dependencies]`, `resolver = "2"`)
- [ ] `rust-toolchain.toml` (pinned Rust toolchain, edition 2021)
- [ ] Workspace dependency audit (`cargo tree` confirms pure-Rust `rustls` TLS and zero `openssl-sys` / `native-tls`)
- [ ] Workspace test hygiene verified against `CTR-INV-07` (`cargo test --workspace` passes in parallel offline with zero `std::env::set_var` races, zero hardcoded test ports, and isolated temp dirs)

## Presets (`presets/spec.md`)

- [ ] Chatbot preset scaffolding (`presets/chatbot/`, `presets/chatbot/spec.md`, `build.rs` calling `rcode_build::generate_registry()`, cooperative `SIGINT`/`SIGTERM` wiring)
- [ ] Daemon preset scaffolding (`presets/daemon/`, `presets/daemon/spec.md`, `build.rs` calling `rcode_build::generate_registry()`, cooperative `SIGINT`/`SIGTERM` wiring)
- [ ] Minimal template scaffolding (`presets/minimal/`, `presets/minimal/spec.md`, `build.rs` calling `rcode_build::generate_registry()`)
- [ ] Single-binary static release verification (`cargo build --release` per preset, zero OpenSSL/native-tls)

## User Extensions (`user_extensions/spec.md`)

- [ ] `user_extensions/` directory structure & zero-modification onboarding verified
- [ ] Reference starter template for a custom user extension (with `[package.metadata.rcode]`, custom tool/hook, optional `*-contract` crate example, and hot-reloadable config namespace)
- [ ] User authoring guide referencing `core.spec.md` (`DIR-INV-04`), `contracts.spec.md` (`CTR-API-04`), and `user_extensions/spec.md`
