# Config Loader Tasks (`rcode-config-loader`)

- [x] Crate scaffolding at `extensions/config_loader/Cargo.toml` (with `[package.metadata.rcode]`) and `src/lib.rs` (`CFG-API-01`, `CFG-EXC-01..04`)
- [x] TOML loader + layered merger (`TOML < Preset Initial < RCODE__<SECTION>__<KEY>`, ASCII-lowercase env path segments, empty `env_prefix` disabling env overrides, rejecting env overrides of `config_loader.env_prefix`) installing initial config via `ConfigStore::replace_initial` (`CFG-API-01`, `CFG-API-02`)
- [x] `ConfigLoaderConfig` (defaults `path = None`, `watch_enabled = true`, `debounce_ms = 200`, `env_prefix = "RCODE__"`) + `HOOK_CONFIG_VALIDATE` + `dyn rcode_core::ConfigReloader` service registration (`CFG-API-02`, `CFG-API-03`)
- [x] Root `dyn ConfigEditor` registration and loader-owned `/reload`; shared editor-command registration remains outside Loader, with mutation and validation exercised through `rcode-config-contract` (`CFG-API-09`, `CQC-API-03`, `CMD-API-01`, `PROTO-API-12`)
- [x] Parent-directory `notify` file watcher with debounce, atomic rename handling, Unix `SIGHUP` support, and fault-tolerant TOML error handling (`CFG-API-04`)
- [x] Unit tests (with injectable env lookup map) and temp-dir filesystem watcher tests covering `CFG-ACC-01..14` (`CTR-INV-07`)
- [x] Stateless checkpoint participation + graceful reload quiescence: `StopIngress` durably seals watcher/SIGHUP/debounce ingress without waiting on admitted reloads and keeps `ConfigReloader::reload_now()` admitted; `DrainObservers` installs the programmatic seal, drains every previously admitted reload to commit/reject, and only calls made after that seal return `CoreError::Cancelled`; isolated `Engine`/`InMemoryCheckpointBackend` tests covering `CFG-ACC-15` (`CFG-API-07`, `CFG-DEC-07`, `CTR-INV-08`)
