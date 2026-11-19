# Config Loader Tasks (`rcode-config-loader`)

- [ ] Crate scaffolding at `extensions/config_loader/Cargo.toml` (with `[package.metadata.rcode]`) and `src/lib.rs` (`CFG-API-01`, `CFG-EXC-01..04`)
- [ ] TOML loader + layered merger (`TOML < Preset Initial < RCODE__<SECTION>__<KEY>`) installing initial config via `ConfigStore::replace_initial` (`CFG-API-01`, `CFG-API-02`)
- [ ] `ConfigLoaderConfig` + `HOOK_CONFIG_VALIDATE` + `dyn rcode_core::ConfigReloader` service registration (`CFG-API-02`, `CFG-API-03`)
- [ ] Parent-directory `notify` file watcher with debounce, atomic rename handling, Unix `SIGHUP` support, and fault-tolerant TOML error handling (`CFG-API-04`)
- [ ] Unit tests (with injectable env lookup map) and temp-dir filesystem watcher tests covering `CFG-ACC-01..04` (`CTR-INV-07`)
