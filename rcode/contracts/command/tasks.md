# Shared Command Contract Tasks (`rcode-command-contract`)

- [x] Add the pure `rcode-command-contract` crate with only the approved `rcode-protocol` dependency, reached through actual in-workspace consumer path dependencies so Cargo includes it natively as a workspace member under `CTR-INV-05` (no contract member glob or explicit root member addition; `CMD-EXC-01`, `CMD-EXC-02`, `CMD-EXC-05`).
- [x] Implement `CMD-API-01` constructors with the exact shared descriptor metadata and ordered grammar for `/new`, `/sessions`, `/close`, `/model`, and `/reload`.
- [x] Update `agent_runtime` and `config_loader` registration to use their corresponding constructors while retaining their existing handlers and lifecycle (`AGT-API-09`, `CFG-API-01`).
- [x] Replace CLI fallback descriptor duplication with these constructors and consume canonical `/model` invocation names without changing missing-registry or registry-authority behavior.
- [x] Add isolated tests for exact descriptor fields and Protocol parsing of accepted forms, canonical argument names, completion metadata, and rejected malformed or excess-argument forms (`CMD-ACC-01..02`).
- [x] Add consumer-level acceptance coverage for registry authority, `/close` unavailability without a handler, daemon access checks, and unchanged event-driven lifecycle behavior (`CMD-ACC-03`).