---
title: Architecture
description: The rcode microkernel, extension composition, layout, and specifications.
---

# Architecture

`rcode` is an extensible, spec-driven AI coding agent in Rust. Standalone presets compose a domain-free async microkernel with compile-time discovered extensions.

## Microkernel and extensions

```text
rcode/presets/{minimal,chatbot,daemon}   (standalone binaries; build.rs -> rcode-build)
        │
        ├──▶ rcode/checkpoint_support    (explicitly registered file CheckpointBackend)
        ├──▶ rcode/extensions/*          (official domain extensions; auto-discovered)
        ├──▶ rcode/user_extensions/*     (custom extensions; auto-discovered)
        │
        ▼
   rcode/contracts/{protocol,config,command} (base protocol and feature contracts; zero-I/O shared DTOs, traits, hooks, topics)
        │
        ▼
      rcode/core                         (rcode-core microkernel; zero domain logic)
```

- **`rcode/core/` (`rcode-core`)**: Engine lifecycle, `Scope` hierarchy, typed `Services`, `HookRegistry`, `EventBus`, `ConfigStore`, and checkpoint orchestration.
- **`rcode/contracts/protocol/` (`rcode-protocol`)**: Shared zero-I/O agent DTOs, service traits (`SessionStore`, `LlmProvider`, `Tool`, `ToolExecutor`, `SubagentSpawner`), typed hooks, and event topics.
- **`rcode/build_support/` (`rcode-build`)**: Build-script crate. `generate_registry()` discovers active direct dependencies with `[package.metadata.rcode]` and emits `$OUT_DIR/generated_registry.rs`.
- **`rcode/checkpoint_support/` (`rcode-checkpoint-support`)**: Shared persistent file-backed `CheckpointBackend`, explicitly registered by each preset or composition and never auto-discovered.

## Project layout

```text
.
├── .github/
│   └── workflows/
│       └── docs.yml
├── .gitignore
├── AGENTS.md
├── README.md
├── docs/
│   ├── .vitepress/config.mts
│   ├── index.md
│   ├── guide/
│   │   ├── getting-started.md
│   │   └── lifecycle.md
│   ├── presets/
│   │   ├── index.md
│   │   ├── chatbot.md
│   │   ├── daemon.md
│   │   └── minimal.md
│   ├── configuration/
│   │   ├── index.md
│   │   ├── llm-providers.md
│   │   ├── agent-runtime.md
│   │   ├── session-store.md
│   │   ├── tool-runtime.md
│   │   ├── checkpoint.md
│   │   ├── config-loader.md
│   │   ├── frontend-cli.md
│   │   ├── frontend-daemon.md
│   │   └── observability.md
│   └── developer/
│       ├── architecture.md
│       ├── extensions.md
│       └── development.md
└── rcode/
    ├── Cargo.toml
    ├── Cargo.lock
    ├── rust-toolchain.toml
    ├── core/
    ├── contracts/
    │   ├── spec.md
    │   ├── protocol/       # Base shared protocol contract (`rcode-protocol`)
    │   ├── config/         # Feature contract crate
    │   └── command/        # Feature contract crate
    ├── build_support/
    ├── checkpoint_support/
    ├── extensions/
    │   └── spec.md
    ├── presets/
    │   └── spec.md
    ├── user_extensions/
    │   └── spec.md
    ├── tasks.md
    ├── core.spec.md
    ├── architecture.spec.md
    └── contracts.spec.md
```

## Specifications

`rcode` is developed spec-first. Authoritative design contracts live in `rcode/` and component roots:

| Source | Scope |
| :--- | :--- |
| [`rcode/core.spec.md`](https://github.com/rcodeai/rcode/blob/main/rcode/core.spec.md) | Tier 0 immutable core direction (`DIR-*`). |
| [`rcode/architecture.spec.md`](https://github.com/rcodeai/rcode/blob/main/rcode/architecture.spec.md) | Tier 1 layers, dependency boundaries, and static composition (`ARCH-*`). |
| [`rcode/contracts.spec.md`](https://github.com/rcodeai/rcode/blob/main/rcode/contracts.spec.md) | Tier 1 error model, shared keys, event/hook conventions, and lifecycle (`CTR-*`). |
| Container specs: [`rcode/contracts/spec.md`](https://github.com/rcodeai/rcode/blob/main/rcode/contracts/spec.md), [`rcode/extensions/spec.md`](https://github.com/rcodeai/rcode/blob/main/rcode/extensions/spec.md), [`rcode/presets/spec.md`](https://github.com/rcodeai/rcode/blob/main/rcode/presets/spec.md), [`rcode/user_extensions/spec.md`](https://github.com/rcodeai/rcode/blob/main/rcode/user_extensions/spec.md) | Contract, extension, preset, and user-extension container rules. |
| [`AGENTS.md`](https://github.com/rcodeai/rcode/blob/main/AGENTS.md) | Spec governance and change classification rules. |

For workspace and preset tests, release binaries, and local docs commands, see [development](/developer/development).
