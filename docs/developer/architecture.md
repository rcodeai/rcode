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
        ├──▶ rcode/extensions/data_store (DataStore root service over DataRoot; shared/local subtrees; chatbot/daemon)
        ├──▶ rcode/extensions/context_management (compaction, status, images; chatbot/daemon)
        ├──▶ rcode/extensions/config_command (optional shared caller-bound `/config`)
        ├──▶ rcode/extensions/*          (other official extensions; auto-discovered)
        ├──▶ rcode/user_extensions/*     (standalone custom extensions; discovered when composed)
        │
        ▼
   rcode/contracts/{protocol,config,command,vault,provider_auth} (base protocol and feature contracts; zero-I/O shared DTOs, traits, hooks, topics)
        │
        ▼
      rcode/core                         (rcode-core microkernel; zero domain logic)
```

- **`rcode/core/` (`rcode-core`)**: Engine lifecycle, ordered graceful drain, `Scope` hierarchy, typed `Services`, `HookRegistry`, `EventBus`, and `ConfigStore`.
- **`rcode/contracts/protocol/` (`rcode-protocol`)**: Shared zero-I/O agent DTOs, service traits (`SessionStore`, `DataStore`, `LlmProvider`, `Tool`, `ToolExecutor`, `SubagentSpawner`), the immutable `DataRoot` selector, typed hooks, and event topics.
- **`rcode/build_support/` (`rcode-build`)**: Build-script crate. It discovers active direct normal dependencies that declare `[package.metadata.rcode]`.

  Dev and build dependencies are not discovered, and optional and feature/target selection are honored. `BuildOptions.excluded_packages` can omit exact Cargo package names from generated registration (`BLD-API-02`).

  Discovery is registration only and does not select an extension for a role. The same package provides the repository-root `cargo rcode-preset <command> <preset>` local composition command and `cargo rcode-<command>` workspace aliases (`BLD-API-03`).

  User extensions and presets are standalone Cargo projects outside the root workspace. Each has its own lockfile; generated local compositions have separate lockfiles and resolve their user-extension path dependencies independently.
- **`rcode/docs_support/` (`rcode-docs-support`)**: Offline documentation reference generator invoked via `cargo rcode-docs` (`DOC-API-01`). It emits `docs/.vitepress/data/reference.json` from an isolated ephemeral runtime and static `syn` AST inspection, keeping `rcode-build` free of runtime dependencies. Never linked into runtime binaries.
- **`rcode/extensions/data_store/` (`rcode-data-store`)**: Optional implementation of the root `DataStore` service over the bootstrap-selected `DataRoot`, providing fixed `shared`/`local` subtrees, owner-managed extension directories, and revision-checked global namespaced JSON data. It has no configuration section; chatbot and daemon include it and select the root with `--data-dir` > `RCODE_DATA_DIR` > injected `DataRoot` > `~/.rcode`. Session-scoped data belongs exclusively to the session store and is delegated through Protocol session capabilities.
- **`rcode/extensions/context_management/` (`rcode-context-management`)**: Optional usage inspection, reversible request compaction, `context://` virtual files, five independent context status keys, and image normalization. Chatbot and daemon include it; without it, text-only operation continues and image-bearing requests fail explicitly.
- **`rcode/extensions/config_command/` (`rcode-config-command`)**: Optional discoverable extension that registers the shared caller-bound `/config` command. It does not require the Loader or a frontend (`CCM-API-01`).
- **`rcode/contracts/provider_auth/` (`rcode-provider-auth-contract`)**: Independent typed account lifecycle registry and handler contract, usable before inference provider activation (`PAU-API-01`).
- **`rcode/extensions/provider_command/` (`rcode-provider-command`)**: Shared `/provider` command consuming that contract without depending on sibling extensions. Chatbot and daemon include it; minimal does not (`PCM-EXC-01`).
- **`rcode/contracts/vault/` (`rcode-vault-contract`) & `rcode/extensions/vault/` (`rcode-vault`)**: Typed encrypted local key-value storage capability (`VLT-API-01`) and its OS/file custody backend.
- **`rcode/extensions/llm_balancer/` (`rcode-llm-balancer`)**: Hot-reloadable virtual provider groups, model aliasing, `cache_aware` segment and `least_sessions` session affinity, bounded failover, and the shared `/balance` command (`BAL-API-01..05`).

## Project layout

```text
.
├── .github/
│   └── workflows/
│       ├── docs.yml
│       └── presets.yml
├── .gitignore
├── AGENTS.md
├── README.md
├── docs/
│   ├── .vitepress/
│   │   ├── config.mts
│   │   ├── data/reference.json # Generated, gitignored
│   │   └── theme/          # Reference table Vue components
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
│   │   ├── llm-balancer.md
│   │   ├── agent-runtime.md
│   │   ├── session-store.md
│   │   ├── data-store.md
│   │   ├── context-management.md
│   │   ├── tool-runtime.md
│   │   ├── shell.md
│   │   ├── vault.md
│   │   ├── config-loader.md
│   │   ├── frontend.md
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
    │   ├── command/        # Feature contract crate
    │   ├── vault/          # Encrypted local KV contract crate
    │   └── provider_auth/  # Provider account lifecycle contract crate
    ├── build_support/
    ├── docs_support/       # Offline VitePress reference generator (`rcode-docs-support`)
    ├── extensions/
    │   ├── spec.md
    │   ├── data_store/
    │   ├── context_management/
    │   ├── config_command/
    │   ├── llm_balancer/
    │   ├── provider_command/
    │   ├── vault/
    │   └── … (other official extensions)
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
