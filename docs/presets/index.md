---
title: Presets
description: Compare the standalone rcode binary presets and choose one for your workflow.
---

# Presets

`rcode/presets/` contains ready-to-build, pre-composed Cargo binary projects. Each preset has its own `Cargo.toml` and `Cargo.lock` and is excluded from the `rcode/` root Cargo workspace, as are user extensions.

This keeps each preset's dependency resolution and lockfile independent from the root workspace.

## Building and testing presets

Run Cargo commands from the repository root. The repository-root aliases live in `.cargo/config.toml` and are root-only; do not `cd rcode` before using them. Direct stock commands use `--manifest-path rcode/presets/<preset>/Cargo.toml` instead.

Before building, initialize both vendored forks with `git submodule update --init --recursive` from the repository root, including in a fork without initialized submodules. Builds also require a C compiler for the vendored native grammar code in `rcode/vendor/omp-edit`; see [Getting Started](/guide/getting-started#prerequisites).

- **Local composition:** `cargo rcode-preset <command> <preset> [Cargo options] [-- arguments]` supports `build`, `run`, `check`, `test`, `clippy`, `doc`, `tree`, and `clean`.

  It selects an immediate authored preset by name and composes direct `user_extensions/*` crates that declare `[package.metadata.rcode]` (excluding `starter-template`) into a generated variant under `rcode/presets/.local/<preset>/`.

  The generated manifest is fixed, and the command forwards the working directory, arguments, diagnostics, and child exit status.

  Each variant has an independent Cargo lockfile: a missing local lock is initialized from the source preset lock when present, while an existing local lock is never refreshed from the source preset lock. Cargo flags after the preset (`--offline`, `--locked`, `--frozen`, features, target) apply to that local copy.

  The workspace alias bootstrap always uses `--locked` and fails if `rcode/Cargo.lock` needs updating; authored presets and their lockfiles are never modified (`BLD-API-03`, `BLD-INV-05`, `PRE-INV-06`). Standalone user extensions also have independent lockfiles, but a preset resolves its path dependencies under the preset's own lockfile.
- **Direct stock build:** `cargo build --release --manifest-path rcode/presets/<preset>/Cargo.toml` builds the authored preset without local composition. Stock preset guarantees—including `minimal`'s empty generated registry—describe those direct builds.

  Stock workspace aliases (`cargo rcode-build`, `cargo rcode-test`, and related `cargo rcode-<command>` commands) target `rcode/Cargo.toml` instead and preserve Cargo options.
- **Stock versus local tests:** `cargo rcode-preset test <preset>` runs against the actual local composition and preserves explicit and automatically discovered integration test targets and their options.

  Assumptions about stock-only registration may fail and are never silently skipped; for example, `minimal`'s stock empty-registry test can fail when local user extensions are present.

  Use direct stock `cargo test --manifest-path rcode/presets/<preset>/Cargo.toml` when you need stock-only behavior.

For `cargo rcode-preset build` and `run` only, the helper defaults to `--release`. Pass `--dev` before the `--` program separator to select the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`).

An explicit Cargo `--release`, `-r`, or `--profile` selection is honored without injecting a second profile, and combining `--dev` with another profile selection is rejected. Arguments after `--` are never profile selectors.

Other `cargo rcode-preset` commands, direct stock Cargo commands, and `cargo rcode-<command>` workspace aliases do not inject a release profile and remain unchanged.

| Preset | Binary | Purpose | Cargo features | Configuration loader | Shared `/config` |
| --- | --- | --- | --- | --- | --- |
| [Chatbot](/presets/chatbot) | `rcode-chatbot` | Interactive multi-session assistant with a line-oriented CLI and optional full-screen TUI | Default build has no optional features; `tui` enables the TUI | Yes: default `<DataRoot>/shared/config.toml` (`~/.rcode` default root) and environment overrides | Yes: `rcode-config-command` |
| [Daemon](/presets/daemon) | `rcode-daemon` | Headless multi-session service with JSON-RPC 2.0 transports and scheduled triggers | No optional features (`default = []`) | Yes: default `<DataRoot>/shared/config.toml` (`~/.rcode` default root) and environment overrides | Yes: `rcode-config-command` |
| [Minimal](/presets/minimal) | `rcode-minimal` | Small core-only starting point for a custom binary | No optional features (`default = []`) | No | No |

## Shared behavior

None of the preset binaries accepts subcommands. `rcode-chatbot` and `rcode-daemon` accept only the bootstrap `--data-dir <path>` option (also `--data-dir=<path>`). They read `<DataRoot>/shared/config.toml` by default (`~/.rcode/shared/config.toml` under the default data root `~/.rcode`; Unix home uses `$HOME`, Windows uses `%USERPROFILE%`) and structured environment overrides.

Bootstrap selects the immutable data root with `--data-dir` > `RCODE_DATA_DIR` > injected `DataRoot` > `<home>/.rcode`. There is no data root TOML field or `[data_store]` configuration section, and removed `shared_dir` and `local_dir` keys are rejected as unknown.

If the default file is missing at startup and no explicit selector is set, they create a comment-only starter and its parent directories; if no data root or home is available, or creation fails, they warn and continue without a file using preset/built-in defaults.

`RCODE_CONFIG` is the highest-priority selector and overrides the default; explicitly selected missing files fail startup rather than being created. `rcode-minimal` has no configuration loader and reads neither source.

See the [configuration overview](/configuration/) for full selector precedence. For common settings, see [LLM providers](/configuration/llm-providers), [agent runtime](/configuration/agent-runtime), [tool runtime](/configuration/tool-runtime), [chatbot CLI](/configuration/frontend-cli), [daemon frontend](/configuration/frontend-daemon), and [observability](/configuration/observability).

The shared `/config` command is registered only by the optional `rcode-config-command` extension, which the chatbot and daemon include. Frontends do not synthesize it: a custom composition without the extension has no `/config` command.

The extension does not require `rcode-config-loader`; without the Loader, `/config show` can display only owner-attested built-in defaults, while status, editing, saving, and reload are unavailable (`CCM-API-01`).

`/config reload` is the shared explicit reload action and `/reload` is not an alias or command; a daemon's direct `config.reload` RPC remains unchanged.

Chatbot and daemon include `rcode-session-store` and `rcode-data-store`; minimal includes neither. The session store defaults to JSONL under `<DataRoot>/workspaces/<uuid-v4>/sessions/<id>/`, while DataStore uses fixed `shared` and `local` subtrees plus UUID workspace roots under that root. Legacy `<DataRoot>/local/sessions/` data is never read, migrated, or deleted. See [session store](/configuration/session-store) and [data store](/configuration/data-store).

Both presets also include `rcode-context-management`, which adds `/context`, `/compact`, five independent context status keys, `context://`, image normalization, and default usage-threshold/provider-overflow triggers. Minimal includes none of these features. See [context management](/configuration/context-management).

Chatbot and daemon also include `rcode-provider-command` for registered account handlers; minimal does not (`PCM-EXC-01`). The command does not itself supply a handler. See [provider accounts](/presets/chatbot#provider-accounts).

Chatbot and daemon also include `rcode-llm-balancer` for virtual provider groups and `/balance`, alongside `/usage` from `rcode-llm-providers`; minimal omits them. See [usage limits](/configuration/llm-providers#usage-limits) and [LLM balancer](/configuration/llm-balancer).

Compositions using the Loader explicitly select that registered instance as the configuration source coordinator with `EngineBuilder::with_config_source_coordinator("config_loader")`. Only that instance receives the private source authority for startup replacement and full source-mode reloads.

All public whole-document `ConfigStore` write entry points are removed, even for hot settings, with no compatibility shim or hot-only fallback. Extension contributions likewise cannot change restart-required configuration.

None of the presets uses a global checkpoint, startup snapshot restore, or global lifecycle state store. Startup initializes validated extensions and the data root; sessions load only when attached through the active store.

Restart is passive: startup never automatically retries interrupted turns, resumes child conversations, or replays dispatched work. Explicit retry and resume use `/retry`, daemon `turn.retry`, and the `resume_subagent` tool where supported; see the [lifecycle guide](/guide/lifecycle) and [agent runtime configuration](/configuration/agent-runtime#recovery-and-explicit-retry).

Graceful shutdown uses ordered drain and owner-local flush instead of checkpoint commit. See the [lifecycle guide](/guide/lifecycle#graceful-shutdown) for drain deadlines and timeout behavior.

## Choose a preset

- [Use `rcode-chatbot`](/presets/chatbot) for an interactive terminal session. The default is a plain line-oriented CLI; build with the `tui` feature to use the full-screen interface when both standard input and output are terminals.
- [Use `rcode-daemon`](/presets/daemon) when another program needs to create sessions, submit turns, or receive session events over JSON-RPC.
- [Use `rcode-minimal`](/presets/minimal) when you want a clean binary composition to extend with the crates your application needs.

For a first run of the configuration-enabled presets, see [Getting Started](/guide/getting-started).