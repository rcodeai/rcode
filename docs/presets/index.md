---
title: Presets
description: Compare the standalone rcode binary presets and choose one for your workflow.
---

# Presets

`rcode/presets/` contains ready-to-build, pre-composed Cargo binary projects. Each preset has its own `Cargo.toml` and `Cargo.lock` and is excluded from the `rcode/` root Cargo workspace (`exclude = ["presets/*"]` in the [workspace manifest](https://github.com/rcodeai/rcode/blob/main/rcode/Cargo.toml)). This keeps each preset's dependency resolution and lockfile independent from the root workspace.

| Preset | Binary | Purpose | Cargo features | Configuration loader | Shared `/config` | Checkpoint namespace |
| --- | --- | --- | --- | --- | --- | --- |
| [Chatbot](/presets/chatbot) | `rcode-chatbot` | Interactive multi-session assistant with a line-oriented CLI and optional full-screen TUI | Default build has no optional features; `tui` enables the TUI | Yes: default `~/.rcode/shared/config.toml` and environment overrides | Yes: `rcode-config-command` | `chatbot` |
| [Daemon](/presets/daemon) | `rcode-daemon` | Headless multi-session service with JSON-RPC 2.0 transports and scheduled triggers | No optional features (`default = []`) | Yes: default `~/.rcode/shared/config.toml` and environment overrides | Yes: `rcode-config-command` | `daemon` |
| [Minimal](/presets/minimal) | `rcode-minimal` | Small core-and-checkpoint starting point for a custom binary | No optional features (`default = []`) | No | No | `minimal` |

## Shared behavior

None of the preset binaries accepts command-line flags or subcommands. `rcode-chatbot` and `rcode-daemon` read `~/.rcode/shared/config.toml` by default (Unix: `$HOME/.rcode/shared/config.toml`; Windows: `%USERPROFILE%\.rcode\shared\config.toml`) and structured environment overrides. If the default file is missing at startup and no explicit selector is set, they create a comment-only starter and its parent directories; if home lookup or creation fails, they warn and continue without a file using preset/built-in defaults. `RCODE_CONFIG` is the highest-priority selector and overrides the default; explicitly selected missing files fail startup rather than being created. `rcode-minimal` has no configuration loader and reads neither source. See the [configuration overview](/configuration/) for full selector precedence. For common settings, see [LLM providers](/configuration/llm-providers), [agent runtime](/configuration/agent-runtime), [chatbot CLI](/configuration/frontend-cli), [daemon frontend](/configuration/frontend-daemon), and [observability](/configuration/observability).

The shared `/config` command is registered only by the optional `rcode-config-command` extension, which the chatbot and daemon include. Frontends do not synthesize it: a custom composition without the extension has no `/config` command. The extension does not require `rcode-config-loader`; without the Loader, `/config show` can display only owner-attested built-in defaults, while status, editing, and saving are unavailable (`CCM-API-01`).

All three presets use `rcode-checkpoint-support`. Chatbot and daemon auto-discover the extension and provide the `chatbot` or `daemon` `CheckpointNamespace` before initialization; minimal excludes the exact package name `rcode-checkpoint-support` from discovery and registers `CheckpointSupport` manually with the `minimal` namespace. Startup restores the latest complete generation before normal work begins; it fails rather than silently starting with empty state if the backend is missing, another process holds the same namespace lock, or the latest generation is corrupt or incompatible (`CSP-API-01`, `PRE-INV-02`, `BLD-API-02`).

Restoring persisted state is passive: startup never automatically retries interrupted turns, resumes child conversations, or replays dispatched work. Explicit retry and resume use `/retry`, daemon `turn.retry`, and the `resume_subagent` tool where supported; see the [lifecycle guide](/guide/lifecycle) and [agent runtime configuration](/configuration/agent-runtime#recovery-and-explicit-retry).

For details about when checkpoints are restored and saved during a normal shutdown, see the [lifecycle guide](/guide/lifecycle).

## Choose a preset

- [Use `rcode-chatbot`](/presets/chatbot) for an interactive terminal session. The default is a plain line-oriented CLI; build with the `tui` feature to use the full-screen interface when both standard input and output are terminals.
- [Use `rcode-daemon`](/presets/daemon) when another program needs to create sessions, submit turns, or receive session events over JSON-RPC.
- [Use `rcode-minimal`](/presets/minimal) when you want a clean binary composition to extend with the crates your application needs.

For a first run of the configuration-enabled presets, see [Getting Started](/guide/getting-started).