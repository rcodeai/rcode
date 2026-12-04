---
title: Presets
description: Compare the standalone rcode binary presets and choose one for your workflow.
---

# Presets

`rcode/presets/` contains ready-to-build, pre-composed Cargo binary projects. Each preset has its own `Cargo.toml` and `Cargo.lock` and is excluded from the `rcode/` root Cargo workspace (`exclude = ["presets/*"]` in the [workspace manifest](https://github.com/rcodeai/rcode/blob/main/rcode/Cargo.toml)). This keeps each preset's dependency resolution and lockfile independent from the root workspace.

| Preset | Binary | Purpose | Cargo features | Configuration loader | Checkpoint namespace |
| --- | --- | --- | --- | --- | --- |
| [Chatbot](/presets/chatbot) | `rcode-chatbot` | Interactive multi-session assistant with a line-oriented CLI and optional full-screen TUI | Default build has no optional features; `tui` enables the TUI | Yes: `rcode.toml` and environment overrides | `chatbot` |
| [Daemon](/presets/daemon) | `rcode-daemon` | Headless multi-session service with JSON-RPC 2.0 transports and scheduled triggers | No optional features (`default = []`) | Yes: `rcode.toml` and environment overrides | `daemon` |
| [Minimal](/presets/minimal) | `rcode-minimal` | Small core-and-checkpoint starting point for a custom binary | No optional features (`default = []`) | No | `minimal` |

## Shared behavior

None of the preset binaries accepts command-line flags or subcommands. The chatbot and daemon read settings from `rcode.toml` and environment variables; the minimal preset has no configuration loader and does not read either source. For common settings, see [LLM providers](/configuration/llm-providers), [agent runtime](/configuration/agent-runtime), [chatbot CLI](/configuration/frontend-cli), [daemon frontend](/configuration/frontend-daemon), and [observability](/configuration/observability).

All three presets register the file-backed checkpoint support with their own namespace. On startup, the latest complete checkpoint generation is restored before the preset begins its normal work. Startup fails rather than silently starting with empty state if the checkpoint backend is missing, another process holds the same namespace lock, or the latest generation is corrupt or incompatible.

For details about when checkpoints are restored and saved during a normal shutdown, see the [lifecycle guide](/guide/lifecycle).

## Choose a preset

- [Use `rcode-chatbot`](/presets/chatbot) for an interactive terminal session. The default is a plain line-oriented CLI; build with the `tui` feature to use the full-screen interface when both standard input and output are terminals.
- [Use `rcode-daemon`](/presets/daemon) when another program needs to create sessions, submit turns, or receive session events over JSON-RPC.
- [Use `rcode-minimal`](/presets/minimal) when you want a clean binary composition to extend with the crates your application needs.

For a first run of the configuration-enabled presets, see [Getting Started](/guide/getting-started).