---
title: Getting Started
description: Install the toolchain, configure an LLM provider, choose a frontend, and run rcode-chatbot.
---

# Getting Started

## Prerequisites

- **Rust toolchain:** use the `stable` channel, Rust **1.99+**, and edition `2021`, as configured in [`rcode/rust-toolchain.toml`](https://github.com/rcodeai/rcode/blob/main/rcode/rust-toolchain.toml) and [`rcode/Cargo.toml`](https://github.com/rcodeai/rcode/blob/main/rcode/Cargo.toml). Run Cargo and rustup commands from `rcode/` so rustup discovers its `rust-toolchain.toml`. For a standalone preset, pass `--manifest-path` relative to `rcode/`.
- **LLM credentials:** when `rcode-chatbot` or `rcode-daemon` invokes an LLM, provide an API key environment variable such as `OPENAI_API_KEY` or `ANTHROPIC_API_KEY`, or configure an `openai_compat` endpoint such as a local server.

> **Offline build note:** `rcode-build` runs `cargo metadata --offline --locked` during preset builds. Keep each preset's `Cargo.lock` under `rcode/presets/` up to date, and make sure dependencies are available in Cargo's cache when building completely offline.

## Create `rcode.toml`

`rcode-chatbot` and `rcode-daemon` do **not** auto-register an LLM provider just because `OPENAI_API_KEY` is set. Declare at least one provider under `[llm_providers.providers.<id>]`. The default agent model uses provider `"openai"` and model `"gpt-4o-mini"`.

Create `rcode.toml` in the directory from which you will run the preset (the repository's `rcode/` directory in the commands below), or select a file with `RCODE_CONFIG=/path/to/rcode.toml`.

```toml
[llm_providers.providers.openai]
kind = "openai"
# api_key_env defaults to "OPENAI_API_KEY" for kind = "openai"
# base_url defaults to "https://api.openai.com/v1"

# Optional Anthropic example:
# [llm_providers.providers.anthropic]
# kind = "anthropic"
# api_key_env = "ANTHROPIC_API_KEY"

# Optional OpenAI-compatible example (e.g. Ollama / vLLM / DeepSeek):
# [llm_providers.providers.local]
# kind = "openai_compat"
# base_url = "http://127.0.0.1:11434/v1"
```

For file discovery and precedence, see the [configuration overview](/configuration/). Provider and model settings are in [LLM providers](/configuration/llm-providers); agent model selection and behavior are covered in [agent runtime](/configuration/agent-runtime).

## Choose CLI or TUI

`rcode-chatbot` starts as a line-oriented CLI. The full-screen TUI is optional: enable the `tui` feature, and it activates automatically when both stdin and stdout are attached to a terminal.

## Run `rcode-chatbot`

From the repository root, run the preset commands from `rcode/`:

```sh
cd rcode

export OPENAI_API_KEY="sk-..."

# Plain line-oriented CLI (default)
cargo run --release --manifest-path presets/chatbot/Cargo.toml

# Opt-in full-screen TUI (activates automatically when stdin and stdout are a TTY)
cargo run --release --manifest-path presets/chatbot/Cargo.toml --features tui
```

## Default data locations

The chatbot preset uses JSONL session storage by default. Session data is stored under `~/.rcode/sessions/<session_id>/data/`; its checkpoints are stored under `~/.rcode/checkpoints/chatbot/`. The daemon and minimal presets use their own checkpoint namespace directories under `~/.rcode/checkpoints/`.

For these default `~` paths, rcode uses `HOME` on Unix and `USERPROFILE` on Windows. Change the session-data and checkpoint roots with `session_store.data_dir` and `checkpoint.directory`; both take effect after a restart. See [session store configuration](/configuration/session-store), [checkpoint configuration](/configuration/checkpoint), and the [lifecycle guide](/guide/lifecycle) for restore and shutdown behavior.

Presets do not take CLI flags or subcommands; configuration comes from `rcode.toml` and environment variables. See the [presets overview](/presets/) for commands and the [lifecycle guide](/guide/lifecycle) for startup restore, signals, reloads, and shutdown behavior.
