---
title: Getting Started
description: Install the toolchain, configure an LLM provider, choose a frontend, and run rcode-chatbot.
---

# Getting Started

## Source checkout

Clone the upstream [`rcodeai/rcode`](https://github.com/rcodeai/rcode) repository with `--recurse-submodules` so both pinned vendor forks are checked out: `rcode/vendor/rubash` (with its nested `third_party/bash` submodule) and `rcode/vendor/omp-edit`.

```sh
git clone --recurse-submodules https://github.com/rcodeai/rcode.git
```

If you cloned your own fork without submodules, run `git submodule update --init --recursive` from the repository root. Re-run it after pulling or switching revisions that change a submodule pointer, before any Cargo command.

Source archives such as GitHub zip or tarball downloads omit submodule contents; clone the repository instead.

## Prerequisites

- **Rust toolchain:** use the `stable` channel, Rust **1.99+**, and edition `2021`, as configured in [`rcode/rust-toolchain.toml`](https://github.com/rcodeai/rcode/blob/main/rcode/rust-toolchain.toml) and [`rcode/Cargo.toml`](https://github.com/rcodeai/rcode/blob/main/rcode/Cargo.toml).
- **C compiler:** a native C compiler (`clang`, `gcc`, or MSVC build tools) is required for native build dependencies, including the vendored grammar code in `rcode/vendor/omp-edit`.
- **Cargo commands:** run repository-root Cargo aliases (`cargo rcode-preset`, `cargo rcode-<command>`) from the repository root; they are defined in the repository-root `.cargo/config.toml`. Direct stock Cargo commands target `rcode/Cargo.toml` or a preset with `--manifest-path rcode/presets/<preset>/Cargo.toml` from the repository root.
- **LLM credentials:** when `rcode-chatbot` or `rcode-daemon` invokes an LLM, provide an API key environment variable such as `OPENAI_API_KEY` or `ANTHROPIC_API_KEY`, or configure an `openai_compat` endpoint such as a local server.

> **Offline build note:** `rcode-build` runs `cargo metadata --offline --locked` during preset builds, which inspects `[dev-dependencies]` as well as runtime dependencies.
>
> On a fresh Cargo cache, run `cargo fetch --locked --manifest-path rcode/presets/<preset>/Cargo.toml` from the repository root once before `cargo build` or `cargo run`. This caches `Cargo.lock` dependencies (including dev-dependencies) locally before `build.rs` runs.
>
> Keep each authored preset's `Cargo.lock` under `rcode/presets/` up to date when modifying dependencies.
>
> `cargo rcode-preset` variants use an independent lockfile under `rcode/presets/.local/<preset>/`: a missing local lock is initialized from the source preset lock when present, and an existing local lock is never refreshed from the source.
>
> Cargo flags such as `--offline`, `--locked`, and `--frozen` after the preset apply to that local copy.
>
> The outer alias bootstrap always uses `--locked` against `rcode/Cargo.lock` and fails if it needs updating. User extensions are standalone crates with their own lockfiles; presets resolve them under the consuming preset or generated variant lockfile.

## Configure `~/.rcode/shared/config.toml`

`rcode-chatbot` and `rcode-daemon` do **not** auto-register an LLM provider just because `OPENAI_API_KEY` is set. Declare at least one provider under `[llm_providers.providers.<id>]`.

The default agent primary target is `openai/gpt-4o-mini:default` (provider `"openai"`, model `"gpt-4o-mini"`, thinking level `"default"`, meaning unspecified upstream thinking). Overriding it via `[agent_runtime]` defaults affects future session captures and resets: unroled sessions sample current defaults, while a selected main role uses frozen role-adjusted defaults. Reloads never change settings already captured by a session.

By default, `rcode-chatbot` and `rcode-daemon` read `<DataRoot>/shared/config.toml`. Under the default data root `~/.rcode`, this is `~/.rcode/shared/config.toml` (`$HOME/.rcode/shared/config.toml` on Unix; `%USERPROFILE%\.rcode\shared\config.toml` on Windows).

Bootstrap selects the data root with `--data-dir` > `RCODE_DATA_DIR` > injected `DataRoot` > `<home>/.rcode`. It is not a configuration field, and an explicit root that conflicts with an injected `DataRoot` fails startup. There is no `[data_store]` TOML section; removed `shared_dir` and `local_dir` keys are rejected as unknown.

If no explicit path selector is set and the file is missing, startup creates the parent directories and a comment-only starter without overwriting existing files. Add the provider shown below to that file—the starter has no active settings.

If no data root or home is available, or default-file creation fails, startup logs a warning and continues without a config file using preset/built-in defaults.

`RCODE_CONFIG` is the highest-priority path selector; it overrides `RCODE__CONFIG_LOADER__PATH` and preset-supplied `config_loader.path`. Explicitly selected missing files fail startup rather than being auto-created.

```toml
[llm_providers.providers.openai]
kind = "openai"
# api_key_env defaults to "OPENAI_API_KEY" for kind = "openai".
# A non-empty environment value overrides api_key; if unset or empty, api_key is used.
# Optional fallback from a secret manager:
# api_key = "!op read op://Personal/OpenAI/api-key"
# A literal key also works, but avoid committing raw secrets:
# api_key = "sk-..."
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

`api_key` is an optional fallback. The environment variable named by `api_key_env`—or `OPENAI_API_KEY` for `openai` and `ANTHROPIC_API_KEY` for `anthropic` when that field is omitted—always overrides `api_key` when set and non-empty. If that variable is unset or empty, rcode uses `api_key`.

You can set it to a literal such as `"sk-..."` or a secret-manager command such as `"!op read ..."` or `"!pass show ..."`. For security, prefer `api_key_env` or a secret-manager command over hardcoding raw keys in `config.toml`.

For file discovery and precedence, see the [configuration overview](/configuration/). Provider and model settings are in [LLM providers](/configuration/llm-providers); agent model selection and behavior are covered in [agent runtime](/configuration/agent-runtime).

## Choose CLI or TUI

`rcode-chatbot` starts as a line-oriented CLI. The full-screen TUI is optional: enable the `tui` feature, and it activates automatically when both stdin and stdout are attached to a terminal.

## Run `rcode-chatbot`

From the repository root, use the repository-root Cargo aliases (do not `cd rcode` first). `cargo rcode-preset` forwards the invocation working directory to Cargo and the launched program, so running from the repository root gives the chatbot the repository root as its working directory:

```sh
# Populate Cargo's local cache (including dev-dependencies read by rcode-build) on a fresh environment
cargo fetch --locked --manifest-path rcode/presets/chatbot/Cargo.toml

export OPENAI_API_KEY="sk-..."

# Local composition (includes local user_extensions/*; independent variant lockfile)
cargo rcode-preset run chatbot

# Opt-in full-screen TUI (activates automatically when stdin and stdout are a TTY)
cargo rcode-preset run chatbot --features tui

# Direct stock build (authored preset dependencies only, no local composition)
cargo run --release --manifest-path rcode/presets/chatbot/Cargo.toml
cargo run --release --manifest-path rcode/presets/chatbot/Cargo.toml --features tui
```

`cargo rcode-preset build` and `run` default to the `--release` profile. Use `--dev` before `--` to select the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`).

Explicit Cargo `--release`, `-r`, or `--profile` selections are honored without injecting another profile, and combining `--dev` with another profile selection is rejected.

Arguments after `--` are never profile selectors. Direct stock Cargo commands and `cargo rcode-<command>` workspace aliases do not inject a profile and remain unchanged.

## Shell and file approvals on first run

The chatbot uses managed `shell`, `read`, `write`, and `edit` tools instead of the removed `execute_command` tool. Shell commands run Bash-compatible syntax in a dedicated worker process and ask by default. Built-in file operations follow `tool_runtime.file_policy`; unmatched targets allow inside the workspace and ask outside. Narrowed child workspaces deny outside their ceiling.

Prompts show shell commands, executing dialect, and rule-blocked operations as inert text. File prompts show the action, workspace, requested path, resolved target, move destination, and any display-only preview without reading the target to build the prompt. Each shell call supplies a short intent description of at most 32 Unicode scalar values; Plain prints it as an escaped `Description:` line. Noninteractive input never grants approval.

Plain displays a fresh per-request short decimal code and requires `allow <code>` (for example `allow 4821`) to approve; bare `allow` or a stale code is rejected. Plain offers Deny and Deny with feedback and handles requests sequentially.

Previews are display-only submitted context, never an applied result. When a read preview has no explicit bounds, it labels the default first `default_read_chars` characters from the invocation-captured budget (`8000` by default). A value of `0` reports that the default character cap is disabled within the output budget rather than showing `First 0 characters`; explicit inclusive bounds list their ranges and ignore `default_read_chars`. Older previews lacking the field use `8000`.

Edit preimage previews identify the full pre-edit read, write previews carry the complete submitted content, and edit previews include the mode and effective instructions. A `read` preview may also carry reviewer-only optional `content` (`{ format, text }`, with `format` `"plain"` or `"markdown"`), omitted when absent or unsupported. Plain prints the complete selected text with controls escaped and line breaks preserved.

When `read.content` is present, clients show `content.text` under the range label: `plain` stays inert without Markdown or syntax interpretation, while `markdown` uses sanitized Markdown. TUI compact details wrap and clip to at most eight painted rows and half the screen with an overflow indicator; `F2` opens the full scrollable body. Preview content never grants authority, and stale post-approval configuration epochs deny the read without exposing changed content.

The TUI draws a bordered approval panel above the status bar that sits above the prompt and input bar. It keeps that status bar, the configured prompt, and the original input in place. The panel shows the short description in its top border and separates request details with divider lines, then frames `Approve` and `Reject & Send what to do instead`; file requests use the same frame with preview highlighting where available.

Selecting `Reject & Send what to do instead` immediately focuses an independent feedback draft in the real input bar, with no second `Enter`; the `Approve` label then reads `Esc to Approve`. Empty `Enter` denies without advice, nonblank input submits rejection with that advice, and `Esc` returns to selection with `Approve` selected, restoring the original draft. `F2` opens the full details popup, which includes the complete description.

With multiple pending TUI approvals, the upper right shows the active position and count, and `Ctrl+Left` and `Ctrl+Right` cycle between them, including while editing feedback or viewing details; each request keeps its own draft and scroll state. Plain handles approvals sequentially. Only explicit rejection counts as manual denial; interruption or missing responders refuse automatically as unavailable.

Time spent waiting on an approval prompt does not count against the call's hard execution timeout or the shell worker budget; once you answer, the remaining time resumes. With default Auto settings, a long-unanswered prompt can still cause a background handoff, and its acknowledgement explicitly says it timed out awaiting user approval rather than stalled work.

Conservative built-in allows still run without prompting. Add `[shell]` rules to allow or deny specific operations; see [Shell configuration](/configuration/shell). Add `[[tool_runtime.file_policy]]` rules and choose `tool_runtime.edit_mode` (`replace`, `patch`, `apply_patch`, `hashline`, or `sloppy`) and optional `[[tool_runtime.edit_rules]]`; edit selection applies at `NewSession` without a restart. Removed `execute_command` settings are not compatible. Daemon clients must subscribe to `approval.*` for each live session.

## Default data locations

The chatbot and daemon presets use JSONL session storage by default. Session data is stored under `<DataRoot>/workspaces/<uuid-v4>/sessions/<session_id>/` (`~/.rcode/workspaces/<uuid-v4>/sessions/<session_id>/` under `~/.rcode`), where `<uuid-v4>` is a fresh workspace UUID bound to the canonical directory by `metadata.json`. Legacy `<DataRoot>/local/sessions/` data is never read, migrated, or deleted.

Both presets also include `rcode-data-store`, which provides the root `DataStore` service over that single data root. Its fixed shared and local subtrees are `<DataRoot>/shared` and `<DataRoot>/local`; there are no `data_store.shared_dir` or `data_store.local_dir` settings. `rcode-minimal` composes no storage or data store and has no global checkpoint or startup restore.

The chatbot and daemon presets also compose the optional Vault service. Its single `redb` database defaults to `<DataRoot>/local/vault.db`, and its private master-key file, used only in file custody, defaults to `<DataRoot>/local/vault.key`; the master key otherwise lives in the OS credential service.

Startup registers Vault without storage I/O, so these files are created or opened only on the first vault operation and may not exist while nothing uses the vault.

Configure `[vault]` with `store_path`, `key_path`, and tri-state `system_storage`; all vault fields require a restart, and an explicit `system_storage` mismatch at first use migrates custody automatically.

See the [chatbot vault section](/presets/chatbot#local-encrypted-vault-and-macos-keychain) and [daemon vault section](/presets/daemon#vault-and-macos-keychain).

The default data root is `~/.rcode`. Bootstrap selects it with `--data-dir` > `RCODE_DATA_DIR` > injected `DataRoot` > `<home>/.rcode`. It is not a TOML field, requires a restart to change, and never moves or copies existing data; removed `data_store.shared_dir` and `data_store.local_dir` keys are rejected as unknown.

For default `~` paths, rcode uses `HOME` on Unix and `USERPROFILE` on Windows. Setting `session_store.data_dir` requires a restart, uses `<data_dir>/sessions/<id>/` outside workspace storage, and never moves existing data. Omitted Vault paths follow the selected data root; explicit `~/` paths resolve from the process home.

See [session store configuration](/configuration/session-store), [data store configuration](/configuration/data-store), and the [lifecycle guide](/guide/lifecycle) for startup and shutdown behavior.

Restart does not automatically resume or retry interrupted work; explicit retry, child resume, and crash durability rules are in the lifecycle guide.

`rcode-chatbot` and `rcode-daemon` accept only the bootstrap `--data-dir <path>` option (also `--data-dir=<path>`) and no subcommands. They read `<DataRoot>/shared/config.toml` by default (`~/.rcode/shared/config.toml` under the default root, or the explicitly selected file) plus structured environment overrides. `RCODE_CONFIG` is the highest-priority config path selector. `rcode-minimal` has no configuration loader and no data-root bootstrap.

See the [presets overview](/presets/) for commands and the [lifecycle guide](/guide/lifecycle) for signals, reloads, and shutdown behavior.
