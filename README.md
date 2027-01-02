# rcode

[![Rust](https://img.shields.io/badge/Rust-1.99%2B%20(stable)-dea584?logo=rust&logoColor=white)](rcode/rust-toolchain.toml)
[![Edition](https://img.shields.io/badge/Edition-2021-blue)](rcode/Cargo.toml)
[![Architecture](https://img.shields.io/badge/Architecture-Microkernel%20%2B%20Extensions-0969da)](rcode/architecture.spec.md)
[![TLS](https://img.shields.io/badge/TLS-pure--Rust%20rustls-success)](rcode/Cargo.toml)
[![Presets](https://img.shields.io/badge/Presets-minimal%20%7C%20chatbot%20%7C%20daemon-6f42c1)](rcode/presets/spec.md)
[![Docs](https://img.shields.io/badge/Docs-VitePress-4f46e5)](https://rcodeai.github.io/rcode/)

**rcode** is an extensible, spec-driven AI coding agent written in Rust. It pairs an async microkernel with compile-time extensions and standalone binaries, so tools, providers, storage, and frontends can be composed without changing the core.

## Highlights

- Async Rust microkernel with structured lifecycle, typed services, events, and hooks.
- Compile-time extension discovery with no dynamic loader or scripting runtime.
- Pure-Rust HTTPS/TLS using `rustls`.
- Append-only JSONL session storage, a bootstrap-selected data root with fixed shared/local storage, and graceful shutdown without global checkpoints.
- Reversible context compaction, measured context status, bounded image inputs, and model preset aliases.
- Three standalone presets for an interactive CLI, a daemon, or a custom composition.

## Documentation

Read the [rcode documentation site](https://rcodeai.github.io/rcode/) for configuration, chatbot and daemon usage, extension authoring, and development/testing. The VitePress source is available locally in [`docs/`](docs/index.md).

Reference tables for configuration sections, official extensions, and shared slash commands are generated on demand (gitignored) from code and doc comments via `cargo rcode-docs`; `cargo rcode-doc` remains Rustdoc.

## Get the Source

Clone the upstream [`rcodeai/rcode`](https://github.com/rcodeai/rcode) repository with `--recurse-submodules` so both pinned vendor forks are checked out: `rcode/vendor/rubash` (with its nested `third_party/bash` submodule) and `rcode/vendor/omp-edit`.

```sh
git clone --recurse-submodules https://github.com/rcodeai/rcode.git
```

If you cloned your own fork without submodules, run `git submodule update --init --recursive` from the repository root. Re-run it after pulling or switching revisions that change a submodule pointer, before any Cargo command.

Source archives such as GitHub zip or tarball downloads omit submodule contents; clone the repository instead.

Builds require a stable Rust toolchain and a C compiler (`clang`, `gcc`, or MSVC build tools) for native build dependencies, including the vendored grammar code in `rcode/vendor/omp-edit`.

## Quick Start

Configure the default file at `~/.rcode/shared/config.toml` (`$HOME/.rcode/shared/config.toml` on Unix, `%USERPROFILE%\.rcode\shared\config.toml` on Windows). This path is `<DataRoot>/shared/config.toml` under the default data root `~/.rcode`. Select another root with `--data-dir` or `RCODE_DATA_DIR`; precedence is `--data-dir` > `RCODE_DATA_DIR` > injected `DataRoot` > `~/.rcode`.

When `rcode-chatbot` or `rcode-daemon` starts without a higher-priority path selector, it creates the parent directories and a comment-only starter file if this default file is missing.

Add the provider below to the file; the generated template contains no active settings. If no data root or home is available, or file creation fails, startup logs a warning and continues without a config file using preset/built-in defaults.

`RCODE_CONFIG=/path/to/custom-config.toml` overrides the default and has the highest selector precedence. Other explicit selectors include `RCODE__CONFIG_LOADER__PATH` and preset-supplied `config_loader.path`; a missing explicitly selected file fails startup rather than being auto-created.

```toml
[llm_providers.providers.openai]
kind = "openai"
```

Then run the chatbot from the repository root using the repository-root Cargo aliases (do not `cd rcode` first):

```sh
export OPENAI_API_KEY="sk-..."
cargo rcode-preset run chatbot
```

`cargo rcode-preset <command> <preset>` supports `build`, `run`, `check`, `test`, `clippy`, `doc`, `tree`, and `clean`.

It composes local `user_extensions/` crates into a generated variant under `rcode/presets/.local/<preset>/` with an independent Cargo lockfile. A missing local lock is seeded once from the source preset lock when present, and an existing local lock is never refreshed from the source preset lock.

Each user extension is also a standalone crate with its own `Cargo.lock`; it is not tested by workspace aliases. The outer `cargo rcode-preset` bootstrap always uses `--locked` against `rcode/Cargo.lock` and fails if that lock needs updating. Options after the preset constrain the generated variant, not the bootstrap.

Direct stock builds remain available with `cargo run --release --manifest-path rcode/presets/chatbot/Cargo.toml` (add `--features tui` for the TUI).

`cargo rcode-preset build` and `run` default to `--release`; pass `--dev` before `--` for the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`).

Explicit Cargo `--release`, `-r`, or `--profile` selections are honored (do not combine `--dev` with another profile). Arguments after `--` are never profile selectors. Direct stock Cargo commands and `cargo rcode-<command>` workspace aliases do not inject a profile and remain unchanged.

Repository-root workspace aliases such as `cargo rcode-test` and `cargo rcode-build` target `rcode/Cargo.toml` and preserve Cargo options. See the [development guide](docs/developer/development.md) for commands and stock versus local test semantics.

Chatbot and daemon also support physical provider quota reports and virtual provider groups. Use `/usage` to inspect reported limits, `/balance` to inspect groups, and `/balance rebalance` to plan safe redistribution. See [usage limits](docs/configuration/llm-providers.md#usage-limits) and [LLM balancer](docs/configuration/llm-balancer.md) for configuration and failover.

Daemon clients can use [`provider.usage`, `balance.show`, and `balance.rebalance`](docs/presets/daemon.md) directly.

Chatbot and daemon include `/provider` for independently registered account handlers; the command itself adds no handler. List families, methods, and accounts with `/provider ls`, then use the [provider account commands](docs/presets/chatbot.md#provider-accounts) for login, reauthorization, cancellation, logout, supported removal, and reconciliation.


## Configuration Editor

The `rcode-config-command` extension registers the shared caller-bound `/config` command. In `rcode-chatbot` it is available in Plain and optional TUI mode; daemon clients use `command.list`, `command.complete`, and `command.execute` rather than a separate editor RPC.

`/config` is shorthand for `/config show`. Scoped forms are `/config show [path] [options] [--scope global|workspace]`, `/config status [--scope global|workspace]`, `/config set [--target project-shared|project-local] <path> <raw TOML>`, `/config unset <path> [--target ...]`, and `/config save [confirm] [--target ...]`, plus `/config reload`. Put `--target` before the raw TOML value in `set`.

`--scope` selects only the inspection or status `ConfigScope` lookup (`global` by default); it never redirects writes. `--target` routes `set`/`unset`/`save` to the attached Session's project Shared (`.rcode/config.toml`) or Local (`.rcode/config.local.toml`) temporary overlay, while omitting `--target` uses the process-root Global `Temp` overlay and global save. `--scope` does not imply `--target`.

Workspace lookup and project targets resolve exclusively from the attached Session's trusted `session_id` and its canonical persisted working directory. There is no `--workspace` option or directory argument. Without a resolvable Session directory or active workspace projection, workspace operations fail with private unavailable feedback before editor admission, never falling back to global rows.

`/config reload` is the shared reload action (the daemon's direct `config.reload` JSON-RPC method is unchanged); `/reload` is not an alias or registered command.

`/config show` selects verified registered keys by complete decoded path-segment prefix and accepts one optional trailing separator. Its classification options are `--source`, `--apply`, `--pending`, `--origin`, `--default`, and `--effective-origin`.

Classification options are optional, non-repeatable, and take one separate single-token value in any order alongside the optional path. Missing values, unknown or duplicate options, and invalid values are rejected. The path and every specified option combine with AND over one authorized presentation batch before grouping.

`--source` accepts the seven global values `built-in-default`, `preset-default`, `file`, `preset-override`, `environment-override`, `extension-override`, `temporary-overlay` plus `project-shared` and `project-local`. `project-shared` matches `project_shared_file`, `project_shared_extension`, or `project_shared_temporary_overlay`; `project-local` matches their three Local counterparts. Row labels render all six exact `project-*` flag names, and `temporary-overlay` matches only process-root Global `Temp`. Removed `session-override` and `agent-override` choices do not exist.

`--effective-origin global|workspace|mixed` filters `row.effective_origin` and is distinct from `--origin true|false` (presence of the next-lower `origin` value). `--apply` accepts `immediate`, `next-use`, `next-turn`, `new-session`, `restart`, or `owner-defined`; `owner-defined` matches every owner-defined timing.

`--source` matches membership in effective source flags, never auxiliary provenance shown only on pending or origin annotations. `--apply restart` filters restart timing; `--pending true` filters a disclosed pending restart value. `pending` is the accepted desired value for an admitted restart difference, not the timing policy.

Project `Temp` edits take effect live only in that workspace projection. Project writes require verified `FieldScope::Workspace` opt-in and flat region grants: `config.shared` or `config.local` for ordinary fields, standalone `config.shared.skills`/`config.local.skills` for `skills.items`, and standalone `config.shared.mcp`/`config.local.mcp` for `mcp.servers`. Configuration edits can never grant these permissions.

Project saves cover only the selected workspace target bucket and write only its target file, reporting the target scope and `ProjectSaveOutcome` revision (`Saved`) without claiming a global reload. A global `/config save` persists only Global `Temp`. Repeat the exact `--target` and attached session on `/config save confirm`: a wrong or omitted `--target` or changed/absent Session returns private mismatch feedback and leaves the original confirmation token and armed generation intact.

Boolean filters require `true` or `false`: `true` matches known presence, including a displayed false value, and `false` matches known absence. A withheld or otherwise unknown classification matches neither. For example, `--default true` matches `default: false`, while `--default false` matches `default: none`.

```text
/config show agent_runtime --source file --apply new-session --pending false
/config show --source environment-override --origin true --default true agent_runtime
/config show frontend.daemon --apply restart --pending true
```

It displays only owner-approved safe values in sectioned TOML style with `default`/`apply`/`source` annotations plus `pending` and `origin` when applicable, and masks protected rows using fixed `<hidden>` markers.

`/config status` is value-free and lists only authorized public names and visible counts for pending restarts, unsaved overlay entries, and saved-but-masked entries.

For `/config set`, completion offers only static owner syntax hints (booleans, quoted values, explicitly allowed quoted enum choices, and matching array forms, placing the cursor inside empty pairs) and never actual configured values or dynamically enumerated collection members.

`/config show` visibility is owner-decided: approved typed dynamic collections appear only at their static key, excluded members never hide public values, and selected inputs derived from `!command` or otherwise unproven remain withheld.

Filtered show matches only released presentation rows and never inspects raw values, displayed text, or ancestors: protected entries and unclassified nested-member results are excluded, empty sections are omitted, and no match returns one value-free message without hidden counts or reasons. Unfiltered output keeps `<hidden>` and `<withheld>` markers; malformed, unknown, or unsafe paths return fixed value-free feedback.

With the command extension but no configuration loader, `/config show` can display only owner-attested built-in defaults; status, editing, saving, and reload are unavailable. Filtering applies to those defaults under the same rules. If a custom composition omits the command extension, no `/config` command is registered.

See the [chatbot guide](rcode/presets/chatbot/README.md#interactive-configuration) for show examples, path quoting, temporary edits, save confirmation, and privacy limits.

## Session Settings

Model defaults (`agent_runtime.default_provider`, `model_presets`, `default_model`, `default_thinking_level`, `fallback_models`), a selected main role (`agent_runtime.roles`), and edit selection (`tool_runtime.edit_mode`, `edit_rules`) apply at `NewSession` (`CQC-INV-90`). Each session captures them into immutable settings stored at `SessionMeta.extra[\"session_settings_v1\"]`; reloads affect future captures only.

A selected main role freezes its name and validated configuration, including prompt, at that setting. Roles are Ordinary metadata stored and visible in full `SessionMeta` responses, so never put secrets in role fields. An unroled session, including a legacy session, stores null.

`/model reset` updates current selections from reset defaults: frozen role-adjusted defaults for a roled session, current global defaults for an unroled session. It never changes captured settings.

Older stored sessions initialize missing settings on attach without re-resolving a selected role. Model preset aliases (`@name`) resolve against the session's captured `model_presets` map into ordered physical targets; sessions persist only physical targets. The settings object contains no credentials, is not conversation content, and never enters model requests.

## Context, Images, and Data

`rcode-chatbot` and `rcode-daemon` include context management. `/context` reports provider-measured usage without estimating missing counts; `/compact` performs reversible request compaction without rewriting canonical history. Automatic usage-threshold and provider-overflow triggers are enabled by default under `[context_management]`; see [context management](docs/configuration/context-management.md).

Image inputs accept single-frame PNG, JPEG, and WebP. The runtime detects the actual format, validates MIME and base64, enforces per-message and byte/pixel limits, and downsizes oversized images when possible. Chatbot uses `/attach <path>`; daemon clients send inline images with `turn.submit`. The `read` tool returns authorized images as typed attachments.

`tool_runtime.default_read_chars` (default `8000`, `NextUse`) caps the default unbounded text selection of `read` in Unicode scalar values. Setting it to `0` disables only that default cap and its omission hint; explicit bounds and the independent `max_output_chars` output budget, timeouts, and cancellation remain unchanged. Each invocation keeps the value it captured at admission, so committed reloads affect later calls only.

Chatbot and daemon include `rcode-data-store`, which provides the root `DataStore` service over one bootstrap-selected `DataRoot`. Its fixed shared and local subtrees hold extension directories and global namespaced small data. There is no `[data_store]` TOML section; removed `shared_dir` and `local_dir` keys are rejected as unknown settings.

One physical `DataRoot` supports only one rcode host owner at a time. The composition host must acquire exclusive lifetime root ownership before configuration or storage access and hold it until shutdown and all root I/O finish; concurrent multi-process sharing is unsupported. Custom external paths remain allowed, but sharing an external writable target across roots or processes is not protected by another root's lock.

Precedence is `--data-dir` > `RCODE_DATA_DIR` > injected `DataRoot` > `~/.rcode`. Session data lives exclusively in the session store: by default under `<DataRoot>/workspaces/<uuid-v4>/sessions/<id>/` in a UUID workspace bound by `metadata.json`, with small data in `session_data.jsonl`. Legacy `<DataRoot>/local/sessions/` trees are never read, migrated, or deleted. Global checkpoints and startup restore do not exist. See [data store](docs/configuration/data-store.md) and [session store](docs/configuration/session-store.md).

Default workspace JSONL moves run only on unloaded, unleased sessions: chatbot users run CLI-local `/workspace mv <from> <to>` or `/session mv <id> <to>`, and daemon clients call `workspace.move` or `session.move`. Relocating a whole workspace preserves prompt caches and MCP enable records under its unchanged UUID but never copies path-bound trust; moving one session across UUIDs clears only its prompt cache. Cross-device moves recover from transient journals before workspace-mode session operations.

## Presets

- [`rcode-chatbot`](rcode/presets/chatbot/README.md) — Interactive CLI with an optional TUI.
- [`rcode-daemon`](rcode/presets/daemon/README.md) — Headless JSON-RPC daemon.
- [`rcode-minimal`](rcode/presets/minimal/README.md) — Core-only minimal starting point for a custom composition.

See the [preset documentation](https://rcodeai.github.io/rcode/presets/) for configuration and usage details.

## Project Layout

- [`docs/`](docs/index.md) — VitePress documentation source.
- [`rcode/`](rcode/) — Rust workspace, extensions, and standalone presets.
- [`AGENTS.md`](AGENTS.md) — Project guidance and contribution rules.
