---
title: Extensions
description: Official extension crates and the custom extension workflow.
---

# Extending rcode

`rcode` supports custom tools, hooks, providers, and configuration namespaces without modifying `rcode/core/`, `rcode/protocol/`, or `rcode/extensions/`. Official extensions live under `rcode/extensions/` and export `create_extension` through `[package.metadata.rcode]`.

`rcode-build` inspects active direct Cargo dependencies that declare `[package.metadata.rcode]` and generates deterministic static registration code at build time. Extensions are linked at compile time; discovery uses neither `dlopen` nor a scripting runtime.

## Official extensions

| Crate | Path | Responsibility | Named tools or adapters |
| :--- | :--- | :--- | :--- |
| `rcode-agent-runtime` | [`rcode/extensions/agent_runtime/`](https://github.com/rcodeai/rcode/tree/main/rcode/extensions/agent_runtime/) | Multi-session agent loop, LLM↔tool iteration, hierarchical subagents, mailboxes, and concurrency limits | — |
| `rcode-session-store` | [`rcode/extensions/session_store/`](https://github.com/rcodeai/rcode/tree/main/rcode/extensions/session_store/) | Session and history persistence: `memory` and append-only `jsonl` with a multi-process lease | — |
| `rcode-llm-providers` | [`rcode/extensions/llm_providers/`](https://github.com/rcodeai/rcode/tree/main/rcode/extensions/llm_providers/) | Provider streaming and tool-calling adapters for OpenAI Responses, Anthropic Messages, OpenAI-compatible Chat Completions (including opt-in DeepSeek/Kimi Chat dialects), and DeepSeek Responses | `openai`, `anthropic`, `openai_compat`, `deepseek_responses` |
| `rcode-tool-runtime` | [`rcode/extensions/tool_runtime/`](https://github.com/rcodeai/rcode/tree/main/rcode/extensions/tool_runtime/) | Tool registry, schema validation, workspace policy, and parallel batches | `read_file`, `write_file`, `execute_command`, `spawn_subagent` |
| `rcode-config-loader` | [`rcode/extensions/config_loader/`](https://github.com/rcodeai/rcode/tree/main/rcode/extensions/config_loader/) | Layered defaults, TOML, and `RCODE__*` overrides; file watch, `SIGHUP`, and programmatic atomic reload | — |
| `rcode-frontend-cli` | [`rcode/extensions/frontend_cli/`](https://github.com/rcodeai/rcode/tree/main/rcode/extensions/frontend_cli/) | Multi-session interactive CLI with streaming output, slash commands, turn cancellation, and opt-in `tui` | — |
| `rcode-frontend-daemon` | [`rcode/extensions/frontend_daemon/`](https://github.com/rcodeai/rcode/tree/main/rcode/extensions/frontend_daemon/) | Headless JSON-RPC 2.0 / NDJSON server over loopback TCP, stdio, or Unix socket, plus scheduled triggers | — |
| `rcode-observability` | [`rcode/extensions/observability/`](https://github.com/rcodeai/rcode/tree/main/rcode/extensions/observability/) | Read-only structured tracing, token usage, tool latency, subagent execution tree, and reload auditing | — |

The tools and adapters column lists the named built-ins and provider adapters from the project overview; `—` means none are named there.

## Author a user extension

1. Read the [User Extension Authoring Guide](https://github.com/rcodeai/rcode/blob/main/rcode/user_extensions/README.md), including its `UEXT-INV-01..06` invariants.
2. Copy [`rcode/user_extensions/starter_template/`](https://github.com/rcodeai/rcode/tree/main/rcode/user_extensions/starter_template/) (see its [README](https://github.com/rcodeai/rcode/blob/main/rcode/user_extensions/starter_template/README.md)):

   ```sh
   cd rcode
   cp -R user_extensions/starter_template user_extensions/my_extension
   ```

3. In `user_extensions/my_extension/Cargo.toml`, keep `[package.metadata.rcode] entry = "create_extension"` and export:

   ```rust
   pub fn create_extension() -> CoreResult<Arc<dyn Extension>>
   ```

4. From `rcode/`, copy a standalone preset, such as `presets/minimal/` (see the [minimal template guide](/presets/minimal)) or `presets/chatbot/`, to `presets/my_preset/`. Add the extension crate under `[dependencies]` in `presets/my_preset/Cargo.toml`. `rcode-build` discovers and links it automatically.

## Status bar providers

In `init`, a custom extension can obtain the shared root `StatusBarRegistry` through `scope.get_or_init_service` and register a `StatusBarItemProvider` under a unique key. The synchronous `value` callback receives the current `Scope` and optional `SessionId`; it must not perform I/O. Publish `topics::STATUS_BAR_UPDATED` when a value changes: set `session_id` and `key` for a session/item update, or leave them `None` for a global/all-item refresh. See [shared frontend templates and daemon projections](/configuration/frontend#tui-providers-daemon-status-apis-and-prompt-distinction) and [daemon status RPC](/presets/daemon#methods).

See the [architecture guide](/developer/architecture) for extension and protocol boundaries and the [configuration overview](/configuration/) for user-editable settings and reload behavior.
