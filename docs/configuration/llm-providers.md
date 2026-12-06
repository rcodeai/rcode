---
title: LLM Providers
description: Configure provider IDs, credentials, endpoints, and request defaults.
---

# LLM providers

An LLM provider is the connector that sends a model request to an API. Each configured provider has an **ID** that rcode uses for routing and a **kind** that selects the wire protocol. The ID and kind are different things: for example, `ollama` can be the ID while `openai_compat` is the kind.

Having `OPENAI_API_KEY` in the process environment does **not** automatically register an OpenAI provider. Add an entry under `llm_providers.providers`, then set `default_provider` in `[agent_runtime]` to that entry's ID (for example, `default_provider = "openai"`). See [Agent runtime](/configuration/agent-runtime) for the available fields and built-in defaults.

For `rcode-chatbot` and `rcode-daemon`, add provider entries to the default `~/.rcode/config.toml` (`$HOME/.rcode/config.toml` on Unix; `%USERPROFILE%\.rcode\config.toml` on Windows). If this file is missing and no higher-priority selector is set, startup creates parent directories and a comment-only starter. If home lookup or creation fails, startup warns and continues without a config file using preset/built-in defaults. `RCODE_CONFIG` is the highest-priority selector and overrides the default; an explicitly selected missing file fails startup rather than being created. See the [configuration overview](/configuration/) for the complete path-selector order.

## Provider fields

`[llm_providers]` is a partial table. If `providers` is omitted or empty, this extension registers no providers; it does not create an implicit OpenAI or Anthropic entry.

| Field | Type and default | Behavior and constraints |
| --- | --- | --- |
| `providers` | Map of provider ID to entry; defaults to `{}`. | Each key is the ID used by `agent_runtime.default_provider`. IDs must not be blank. Only entries in this map are registered by this extension. |
| `kind` | Required string in each entry; no default. | Selects the adapter: `"openai"`, `"anthropic"`, or `"openai_compat"`. The kind must be enabled in the build. |
| `base_url` | Optional string. | Defaults to `https://api.openai.com/v1` for `openai` and `https://api.anthropic.com/v1` for `anthropic`. `openai_compat` has no built-in URL, so it must be set explicitly. The URL must be absolute, use `http` or `https`, and include a host. The adapter appends its API endpoint to this base URL. |
| `api_key` | Optional string. | Literal API key or command-backed value; used as a fallback when no applicable environment variable supplies a non-empty key. A leading `!` follows the [string command rules](/configuration/). |
| `api_key_env` | Optional string. | Names the environment variable containing the API key. A non-empty value in that variable always overrides `api_key`. When omitted, `openai` reads `OPENAI_API_KEY`, `anthropic` reads `ANTHROPIC_API_KEY`, and `openai_compat` has no default key variable. A custom name must not be blank. |
| `default_timeout_ms` | Optional positive integer in milliseconds; no provider-level deadline if omitted. | Fallback deadline only when a request does not provide its own timeout. `0` is invalid here. |
| `default_max_retries` | Optional unsigned integer; no retries if omitted. | Fallback retry count only when a request does not provide its own count. The value counts retries after the first attempt; `0` disables retries. The adapter retries eligible transient failures, not every API error. |
| `extra_headers` | Map of header names to string values; defaults to `{}`. | Adds static HTTP request headers for this provider. Header names and values must be valid HTTP headers. Values are literal configuration text, so do not put secrets in a committed TOML file. |

A provider entry with `kind = "openai_compat"` must specify its own `base_url`; the other two kinds can use their built-in endpoint and environment-variable defaults. A missing or unsupported kind, a kind disabled in the binary, an invalid URL, a zero provider timeout, an empty `api_key_env`, or an invalid header rejects the configuration.

## How provider routing and credentials work

The runtime looks up `agent_runtime.default_provider` as a provider **ID** in the registered provider set. The `kind` value chooses how that entry speaks to the service; it does not set the runtime's provider ID. If you name an entry `local-ollama`, set `default_provider = "local-ollama"` in `[agent_runtime]`.

`api_key_env` names an environment variable; it is not the key itself. You can also set `api_key` to a literal key such as `"sk-..."` or a command such as `"!op read ..."` or `"!pass show ..."`. The environment variable named by `api_key_env` always takes precedence when it is set and non-empty. If `api_key_env` is omitted, `openai` uses `OPENAI_API_KEY` and `anthropic` uses `ANTHROPIC_API_KEY`; a non-empty value in either built-in variable has the same precedence. If the selected environment variable is unset or empty, or if no environment variable is configured, rcode uses `api_key` as the fallback. `openai_compat` has no built-in environment variable, so set `api_key_env` to use an environment-supplied key.

For security, prefer `api_key_env` or a command that retrieves a key from a secret manager over hardcoding a raw key in `config.toml`, especially in a committed file. `!command` values are resolved during configuration loading; see the [configuration overview](/configuration/) for details.

The provider timeout and retry fields are fallbacks. During normal agent turns, `agent_runtime` sends `request_timeout_ms` and `max_retries` as explicit per-request values, so those settings normally take precedence over `default_timeout_ms` and `default_max_retries`. Provider defaults remain useful to other callers that leave the corresponding request field unset. See [Agent runtime](/configuration/agent-runtime) for the turn-level settings.

## Readable thinking output

Some endpoints return readable reasoning or thinking text separately from the answer. The adapters pass that text through for display when the provider supplies it:

- **OpenAI and `openai_compat`**: the adapter reads the selected choice's optional `delta.reasoning_content` while streaming and `message.reasoning_content` on a complete response.
- **Anthropic**: the adapter reads readable `thinking` blocks and streamed `thinking_delta` fragments, including non-empty initial block text.

The adapters do not infer thinking from ordinary answer text or synthesize it when it is absent. Availability is provider-, endpoint-, and model-specific: an OpenAI-compatible gateway may omit `reasoning_content` even when its model reasons internally. Only readable thinking text is carried; provider-native signatures and `redacted_thinking` content are not displayed or stored. When present, non-empty thinking is forwarded separately from answer text during streaming, and the assembled text is available in the completed response data. When a response completes successfully, the agent runtime saves that thinking as display-only metadata on the appended assistant message with the generating turn ID. The metadata is stored with conversation history, preserved by checkpoints that capture that history, visible to history readers and to subscribers of the completed-response event, and stripped from request-message copies before the before-request hook and the provider request. Unfinished streamed fragments and failed or incomplete attempts are not stored.

This pass-through does not change request encoding or add provider-specific reasoning continuation. Thinking is never sent back to the provider and is not part of a future model request. Whether reasoning is requested and how much effort it uses are governed separately by the model specification's optional `thinking_level` and the provider request settings, not by whether a frontend displays the thinking. For the TUI display setting, `/thinking`, and replay behavior, see [CLI frontend configuration](/configuration/frontend-cli#thinking-display).

## Examples

### OpenAI

The built-in URL and `OPENAI_API_KEY` name are used when omitted:

```toml
[llm_providers.providers.openai]
kind = "openai"
```

You can also set `api_key` in the provider entry, either to a literal key or a command. For example, `api_key = "!op read op://Personal/OpenAI/api-key"`; a `pass` command can be written as `api_key = "!pass show openai/api-key"`. If you use a literal key instead, such as `api_key = "sk-..."`, prefer not to commit it.

Provide the key through the process environment:

```sh
export OPENAI_API_KEY="your-openai-key"
```

Then choose `default_provider = "openai"` in `[agent_runtime]`.

### Anthropic

The built-in Anthropic URL and `ANTHROPIC_API_KEY` name are used when omitted:

```toml
[llm_providers.providers.anthropic]
kind = "anthropic"
```

```sh
export ANTHROPIC_API_KEY="your-anthropic-key"
```

Choose `default_provider = "anthropic"` in `[agent_runtime]` to route turns to this entry.

### Local OpenAI-compatible service (Ollama)

A local Ollama server normally needs no API key. This example uses a custom provider ID, an explicit local URL, and an additional request header:

```toml
[llm_providers.providers.ollama]
kind = "openai_compat"
base_url = "http://127.0.0.1:11434/v1"
extra_headers = { "X-Client-Name" = "rcode" }
```

Use `default_provider = "ollama"` in `[agent_runtime]`. If your OpenAI-compatible gateway requires a key, point `api_key_env` at your own variable name instead of putting the value in TOML:

```toml
[llm_providers.providers.team-gateway]
kind = "openai_compat"
base_url = "https://llm.example.internal/v1"
api_key_env = "TEAM_LLM_TOKEN"
extra_headers = { "X-Client-Name" = "rcode" }
```

```sh
export TEAM_LLM_TOKEN="your-gateway-token"
```

## Reload behavior

`llm_providers` settings are hot-reloadable. A valid reload updates configured provider registrations for future requests; it does not terminate an in-flight request. The configured `api_key_env` name is also read from the running process environment when credentials are needed, so make the variable available to the process that runs rcode.
