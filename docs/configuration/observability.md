---
title: Observability Configuration
description: Configure log filtering, output format, log destination, and runtime metrics.
---

# Observability configuration

Use `[observability]` to tune diagnostic logging and decide which runtime metrics to track. The section supports partial TOML overrides; omitted values keep their defaults.

| Setting | Type and default | Behavior | Reload |
| --- | --- | --- | --- |
| `log_filter` | String; `"info"` | A tracing `EnvFilter` directive string. For example, `"info,rcode_core=debug"` keeps the general level at `info` while enabling `debug` output for the `rcode_core` target. | Hot reload. |
| `format` | String; `"compact"` | Log output format: `"compact"`, `"pretty"`, or `"json"`. | **Restart required.** |
| `log_file` | Optional path; unset | Destination for logs. At startup or restart, the daemon creates missing parent directories and the file, then appends to it; if the file cannot be opened, logs fall back to stderr. When omitted, logs go to stderr, never stdout. This keeps stdout available for protocol output when using the daemon's `stdio_ndjson` transport. | **Restart required.** |
| `track_token_usage` | Boolean; `true` | Enables token-usage metrics. | Hot reload. |
| `track_tool_latency` | Boolean; `true` | Enables tool-latency metrics. | Hot reload. |
| `track_subagent_tree` | Boolean; `true` | Enables subagent-tree metrics. | Hot reload. |

## Examples

For general logs with extra detail from the core target, only `log_filter` needs to be overridden:

```toml
[observability]
log_filter = "info,rcode_core=debug"
```

To write JSON logs to a file for a daemon, choose the format and destination before starting the process. Use a path the daemon's operating-system user can write:

```toml
[observability]
log_filter = "info"
format = "json"
log_file = "/var/log/rcode/daemon.jsonl"
track_token_usage = true
track_tool_latency = true
track_subagent_tree = true
```

`format` and `log_file` do not switch during a live reload; restart the process to apply changes to either. `log_filter` and the metric-tracking switches are hot-reloadable.

With `stdio_ndjson`, keep stdout exclusively for JSON-RPC frames; the default stderr destination or a separate `log_file` keeps logs out of the protocol stream. See the [daemon preset guide](/presets/daemon) for transport details and the [configuration overview](/configuration/) for reload behavior.
