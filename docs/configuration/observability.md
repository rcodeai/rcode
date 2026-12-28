---
title: Observability Configuration
description: Configure log filtering, output format, log destination, and runtime metrics.
---

# Observability configuration

Use `[observability]` to tune diagnostic logging and decide which runtime metrics to track. The section supports partial TOML overrides; omitted values keep their defaults.

<ConfigSectionTable section="observability" />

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
