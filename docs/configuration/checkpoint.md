---
title: Checkpoint Configuration
description: Configure where runtime checkpoints are stored and how many generations are retained.
---

# Checkpoint configuration

A checkpoint saves supported runtime state during a graceful shutdown so it can be restored when the preset starts again. It is separate from `session_store`: the session store persists session data, while a checkpoint captures runtime state for startup restoration. A checkpoint does not replace the configuration loaded for the new process.

`checkpoint.directory` is the root directory; `rcode-checkpoint-support` appends the namespace supplied by the composition, not by TOML. Chatbot and daemon auto-discover the extension and provide `chatbot` or `daemon` before initialization; minimal excludes the exact Cargo package name `rcode-checkpoint-support` from discovery and manually registers the extension with `minimal` (`CSP-API-01`, `PRE-INV-02`, `BLD-API-02`). This keeps each preset's checkpoint generations separate. For example, the default chatbot location is `~/.rcode/local/checkpoints/chatbot`.

The `[checkpoint]` table supports partial TOML overrides. Omitted values keep their defaults:

| Setting | Type and default | Behavior and constraints | Reload |
| --- | --- | --- | --- |
| `directory` | Optional path; `~/.rcode/local/checkpoints` | Root for checkpoint data. Use an absolute path, `~`, or `~/...`. Relative paths, any `..` component, and `~user` paths are rejected. `~` is expanded using the current user's home directory. | **Restart required.** A running process keeps using its active checkpoint directory. |
| `retention` | Integer; `3` | Number of complete generations to keep for the preset namespace. Must be at least `1`. | Hot reload. The new value is used when a future checkpoint is written; changing it does not immediately prune existing generations. |

```toml
[checkpoint]
# The composition supplies its checkpoint namespace; it is not a TOML setting.
directory = "~/.rcode/local/checkpoints"
retention = 3
```

## Startup and clean restarts

On a graceful shutdown, rcode prepares and commits a checkpoint; the next startup restores the latest complete generation before accepting work. A process that has no checkpoint yet starts without restored state. Forced shutdowns can skip creating a new checkpoint; see the [lifecycle guide](/guide/lifecycle) for shutdown behavior.

Restore fails closed: if the latest complete checkpoint is corrupt or incompatible with the running preset, startup fails rather than silently starting with empty state or falling back to an older generation. For configuration discovery and precedence, see the [configuration overview](/configuration/).
