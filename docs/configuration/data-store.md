---
title: Data Store Configuration
description: Configure shared and local data roots for rcode.
---

# Data store

`rcode-chatbot` and `rcode-daemon` include `rcode-data-store`, which owns the shared and local data roots, extension data directories, and global small-data namespaces. `rcode-minimal` includes no data store or storage extension.

The `data_store` section is optional and supports partial fields. Omitted fields use built-in defaults. Unknown fields and invalid path types are rejected.

<ConfigSectionTable section="data_store" />

## Roots

`shared_dir` defaults to `~/.rcode/shared` and `local_dir` defaults to `~/.rcode/local`. Both accept absolute paths or `~/` paths and require a process restart. Validation performs no filesystem I/O.

Startup creates missing roots and validates both as distinct canonical directories. Activation fails if a root is invalid or both resolve to the same directory, with no fallback. A changed setting selects a new location; it never moves, searches, or deletes existing data.

Existing top-level files such as `config.toml`, `sessions/`, and `vault.db` belong to other components. Data-store activation never modifies them.

The layout below each root is fixed:

```text
<root>/
├── data_store/namespaces/<encoded_namespace>.json
├── data_store/namespaces/<encoded_namespace>.lock
└── extensions/<encoded_extension_id>/
```

Store-owned leaf names use an injective portable encoding of validated identifiers. The lowercase ASCII identifier stays unchanged unless its first dot-separated component is a Windows reserved device name, in which case a leading `_` is added. Valid identifiers cannot start with `_`, so encoded names are collision-free and contain no separators.

`extensions/<encoded_extension_id>/` is an owner-managed directory created idempotently from a validated extension ID. Shared and local roots map to distinct canonical directories; activation rejects symlink, junction, or file aliases beneath them.

## Global data

Extensions use the data store for bounded JSON values in shared or local namespaces. Reads see one committed snapshot; writes use revision checks and cross-process locking for atomic, durable replacement.

Corrupt, unknown-version, or out-of-limit namespace data fails closed and is never repaired or treated as empty. There is no global checkpoint, snapshot, restore, migration, or automatic replay.

Session-scoped data belongs exclusively to the [session store](/configuration/session-store). It is stored inside the session, never under these data-store roots, and is not copied by history forks.

## Inspection

`/config show data_store` displays `shared_dir` and `local_dir` with typed values. Restart-required changes appear as pending until restart. Without a configuration loader, `/config show` can expose only built-in defaults.
