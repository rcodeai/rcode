---
title: Data Store & Data Root
description: Select the rcode data root and use shared/local storage, extension directories, and global small data.
---

# Data store and data root

`rcode-chatbot` and `rcode-daemon` include `rcode-data-store`, which provides the root `DataStore` service over one bootstrap-selected `DataRoot`. Fixed `shared` and `local` subtrees beneath that root hold extension directories and global namespaced small data. `rcode-minimal` includes no data store or storage extension.

There is no `[data_store]` TOML section and no data root configuration field. The `[data_store]` table and removed `data_store.shared_dir` and `data_store.local_dir` keys are rejected as unknown settings. The root is selected before configuration sources are prepared and is fixed for the process lifetime; a configuration reload never changes it.

## Data root selection

Composition bootstrap resolves one immutable `DataRoot` using this precedence:

1. `--data-dir <path>` or `--data-dir=<path>` passed to `rcode-chatbot` or `rcode-daemon`.
2. `RCODE_DATA_DIR`, when set to a non-empty path; an empty value is treated as absent.
3. A `DataRoot` already injected on root services by a custom host or composition, which is never overwritten.
4. `<home>/.rcode`, using `HOME` on Unix and `USERPROFILE` on Windows.

Selected paths must be absolute. A leading `~` or `~/...` in `--data-dir` or `RCODE_DATA_DIR` expands only from the actual home; `~user`, relative paths, and an unresolved `~` fail startup value-free without falling through or using the working directory. An empty `--data-dir` value fails validation rather than falling through, while an empty `RCODE_DATA_DIR` is treated as absent. An explicit root that resolves differently from an already injected `DataRoot` fails startup.

When neither a root nor a home is available, `DataRoot::resolve` yields no root. Consumers then keep their missing-home behavior: the config loader warns and selects no file, while data-store activation fails startup value-free. There is no fallback root.

The data root is restart-only, with no live relocation or working-directory fallback. Changing the root selects a new location; nothing is moved, copied, migrated, or deleted from an older location. No migration, replay, or compatibility layer exists for older directories.

One physical `DataRoot` has at most one rcode host owner at a time; concurrent multi-process sharing is unsupported. Before `Engine::init` or any config, template, Vault, session, or DataStore root I/O, the composition host acquires exclusive lifetime ownership through `rcode_data_store::bootstrap_data_root` (or `DataRootOwnership::acquire` for an injected root). It retains the non-`Clone` guard until after shutdown, all root I/O, and worker-thread joins. The guard locks `<canonical_root>/.rcode-data-root.lock` without truncating or unlinking it (`PROTO-API-15`, `DST-API-05`).

Extensions never acquire or release the root lock and have no fallback locks. Rootless `minimal` or Memory-only compositions with no resolved `DataRoot` acquire no lock. Explicit external targets such as an outside `session_store.data_dir`, Vault paths, or `config_loader.path` remain allowed, but the root lock covers only the physical `DataRoot`: concurrent sharing of one external target across processes or distinct `DataRoot` owners is unsupported.

```sh
# Bootstrap option (after -- for cargo rcode-preset)
cargo rcode-preset run chatbot -- --data-dir /path/to/rcode-data

# Environment selector
RCODE_DATA_DIR=/path/to/rcode-data cargo rcode-preset run daemon
```

## Layout

`DataScope::Shared` selects `<DataRoot>/shared` and `DataScope::Local` selects `<DataRoot>/local`. Both remain distinct and never alias. Store-owned layout beneath each selected scope is fixed:

```text
<DataRoot>/
├── .rcode-data-root.lock
├── shared/
│   ├── data_store/namespaces/<encoded_namespace>.json
│   └── extensions/<encoded_extension_id>/
├── local/
│   ├── data_store/namespaces/<encoded_namespace>.json
│   └── extensions/<encoded_extension_id>/
└── workspaces/<uuid-v4>/
    ├── metadata.json
    ├── data_store/namespaces/<encoded_namespace>.json
    └── sessions/<session_id>/
```

Other owner entries are not global DataStore-owned and are never modified by global activation or data operations. They include `shared/config.toml`, `local/vault.db`, `local/vault.key`, and `local/frontend-cli-state.json`. Session files under `workspaces/<uuid-v4>/sessions/<session_id>/` belong to the session store.

Legacy `<DataRoot>/local/sessions/` trees and legacy global `Local` MCP `"ws."` plus `<64hex>` enable records are inert leftovers of the previous layout. They are never read for default discovery or mapping, migrated, rewritten, or deleted. Accessing old session data requires an explicit external `session_store.data_dir` or manual placement, never automatic fallback.

## Workspace storage

Default workspace-backed JSONL placement maps each canonical workspace directory to `<DataRoot>/workspaces/<uuid-v4>/`, whose entry name is a fresh lowercase UUID v4 rather than a path hash or digest. `metadata.json` stores `{ "directory": "<canonical absolute path>" }` as binding metadata, replaced atomically under the DataStore-owned workspace gate. UUID workspace roots and `data_store/namespaces` are created lazily on persistent writes, not on passive lookup.

No index file or database persists path-to-UUID state: `lookup`, `list`, and session discovery resolve mappings on demand from workspace `metadata.json` files. Durable project data is placed by workspace UUID and `SessionId`, while canonical paths serve only binding metadata, live lookup/scopes, containment, and exact-path security trust.

`WorkspaceNamespaces` (obtained through `workspace_namespaces(&entry)`) stores workspace-scoped namespaces in `<entry.root>/data_store/namespaces` with the same format, limits, CAS, and commit-point rules as global namespaces. Operations serialize under the workspace gate and revalidate the workspace binding so writes never land in a rebound root. Project MCP manual-enable records use namespace `mcp.servers` here, keyed by plain `<local_id>`.

Activation requires an absolute root. It creates missing root, `shared`, and `local` directories plus both scopes' `data_store`, `data_store/namespaces`, and `extensions` directories, then validates existing paths. The root, both scopes, and their namespace and extension roots must be real pairwise-distinct directories strictly contained beneath the canonical activated root. Symlinks, junctions, reparse points, file aliases, traversal, and outside-root escapes fail activation with no fallback.

Store-owned leaf names use an injective portable encoding of validated identifiers. The lowercase ASCII identifier stays unchanged unless its first dot-separated component is a Windows reserved device name (`con`, `prn`, `aux`, `nul`, `com0`–`com9`, `lpt0`–`lpt9`), in which case a leading `_` is added. Valid identifiers cannot start with `_`, so encoded names are collision-free and contain no separators.

`extensions/<encoded_extension_id>/` is an owner-managed directory created idempotently from a validated extension ID. The DataStore never interprets, locks, or writes contents inside helper extension directories.

## Global data

Extensions use the DataStore for bounded JSON values in shared or local namespaces. Reads see one complete committed snapshot; writes use revision checks and atomic, durable replacement. Same-namespace operations serialize through in-process gates within the process holding `DataRoot` ownership. DataStore never creates namespace lock files or acquires cross-process file locks; cross-process exclusion comes solely from the host-held lifetime root lock.

A `DataNamespace` has 1–8 dot-separated lowercase segments matching `[a-z0-9][a-z0-9_-]*`, each at most 64 bytes and at most 128 bytes total. Limits are 512 UTF-8 bytes per key, 1 MiB per compact JSON value, 8,192 keys per namespace, and 16 MiB per encoded snapshot.

A key's first revision is `1`; each committed set increments it by exactly one with overflow rejected before mutation. Removal deletes the key and revision. Expectations are `Any`, `Absent`, or `Revision(r)`. Outcomes are `Applied`, `Unchanged`, `Conflict { current }`, and `CommittedDurabilityFailure { commit, source }`. A failed expectation writes nothing; `clear` atomically removes every entry.

Corrupt, unknown-version, malformed, or out-of-limit namespace data fails closed and is never repaired or treated as empty. There is no cross-namespace transaction, global flush, checkpoint, snapshot, restore, migration, or automatic replay. Pre-commit cancellation or failure leaves prior bytes intact; publication is non-cancellable, and a post-publication durability failure is reported explicitly without rollback or retry.

## Session data

Session-scoped data belongs exclusively to the [session store](/configuration/session-store). It is stored inside the session, never under `<DataRoot>/shared` or `<DataRoot>/local`, and is not copied by history forks.

DataStore exposes session small data only by delegating through the session boundary. It never opens session data files, never writes session namespaces into its scope roots, and never substitutes a global store when `SessionStore` is absent. Opaque per-agent blobs share session storage machinery, and raw session namespace operations never enumerate, alias, modify, or delete AgentBlob entries.

## Service API

`rcode-data-store` registers the canonical root `Arc<dyn DataStore>` during `init` and activates it during `post_init` after startup validation and restart-registry freeze. Registration in `init` exposes identity only; storage is inactive until activation completes. Activation failures propagate as startup errors with no partial active state.

`rcode-data-store` re-exports `rcode_protocol::DataRoot`. The `DataRoot` service is a root-only `Arc<DataRoot>` registered by composition bootstrap before configuration source preparation.

- `data_root()` returns the activated immutable `DataRoot`. Before activation it returns `CoreError::External { extension: "data_store", message: "data_store is not activated" }`.
- `extension_dir(scope, extension)` validates an extension ID matching `[a-z0-9][a-z0-9_-]*` with length 1–64 bytes, idempotently creates and verifies `<DataRoot>/<shared|local>/extensions/<encoded_extension_id>/` as a real contained directory, and returns its canonical absolute path. It does not validate or manage directory contents.
- `get`, `contains`, `keys`, `set`, `remove`, and `clear` operate on one `DataScope`, `DataNamespace`, and key set with the revision and durability rules above. `keys` returns sorted unique keys.
- Typed wrappers `DataMap<T>` (over `Arc<dyn DataStore>`) and `SessionDataMap<'a, T>` (over `&'a dyn SessionDataAccess`) provide `T: Serialize + DeserializeOwned + Send + Sync` conveniences for get, set, remove, contains, keys, update, and clear.
- `current_session_data(scope)` reads and clones only the trusted `keys::SESSION_DATA` binding. It returns a revocable, data-only `Arc<dyn SessionDataCapability>` without acquiring, waiting for, or releasing a lease. A missing binding returns `CoreError::StateKeyMissing("session.data")`; operations after revocation return `CoreError::Cancelled`.
- `open_session_data(scope, session_id)` returns a standalone `Box<dyn SessionDataAccess>` for fail-fast access. If the scope already carries a `keys::SESSION_DATA` binding, it immediately returns the active-binding error without waiting. Otherwise it uses one nonblocking `SessionStore::try_lease_session`; a busy session fails fast, and `close` releases the owned lease.

```rust
use rcode_core::CoreResult;
use rcode_protocol::{DataNamespace, DataScope, DataStore};

async fn extension_paths(store: &dyn DataStore) -> CoreResult<(std::path::PathBuf, DataNamespace)> {
    let root = store.data_root()?;
    let dir = store.extension_dir(DataScope::Local, "my_extension").await?;
    let namespace = DataNamespace::new("my_extension", "state")?;
    assert!(dir.starts_with(root.path().join("local")));
    Ok((dir, namespace))
}
```

`SessionDataAccess` and `SessionDataCapability` expose the data operations `data_get`, `data_contains`, `data_keys`, `data_set`, `data_remove`, and `data_clear` with the same outcome semantics. `SessionDataMutation` and `SessionDataBinding` bind an owner and namespace to the same capability surface. Neither capability exposes full `SessionLease` methods, history, or release.

During shutdown, `quiesce` is a no-op, `run` awaits root cancellation, and `shutdown` idempotently releases cached storage state. DataStore owns no background producers, watchers, checkpoint participation, backup, snapshot, restore, import, or migration.

## Inspection

The data root is bootstrap-only, so `/config show` does not display or edit it, and `/config show data_store` is not a registered section. Legacy `shared_dir` and `local_dir` rows no longer appear. Use the activation result and `data_root()` through the service API to inspect the active root.

Session-store settings such as `session_store.data_dir` remain configuration fields and are inspectable on the [session store](/configuration/session-store#private-configuration-inspection) page. Explicit `data_dir` values select a separate session location and do not change the data root.
