# Session Store Extension Specification (`rcode-session-store`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `STR`

## Purpose

Provides multi-session and multi-context conversation persistence (`rcode-session-store`) implementing `rcode_protocol::SessionStore` (`PROTO-API-06`). Supports an in-memory backend and pure-Rust append-only JSONL file persistence with zero native C dependencies (`DIR-INV-03`), cleanly isolating main agent histories and forked subagent histories across concurrent sessions (`DIR-INV-02`).

## Responsibilities

- Implement `rcode_protocol::SessionStore` (`create_session`, `list_sessions`, `delete_session`, `append_message`, `load_messages`, `fork_messages`) and register it in root `Services` during `init`.
- Support `Backend::Memory` (zero filesystem I/O, ideal for ephemeral/testing presets) and `Backend::Jsonl` (default durable pure-Rust append-only JSONL files per `(SessionId, AgentId)`).
- Guarantee atomic per-agent appends and point-in-time `fork_messages` snapshots for `ContextMode::ForkedSnapshot` without corrupting concurrent sessions or subagents.
- Validate and react to hot-reloaded `"session_store"` configuration (`HOOK_CONFIG_VALIDATE`, `TOPIC_CONFIG_RELOADED`).

## Public Contract

### `STR-API-01`: Extension Identity, Ordering, & Factory

```rust
// Spec: STR-API-01
pub fn create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>;
```

`SessionStoreExtension` implements `rcode_core::Extension`:
- `name() -> "session_store"`
- `depends_on() -> &[]`
- `after() -> &["config_loader"]`
- `init(&self, scope: &Scope)`: Loads `SessionStoreConfig` from `"session_store"`, registers `HOOK_CONFIG_VALIDATE`, initializes the configured backend, and registers `Arc<dyn SessionStore>` in root `Services` (`CTR-API-02`).
- `run(&self, scope: Scope)`: Subscribes to `TOPIC_CONFIG_RELOADED` to update hot-reloadable retention/compaction thresholds while preserving active handles; exits cleanly on root cancellation.
- `shutdown(&self, scope: &Scope)`: Flushes any buffered JSONL writes cleanly.

### `STR-API-02`: Configuration (`"session_store"`) & Storage Layout

```rust
// Spec: STR-API-02
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoreBackend {
    Memory,
    Jsonl,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SessionStoreConfig {
    pub backend: StoreBackend,
    /// Directory for JSONL session files (required when `backend == StoreBackend::Jsonl`).
    pub data_dir: Option<std::path::PathBuf>,
    /// Maximum messages retained per agent context before oldest non-system pruning (None = unlimited).
    pub max_messages_per_context: Option<usize>,
    /// Flush file descriptor on every append for crash safety.
    pub fsync_on_append: bool,
}
```

JSONL on-disk layout (strictly sanitized IDs; path traversal rejected):
```text
<data_dir>/
└── sessions/
    └── <session_id>/
        ├── meta.json
        └── agents/
            ├── <main_agent_id>.jsonl
            └── <subagent_id>.jsonl
```

### `STR-API-03`: Concurrency & Fork Semantics

- Per-`(SessionId, AgentId)` locking ensures concurrent sessions and parallel subagents append without blocking unrelated contexts and without interleaved partial JSON lines.
- `fork_messages(session_id, source_agent, target_agent)` copies the point-in-time snapshot of `source_agent` into `target_agent`; subsequent appends to either agent are strictly independent (`ContextMode::ForkedSnapshot`).
- `SessionId` and `AgentId` are validated against safe path characters (`[A-Za-z0-9._-]`) before deriving JSONL file paths.
- `SessionMeta` (including `tags`, `metadata: BTreeMap<String, String>`, and `extra`) and `DialogMessage` (including `extra`) MUST round-trip losslessly through both `Memory` and `Jsonl` backends so custom user extension fields persist without modifying `rcode-session-store` (`PROTO-API-01`, `DIR-INV-04`).

## What It MUST NOT Do

- **`STR-EXC-01`**: MUST NOT depend on `rcode-agent-runtime`, `rcode-llm-providers`, `rcode-tool-runtime`, or any frontend extension.
- **`STR-EXC-02`**: MUST NOT introduce native C library dependencies (such as system SQLite or C-linked embedded DBs) in default builds (`DIR-INV-03`).
- **`STR-EXC-03`**: MUST NOT allow path traversal via unsanitized `SessionId`/`AgentId` values.
- **`STR-EXC-04`**: MUST NOT mutate an already-forked subagent history when the parent agent receives new messages.

## Extension Points

- **Services Registered**: `dyn rcode_protocol::SessionStore` (`CTR-API-02`).
- **Hooks Registered**: `config.validate` (validates `"session_store"` section; switching `backend` or `data_dir` live is rejected or explicitly documented as requiring restart while `max_messages_per_context` and `fsync_on_append` hot-reload cleanly).
- **Events Consumed**: `config.reloaded`.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-core`, `rcode-protocol`, `tokio` (`fs`, `io-util`, `sync`), `serde`, `serde_json`, `async-trait`, `tracing`.
- **Cargo Metadata**: Declares `[package.metadata.rcode] entry = "create_extension"` (`BLD-API-01`).
- **Configuration Namespace**: `"session_store"`.

## Acceptance / Verification

- **`STR-ACC-01`**: Unit tests verify `Memory` and `Jsonl` backends pass identical contract tests for `create_session`, `list_sessions`, `append_message`, `load_messages`, and `delete_session`.
- **`STR-ACC-02`**: Concurrent writes across multiple sessions and subagents produce valid, non-corrupted JSONL lines and reload identically after reopening from `data_dir`.
- **`STR-ACC-03`**: `fork_messages` copies exact point-in-time history and subsequent writes to parent and child remain strictly isolated.
- **`STR-ACC-04`**: Path traversal IDs (`../escape`) are rejected with `CoreError::Config`, and `HOOK_CONFIG_VALIDATE` rejects invalid `"session_store"` config changes while applying valid `max_messages_per_context` hot reloads.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `STR-DEC-01` | Default pure-Rust `Memory` + append-only `Jsonl` backend | Default `rusqlite` / C-linked SQLite | Zero C toolchain or native library friction across Linux/macOS/Windows static builds (`DIR-INV-03`), human-inspectable files, and simple user-extensible swap if someone adds a SQLite/Postgres `SessionStore` extension later. |
| `STR-DEC-02` | Separate `.jsonl` file per `(SessionId, AgentId)` | Single monolithic session log file | Makes concurrent subagent appends contention-free and `fork_messages` trivial and corruption-resistant. |
