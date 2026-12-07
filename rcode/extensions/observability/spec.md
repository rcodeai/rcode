# Observability Extension Specification (`rcode-observability`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `OBS`

## Purpose

Provides zero-interference structured logging, multi-session / subagent execution tree tracing, token usage aggregation, and dynamic log-level hot reload (`rcode-observability`). Operates strictly as a read-only observer over `EventBus` and `IsolateAndLog` hooks so enabling, removing, or reconfiguring observability NEVER alters business logic or blocks execution (`DIR-INV-02`, `CTR-INV-06`).

## Responsibilities

- Install a `tracing-subscriber` registry with a `reload::Handle` (`EnvFilter`) during `init` (if no global subscriber is already installed), supporting text or JSON log formatting (`stderr` or rotating/appended log file). `log_filter` and the tracking toggles are hot; `format` and `log_file` are restart-required and never swap the active subscriber during a reload (`OBS-API-04`).
- Subscribe read-only via `EventBus::subscribe_observer` (`ScopeFilter::All`, non-blocking ring so slow observability never exerts backpressure on `Reliable` producers, `DIR-INV-02`, `CTR-EVT-01`) to lifecycle, turn, LLM, tool, subagent, and config events to record structured spans/metrics (per-session & per-agent token usage, tool latency histograms/summaries, subagent call tree relationships, and config reload audit logs).
- Implement and register `Arc<dyn rcode_protocol::MetricsReader>` (`PROTO-API-07`, `CTR-API-02`) in root `Services` so frontends or user extensions can query live `AgentMetrics` snapshots without depending on `rcode-observability` (`ARCH-INV-02`).
- Support hot reload of `"observability"`: `log_filter` via `tracing_subscriber::reload::Handle` and the tracking toggles apply live, while `format`/`log_file` changes are reported as restart-required through `HOOK_CONFIG_VALIDATE` and the core restart-required event.
- Declare `Participant` checkpoint participation (`OBS-API-05`): drain the read-only observer receivers before capture, capture the complete stateful metrics (global and per-session `AgentMetrics`, tool-latency histograms, agent-tree rows, and per-turn token reconciliation state), and seed that state wholesale before observer run without replaying events. Log filters, formats, sink handles, and other config-derived resources are recreated at `init` from the current effective configuration and are never checkpointed.

## Public Contract

### `OBS-API-01`: Extension Identity, Ordering, & Factory

```rust
// Spec: OBS-API-01
pub fn create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>;
```

`ObservabilityExtension` implements `rcode_core::Extension`:
- `name() -> "observability"`
- `depends_on() -> &[]`
- `after() -> &["config_loader"]`
- `checkpoint_participation() -> rcode_core::CheckpointParticipation::Participant(std::sync::Arc<dyn rcode_core::CheckpointParticipant>)` backed by the same `Arc<MetricsCollector>` and observer-drain state as the extension (`OBS-API-05`); the participation is declared once and fixed for the engine lifetime.
- `init(&self, scope: &Scope)`: Loads `ObservabilityConfig` from `"observability"`, installs reloadable `tracing` subscriber (using `try_init()` so test harnesses with pre-installed subscribers never panic), registers `HOOK_CONFIG_VALIDATE`, declares `["observability", "format"]` and `["observability", "log_file"]` restart-required through `ConfigStore::declare_restart_required_with_comparator` with stable comparator IDs `"observability.format"` and `"observability.log_file"` (`CORE-API-07`, `OBS-API-04`) before the startup freeze, registers `Arc<dyn rcode_protocol::MetricsReader>` in root `Services` (`CTR-API-02`, `PROTO-API-07`), and subscribes via `EventBus::subscribe_observer` to monitored events.
- `quiesce(&self, scope: &Scope, phase: rcode_core::QuiescePhase)`: Shares the observer-drain state with `run`, drains every observer receiver to empty in `DrainObservers`, records no metrics from events it did not receive, and is a no-op for ingress/producers (`OBS-API-05`). It never cancels the observer loop, blocks producers, or emits events.
- `run(&self, scope: Scope)`: Aggregates event metrics and applies live `EnvFilter` reloads on `TOPIC_CONFIG_RELOADED` until root cancellation; the shared drain state lets `quiesce(DrainObservers)` complete the pending drain while `run` is still waiting.
- `shutdown(&self, scope: &Scope)`: Flushes log writers cleanly and emits a final session/token summary log; it never captures or restores metrics.

### `OBS-API-02`: Hot-Reloadable Configuration (`"observability"`)

```rust
// Spec: OBS-API-02
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    Compact,
    Pretty,
    Json,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ObservabilityConfig {
    /// Tracing `EnvFilter` directive string (e.g., "info,rcode_core=debug"). Hot-reloadable live. Default `"info"`.
    pub log_filter: String,
    /// Default `LogFormat::Compact`. Restart-required: a valid live change is validated and reported pending.
    pub format: LogFormat,
    /// Optional log file path; when `None`, writes to stderr (never stdout, avoiding CLI/NDJSON corruption). Default `None`.
    /// Restart-required: a valid live change is validated and reported pending; the active sink is unchanged.
    pub log_file: Option<std::path::PathBuf>,
    /// Default `true`. Hot-reloadable.
    pub track_token_usage: bool,
    /// Default `true`. Hot-reloadable.
    pub track_tool_latency: bool,
    /// Default `true`. Hot-reloadable.
    pub track_subagent_tree: bool,
}
```

Defaults (`OBS-API-02`): when the `"observability"` section is present but omits fields, `log_filter` defaults to `"info"`, `format` to `LogFormat::Compact`, `log_file` to `None` (stderr sink), and `track_token_usage`, `track_tool_latency`, and `track_subagent_tree` to `true`. An absent `"observability"` section is valid and equivalent to `ObservabilityConfig::default()` (serde container-level default), so it normalizes to `format = LogFormat::Compact` and `log_file = None`; an explicit `log_file = null` equals an omitted `log_file`.

At startup/restart, when `log_file` is set, observability creates any missing parent directories and opens the target in create-and-append mode without truncating an existing file. A bare filename uses the process working directory. If directory creation or file opening fails, observability reports the I/O error and falls back to stderr.

Reload classification (`OBS-API-04`): exactly `format` and `log_file` are restart-required. `log_filter` and the tracking toggles are hot, and a schema-valid changed `format`/`log_file` MUST NOT be rejected merely because it differs from the active value; a normalized difference is validated and reported as a pending restart-required path (`OBS-API-04`).

Validation in `HOOK_CONFIG_VALIDATE`: deserializes the `"observability"` section and parses `log_filter` with `EnvFilter::try_new(&cfg.log_filter)` for every candidate supplied by core. It runs side-effect-free and idempotently for both the desired and effective candidates, accepts schema-valid `format`/`log_file` changes as restart-required pending, rejects invalid filter syntax or an unknown `format` in either candidate, and never opens `log_file`, installs a second subscriber, or mutates metrics.

### `OBS-API-03`: Read-Only Metrics Service (`dyn rcode_protocol::MetricsReader`)

Implements `rcode_protocol::MetricsReader` (`PROTO-API-07`) backed by lock-free atomics and a per-session `RwLock<HashMap<SessionId, ...>>` table, and registers `Arc<dyn MetricsReader>` in root `Services` (`CTR-API-02`):
- `global_snapshot(&self) -> rcode_protocol::AgentMetrics`
- `session_snapshot(&self, session_id: &rcode_protocol::SessionId) -> Option<rcode_protocol::AgentMetrics>`

Consumers (`frontend_cli`, `frontend_daemon`, or user extensions) look up `scope.service::<dyn rcode_protocol::MetricsReader>()` with zero compile-time dependency on `rcode-observability` (`ARCH-INV-02`).

### `OBS-API-04`: Restart-Required Output Settings & Live Reload

- During `init`, `rcode-observability` declares exactly `["observability", "format"]` and `["observability", "log_file"]` restart-required through `ConfigStore::declare_restart_required_with_comparator` with stable comparator IDs `"observability.format"` and `"observability.log_file"` (`CORE-API-07`), before the startup registry freeze. No declaration is attempted in `post_init` or `run`; a late declaration follows the core startup-closed error contract.
- Restart-required equivalence for `["observability", "format"]` and `["observability", "log_file"]` is schema/default-normalized through those `CORE-API-07` `ConfigComparator`s, not raw JSON equality. The values at those paths are normalized under the declared `ObservabilityConfig` serde schema and its defaults: an absent section and a present section that omits the restart fields both normalize to `format = LogFormat::Compact` and `log_file = None`, an omitted `log_file` and an explicit `null` both normalize to `None`, a present value normalizes to its `PathBuf`, and `format` normalizes to the parsed `LogFormat` enum. Two `log_file` values are restart-equivalent only when those normalized `Path`/`PathBuf` values compare lexically equal component-wise (as `std::path::Path` equality does); the comparison performs no filesystem I/O — no canonicalization, symlink resolution, existence check, open, or read. Unknown object keys are ignored exactly as serde ignores them (no `deny_unknown_fields`) and never affect equivalence. Comparators are pure, noncapturing, deterministic, path-local, and stable for the registered paths' lifetime.
- A desired candidate whose raw representation differs while the normalized `format` and `log_file` are both equal MUST NOT report either path pending: that raw change is applied to the effective snapshot like any unmarked change, so the version increments and the outcome is `Applied` when nothing else is pending (`Unchanged` only when the effective document does not change either). Only a normalized value difference is restart-pending and keeps the active value in the effective candidate.
- A pending `format` or `log_file` change never swaps the active subscriber: the format selected at init/restart and the active sink (`stderr` or the file opened at init/restart) remain unchanged; the pending log file is not created, opened, truncated, or written, and no second subscriber is installed. Pending paths remain until process restart or until the desired value becomes comparator-equivalent to the active value, which clears them under `CORE-API-07`.
- A pending `log_file` change also never creates parent directories for the new destination.
- A committed `log_filter` change applies live through the existing `reload::Handle`. Every metric uses the effective tracking configuration (`track_token_usage`, `track_tool_latency`, `track_subagent_tree`) sampled once when the observer begins processing that event, not at publication/enqueue time; all tracking toggles for that event come from that single sample. A queued event published before a tracking commit but processed after it uses the new configuration, and a commit that lands after an event's sample affects the next event, not the event already being processed. Existing metrics remain valid and are not retroactively recomputed.
- Restart-required declarations, `config.restart_required` payloads, and returned pending paths expose only path segments and versions, never filter directives, log-file values, log contents, or secrets (`CTR-INV-06`).

### `OBS-API-05`: Checkpoint Participation, Observer Quiescence & Stateful Metrics Restore

- `checkpoint_participation()` returns `CheckpointParticipation::Participant` with a participant whose `schema_version()` is `1` (`CORE-API-09`). Participation is structural: every committed generation contains exactly one `observability` snapshot (possibly with empty counters and rows), and removing `rcode-observability` makes an existing generation fail the exact participant-set check closed instead of silently skipping its state.
- Quiescence follows the core phase order under the checkpoint preparation deadline (`CORE-API-02`):
  - `StopIngress` and `DrainProducers` are no-ops: observability accepts no external ingress and owns no producers. They MUST NOT cancel the observer drain, block producers, or emit events.
  - `DrainObservers` drains every observer receiver to empty, running each delivered event's handler exactly once, so stateful metrics reflect every event actually delivered during producer drain before capture. Events already dropped by the non-blocking observer subscription are irrecoverable; they are never replayed, fabricated, inferred from current configuration, or reconstructed from a synthetic event list. The phase returns only after the pending drain is complete; it MUST be safe when the `run` future already exited (or naturally returned `Ok`) and MUST NOT block on a closed receiver or a `run` loop that has already exited.
  - The observer drain state is shared with `run` so `quiesce(DrainObservers)` can complete the drain while `run` is still waiting for root cancellation; after it returns, no handler that mutates the collector is left pending at the capture boundary. Events published after the drain boundary are outside the captured generation and are not retroactively added.
- `capture` runs only after all three quiesce phases and reads the collector without replay. The version-1 payload carries the complete state:
  - global `AgentMetrics` (turns, input/output tokens, tool calls and failures, subagents spawned, config reloads succeeded/failed) and the global tool-latency `LatencySummary` (`count`, `total_ms`, `max_ms`, and every histogram bucket including the overflow bucket);
  - every per-session row retained by the collector keyed by `SessionId`, including rows for sessions closed before capture (their agent/turn maps may already be empty after the close summary): its `AgentMetrics`, its `LatencySummary` histogram, every `AgentNode` (`parent`, `depth`, `input_tokens`, `output_tokens`, `status`), and every `TurnUsage` token-reconciliation entry keyed by `(AgentId, TurnId)` (`observed`, `total`, `added`).
  - Rows, agents, and turn entries are serialized deterministically (sorted by their keys) so an unchanged collector produces an equal payload. The internal `LatencySummary`, `SessionMetrics`, `AgentNode`, and `TurnUsage` state MUST be serializable for schema version 1, directly or through isomorphic payload DTOs; `TurnUsage` serde support is part of this contract. The schema version pins the histogram bucket layout and reconciliation meaning; changing either requires a new payload schema version and a `prepare_restore` that explicitly accepts it.
  - Capture is read-only: it MUST NOT mutate live metrics or durable storage, install a second subscriber, open/truncate/write the log file, or emit events. It is cancel-safe because core may drop the capture future at the preparation deadline.
  - The payload contains no log lines, filter directives, log-file paths or contents, configuration values, credentials, or secrets, and is never logged or surfaced in events or errors.
- `prepare_restore` decodes the version-1 payload and fails closed on an unknown schema version, malformed or duplicate entries, a bucket-count/layout mismatch, or inconsistent histogram/reconciliation values. It performs no live mutation and no I/O. Restoration is independent of the capture-time tracking toggles: the current effective `"observability"` configuration is authoritative and supplies the active filter, `format`, `log_file`, and tracking toggles; those values and the subscriber/writer were already created during `init` and are never taken from the payload.
- `apply_restore` runs before any observer run (core applies every participant before `Initialized`/`run`) and installs the prepared state wholesale: it stores the global counters and histogram atomics and replaces the per-session table with exactly the captured rows. It never replays events, never calls the event aggregation handlers, never recomputes aggregates, and never emits synthetic metrics or config events. Because `TurnUsage` (`observed`, `total`, `added`) is restored, a turn whose `llm.response.completed` and `session.turn.completed` events straddled the checkpoint continues to reconcile to `max(total, observed)` and still never double counts.
- Restored metrics remain readable through `dyn rcode_protocol::MetricsReader`; they are not retroactively recomputed when a later reload changes tracking toggles. A `log_filter`, `format`, or `log_file` reload after restore follows `OBS-API-04` unchanged; no checkpoint path swaps the subscriber, opens the pending log file, or changes restart-required state.
- A capture, stage, or restore failure fails the whole generation or startup per core (`CTR-INV-08`); there is no partial metrics restore, zero-seed fallback, or replay-based recovery.

## What It MUST NOT Do

- **`OBS-EXC-01`**: MUST NOT register `FailFast` hooks (except `HOOK_CONFIG_VALIDATE` for its own `"observability"` namespace), MUST NOT return `HookOutcome::ShortCircuit` on any domain hook, and MUST NOT use blocking `EventBus::subscribe` on `Reliable` topics (MUST use `subscribe_observer`) — observability MUST NEVER block or alter execution (`DIR-INV-02`).
- **`OBS-EXC-02`**: MUST NOT write logs to `stdout` (would corrupt CLI output and `StdioNdjson` daemon frames); logs MUST target `stderr` or `log_file`.
- **`OBS-EXC-03`**: MUST NOT log plaintext API keys, raw `Authorization` headers, or unredacted secrets (`CTR-INV-06`).
- **`OBS-EXC-04`**: MUST NOT depend on any sibling extension crate (`ARCH-INV-02`) or panic if a global `tracing` subscriber was already initialized by a test/preset.
- **`OBS-EXC-05`**: MUST NOT replay events, call the aggregation handlers, recompute aggregates, or fabricate lagged/dropped events to rebuild checkpointed metrics; MUST NOT capture or restore the active subscriber, `EnvFilter`, log format, sink handle, or log-file contents; and MUST NOT log or expose participant payload bytes.

## Extension Points

- **Services Registered**: `dyn rcode_protocol::MetricsReader` (`CTR-API-02`, `PROTO-API-07`).
- **Hooks Registered**: `config.validate` (`"observability"` — validates section schema and `EnvFilter` directive syntax for both desired and effective candidates; side-effect-free and idempotent).
- **Checkpoint Participation**: `Participant` (`OBS-API-05`) — exactly one snapshot per generation carrying complete global/per-session metrics, histogram buckets, agent-tree rows, and token-reconciliation state; observer drain before capture; wholesale seed before observer run with no replay; config-derived sinks are never captured.
- **Restart-Required Declarations**: exactly `["observability", "format"]` and `["observability", "log_file"]` (`OBS-API-04`).
- **Events Consumed (Read-Only)**: `session.created`, `session.closed`, `session.turn.started`, `session.turn.completed`, `agent.subagent.spawned`, `agent.subagent.completed`, `llm.request.sent`, `llm.response.completed`, `llm.error`, `tool.call.started`, `tool.call.completed`, `config.reloaded`, `config.reload.failed`.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-core`, `rcode-protocol`, `tokio` (`sync`, `fs`), `serde`, `serde_json`, `async-trait`, `tracing`, `tracing-subscriber` (Cargo features: `env-filter`, `fmt`, `json`; the `reload` module is available via the default-enabled `std` feature). The version-1 checkpoint payload uses the existing `serde`/`serde_json` dependencies; no new runtime dependency is introduced by `OBS-API-05`.
- **Test-Only Dependencies** (`[dev-dependencies]`): `tokio` (`macros`, `rt`, `time`) for `#[tokio::test]`, `tokio::spawn`, and timeout-bounded async drain tests (runtime code uses only `sync` and `fs`); `tempfile` 3 provides unique per-test directories (`CTR-INV-07`).
- **Cargo Metadata**: Declares `[package.metadata.rcode] entry = "create_extension"` (`BLD-API-01`).
- **Configuration Namespace**: `"observability"`.

## Acceptance / Verification

- **`OBS-ACC-01`**: Removing `rcode-observability` from a preset causes zero behavioral changes in any other extension; enabling it records accurate per-session and global `AgentMetrics` queryable via `scope.service::<dyn rcode_protocol::MetricsReader>()` without backpressuring `Reliable` event producers. Across an existing checkpoint generation, removing the extension changes the declared participant set and therefore fails restore closed rather than skipping its state (`OBS-ACC-09`, `CORE-API-09`).
- **`OBS-ACC-02`**: Hot-reloading `"observability.log_filter"` dynamically updates the active `tracing` `EnvFilter` via `reload::Handle`, and invalid filter directives are rejected by `HOOK_CONFIG_VALIDATE` without altering the active filter; a valid `format`/`log_file` change leaves the active subscriber untouched and is reported as pending by `OBS-ACC-05`.
- **`OBS-ACC-03`**: Calling `init` when a global `tracing` subscriber is already installed succeeds cleanly without panicking.
- **`OBS-ACC-04`**: All log output targets the active sink (`stderr` or the log file selected at startup/restart), never `stdout`.
  - Starting with a file sink creates missing parent directories and the target file; reopening appends without losing existing records. If directory creation or file opening fails, the sink falls back to stderr and surfaces the I/O error.
- **`OBS-ACC-05`**: Starting with `Compact`/`stderr`, a valid reload changing only `format` to `json` and/or `log_file` to a new temp path returns `Partial`, leaves the version unchanged, reports exactly the paths whose desired values differ, emits `config.restart_required`, emits no `config.reloaded`, leaves logging compact on the active sink, and creates no new log file. Adding a valid `log_filter` change yields `Partial`, increments the version, live-updates the filter, and keeps the active format/sink. Reverting format/log_file to active values clears the pending paths, emits an empty restart-required list, and, when the candidate changes no effective state and leaves no pending paths, returns `Unchanged` with the unchanged version and no `config.reloaded`.
- **`OBS-ACC-06`**: `HOOK_CONFIG_VALIDATE` validates both desired and effective candidates side-effect-free: a valid desired format/log_file change plus a valid log_filter change is accepted as `Partial`, an invalid `EnvFilter` or unknown `format` in either candidate aborts the whole reload with `config.reload.failed`, and validation never opens the configured log file or installs a second subscriber.
- **`OBS-ACC-07`**: Using a deterministic observer-entry barrier and controlled event queue, every metric uses the effective tracking configuration sampled once when the observer begins processing the event. Start with tracking enabled, publish/enqueue a tool-call event, hold it before observer processing, commit a reload disabling `track_tool_latency`, then process it: the queued precommit event uses the new disabled configuration and records no latency metric, proving publication/enqueue time is not sampled. Commit `track_tool_latency=true` again, begin a second event and pause after the observer's entry sample but before aggregation, commit a disabling reload, release, and assert that the second event still records using its sampled enabled configuration while a third event processed after the commit records nothing. Assert the same processing-time sampling for `track_token_usage` and `track_subagent_tree`; existing metrics remain unchanged and are never retroactively recomputed.
- **`OBS-ACC-08`**: `format`/`log_file` restart equivalence is schema/default-normalized and I/O-free. Starting with an absent `"observability"` section (active `Compact` on stderr), a reload whose only change is adding `{ log_filter = "info", format = "compact" }` returns `Applied`, increments the version, reports no pending paths, emits no `config.restart_required`, and keeps the active subscriber and sink; removing that section again also returns `Applied` with no pending path. Changing `log_file` from omitted to `null` is likewise not pending and applies with `Applied`. With an active log file L, a desired spelling lexically equal to L (redundant or trailing separators) returns `Applied` with an incremented version and no pending path and never opens, creates, or truncates either file; a symlink alias of L and any lexically differing path remain pending under `Partial` with the unchanged version, and the pending file is not created or opened. Adding an unknown key to the section without changing a restart value applies with `Applied` and no pending path, and comparing nonexistent log paths succeeds without canonicalization, symlink resolution, stat, open, or read (canonicalization or resolution of a nonexistent path would fail).

- **`OBS-ACC-09`**: Checkpoint tests drive `observability` through `quiesce` → `capture` → `stage` → a new `Engine` restore using the explicit `InMemoryCheckpointBackend` (`CORE-API-10`). With queued observer events published before `DrainObservers`, the drain phase applies every delivered event exactly once before capture; an event dropped by the lossy observer subscription is counted as lag and is never fabricated, replayed, or inferred. The captured payload contains the complete global `AgentMetrics` and global `LatencySummary` (all eight buckets), every retained per-session row including closed-session rows, every `AgentNode`, and every `TurnUsage` (`observed`/`total`/`added`) entry. After restore, `global_snapshot`, `session_snapshot`, global/session histograms, agent nodes, and reconciliation state equal the captured values; no event handler ran during apply and no synthetic event was published; a subsequent `llm.response.completed`/`session.turn.completed` sequence continues reconciliation without double counting; `quiesce` is safe after the `run` future exits; and a malformed payload, unknown schema version, bucket-layout mismatch, or participant-set mismatch fails closed without a partial seed. The active subscriber/filter/format/sink and restart-required behavior are unchanged by restore and still follow `OBS-API-04` hot/restart rules.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `OBS-DEC-01` | Dedicated optional `rcode-observability` extension using `tracing-subscriber` reload handle + read-only `EventBus` subscription | Hardcode logging/metrics inside `rcode-core` or `agent_runtime` | Preserves core purity (`ARCH-INV-01`), guarantees zero interference (`DIR-INV-02`), and supports live dynamic log-level tuning during production debugging. |
| `OBS-DEC-02` | Restrict log sinks to `stderr` or file (never `stdout`) | Default `stdout` logging | Prevents log lines from corrupting interactive CLI streams and `StdioNdjson` JSON-RPC frames. |
| `OBS-DEC-03` | Declare `format`/`log_file` restart-required while `log_filter` and tracking toggles reload live | Rejecting any reload that changes output settings; rebuilding the subscriber on reload | Prevents observer/global-subscriber churn and mid-flight sink switches while keeping debug filtering and metric toggles tunable without restart. |
| `OBS-DEC-04` | Sample the effective tracking configuration once at observer processing entry per event; queued precommit events use the post-commit configuration, while a commit after sampling affects the next event | Sampling at publication/enqueue time; reading toggles per metric; recomputing already-recorded metrics | Gives live tracking toggles a deterministic processing-time boundary without publication-latency races, mixed per-metric configuration, or retroactive history changes. |
| `OBS-DEC-05` | Compare `format`/`log_file` restart equivalence through pure schema/default-normalized comparators (stable IDs `observability.format`/`observability.log_file`; absent and partial sections default to `Compact`/`None`; `log_file` lexical `Path` equality with no filesystem I/O), and apply raw-representation-only changes without a pending path | Raw JSON equality of the output settings; canonicalizing or opening `log_file` before comparison | Keeps restart detection tied to the output mode and sink the subscriber actually uses while letting harmless representation changes take effect immediately and never touching the configured file during comparison. |
| `OBS-DEC-06` | Declare `Participant`; drain observers to empty before capture; capture and restore the complete metrics collector state (global/per-session `AgentMetrics`, all latency histogram buckets, agent-tree rows, and `TurnUsage` reconciliation entries) wholesale before observer run; never replay or recompute; recreate log sinks/filters from current config | Stateless metrics that reset on restart; replaying event history to rebuild counters; sampling at capture only scalars without histogram/reconciliation state; checkpointing subscriber/filter/file handles | Preserves the user-selected full recoverable metrics exactly across graceful restart, keeps live-reload log behavior independent of checkpoint state, and avoids double counting or fabricated history after restore. |
