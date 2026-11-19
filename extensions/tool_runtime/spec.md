# Tool Runtime Extension Specification (`rcode-tool-runtime`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `TOOL`

## Purpose

Manages tool registration, structured JSON argument validation, sandboxed policy enforcement, concurrent batch execution, and built-in tools (`rcode-tool-runtime`). Implements and registers `dyn rcode_protocol::ToolExecutor` (`PROTO-API-04`) in root `Services` so callers (such as `agent_runtime` or user extensions) execute tool batches directly under their own `&Scope` — preserving narrowed `WorkspacePolicy`, `AgentContextState`, turn `CancellationToken`, and subagent ancestry — while emitting observational `tool.batch.*` and `tool.call.*` broadcast events (`DIR-INV-02`, `ARCH-INV-02`, `CTR-DEC-07`).

## Responsibilities

- Initialize or obtain `Arc<ToolRegistry>` (`PROTO-API-04`) via `scope.get_or_init_service` during `init`, register built-in tools (`read_file`, `write_file`, `execute_command`, and optional `spawn_subagent` bridge when `SubagentSpawner` service is present), and register `Arc<dyn ToolExecutor>` in root `Services`.
- Implement `ToolExecutor::execute_batch(&self, caller_scope: &Scope, batch_id, calls)` executing each batch's tool calls (concurrently up to `max_parallel_calls` while preserving deterministic result order matching the request slice), using `caller_scope` directly so inherited `WorkspacePolicy`, `AgentContextState::allowed_tools`, turn cancellation, and subagent parent ancestry are honored accurately.
- Validate each `ToolCallRequest` against its `ToolDefinition` (required parameters, `ParamType` checking, default injection, unknown key rejection; `raw_json_schema` is forwarded verbatim to LLM providers while runtime validation checks top-level parameter types/requirements unless a custom tool performs deeper internal checks) and enforce effective inherited `WorkspacePolicy` (canonicalized ancestor path containment for existing and non-existent files, atomic same-directory temp-file + rename writes, deny-by-default `allowed_commands`, direct `Command::new` argv execution without shell interpolation, timeout, and output byte caps).
- Invoke `hooks::TOOL_BEFORE_EXECUTE` (supporting security/approval `ShortCircuit`), `hooks::TOOL_AFTER_EXECUTE`, and `hooks::TOOL_ON_ERROR`, while emitting observational `Broadcast` events `tool.batch.requested`, `tool.call.started`, `tool.call.output_chunk`, `tool.call.completed`, and `tool.batch.completed`.
- Support hot-reloading `"tool_runtime"` policy configuration (`HOOK_CONFIG_VALIDATE` + `TOPIC_CONFIG_RELOADED`).

## Public Contract

### `TOOL-API-01`: Extension Identity, Ordering, & Factory

```rust
// Spec: TOOL-API-01
pub fn create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>;
```

`ToolRuntimeExtension` implements `rcode_core::Extension`:
- `name() -> "tool_runtime"`
- `depends_on() -> &[]`
- `after() -> &["config_loader"]`
- `init(&self, scope: &Scope)`: Loads `ToolRuntimeConfig` from `"tool_runtime"`, registers `HOOK_CONFIG_VALIDATE`, stores default `WorkspacePolicy` under `keys::WORKSPACE_POLICY` on the root scope, initializes `ToolRegistry` via `scope.get_or_init_service`, registers built-in tools, and registers `Arc<dyn ToolExecutor>` in root `Services` (`CTR-API-02`, `PROTO-API-04`).
- `run(&self, scope: Scope)`: Subscribes to `TOPIC_CONFIG_RELOADED` to update root `keys::WORKSPACE_POLICY` and live policy settings atomically until root cancellation.

### `TOOL-API-02`: Hot-Reloadable Configuration (`"tool_runtime"`)

```rust
// Spec: TOOL-API-02
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ToolRuntimeConfig {
    pub workspace_root: std::path::PathBuf,
    pub default_timeout_ms: u64,
    pub max_output_bytes: usize,
    /// Empty vector = deny-by-default (no external commands permitted).
    pub allowed_commands: Vec<String>,
    pub max_parallel_calls: usize,
    pub enable_builtin_fs: bool,
    pub enable_builtin_command: bool,
    pub enable_builtin_subagent_tool: bool,
}
```

Validation in `HOOK_CONFIG_VALIDATE`: `default_timeout_ms >= 50`, `max_output_bytes >= 256`, `max_parallel_calls >= 1`, and `workspace_root` must be a valid path.

### `TOOL-API-03`: Structured JSON Validation & Batch Execution Semantics

For each `ToolCallRequest` in `ToolExecutor::execute_batch(&self, caller_scope, batch_id, calls)` (after emitting observational `topics::TOOL_BATCH_REQUESTED` on `caller_scope`):
1. Resolve target tool from `ToolRegistry`; check caller agent's effective `allowed_tools` (inherited from `caller_scope.get_inherited(&keys::AGENT_CONTEXT)`) — unknown or disallowed tools produce `ToolCallResult { is_error: true, .. }`, invoke `hooks::TOOL_ON_ERROR`, and emit `tool.call.completed` without aborting sibling calls in the batch.
2. Validate `request.arguments` (`serde_json::Map<String, Value>`) against `ToolDefinition::parameters`:
   - Enforce `required: true` presence.
   - Verify JSON value matches `ParamType` (`String`, `Integer`, `Number`, `Boolean`, `Array`, `Object`).
   - Populate `ParameterSpec::default` for omitted optional parameters.
   - Reject unknown keys unless `raw_json_schema` explicitly permits additional properties.
3. Invoke `hooks::TOOL_BEFORE_EXECUTE`:
   - If `HookOutcome::ShortCircuit`, use `short_circuit_result` (or a default denied error `ToolCallResult`) without executing the tool.
4. Emit `topics::TOOL_CALL_STARTED` on `caller_scope` (observational only).
5. Execute `tool.execute(caller_scope, validated_args)` bounded by effective `caller_scope.get_inherited(&keys::WORKSPACE_POLICY)` (`default_timeout_ms`) and `caller_scope.cancellation()`.
6. Truncate output exceeding `WorkspacePolicy::max_output_bytes` cleanly on a UTF-8 boundary and set `truncated: true`.
7. Invoke `hooks::TOOL_AFTER_EXECUTE`, emit `topics::TOOL_CALL_COMPLETED`, place the result at its original index, and emit observational `topics::TOOL_BATCH_COMPLETED` before returning `Ok(results)`.

### `TOOL-API-04`: Built-in Tools & Security Invariants

Built-in tools implementing `rcode_protocol::Tool` (`PROTO-API-04`):
- **`read_file`** (`path: String`): Canonicalizes path and rejects any file resolving outside effective `WorkspacePolicy::workspace_root` (including symlink escapes).
- **`write_file`** (`path: String`, `content: String`, optional `create_parents: Boolean`): Resolves non-existent target files by canonicalizing the nearest existing ancestor directory, rejecting any lexical or symlink escape outside `workspace_root`, and writing atomically via a unique temporary file created inside the **same target parent directory** followed by atomic rename (avoiding cross-filesystem rename failures on Linux/macOS/Windows).
- **`execute_command`** (`program: String`, optional `args: Array<String>`, optional `cwd: String`):
  - Enforces deny-by-default `allowed_commands` (if `allowed_commands` is empty, rejects all commands).
  - Invokes `tokio::process::Command::new(&program).args(&args)` directly — MUST NEVER pass input through `sh -c` / `cmd /C` (prevents shell injection).
  - Kills the spawned process cleanly on timeout (`default_timeout_ms`) or `scope.cancellation()`, and caps combined stdout/stderr at `max_output_bytes`.
- **`spawn_subagent`** (`task: String`, optional `context_mode: String`, optional `allowed_tools: Array<String>`, optional `name: String`): Bridges to `scope.require_service::<dyn SubagentSpawner>()` (`PROTO-API-06`) so LLM tool calls can spawn collaborative subagents without `tool_runtime` depending on `agent_runtime`.

## What It MUST NOT Do

- **`TOOL-EXC-01`**: MUST NOT call LLM APIs directly or depend on `rcode-agent-runtime` or `rcode-llm-providers`.
- **`TOOL-EXC-02`**: MUST NOT read stdin or write directly to stdout/UI terminals.
- **`TOOL-EXC-03`**: MUST NOT execute commands via an implicit shell (`sh -c` / `cmd /C`) or bypass `workspace_root`, `allowed_commands`, timeout, or `max_output_bytes` policies.
- **`TOOL-EXC-04`**: MUST NOT drop or replace the caller's `Scope` with the root `Scope` during tool execution or `spawn_subagent` delegation (would bypass narrowed policies and single-turn cancellation).
- **`TOOL-EXC-05`**: MUST NOT expose raw mutable `ToolRegistry` internals publicly.

## Extension Points

- **Services Populated / Registered**: `ToolRegistry` and `dyn ToolExecutor` (`CTR-API-02`, `PROTO-API-04`). User extensions register custom `Tool`s into the same `ToolRegistry` via `get_or_init_service` without touching `rcode-tool-runtime` (`DIR-INV-04`).
- **Hooks Triggered**: `tool.before_execute`, `tool.after_execute`, `tool.on_error`.
- **Hooks Registered**: `config.validate` (`"tool_runtime"`).
- **Events Consumed**: `config.reloaded`.
- **Events Published (Observational `Broadcast`)**: `tool.batch.requested`, `tool.call.started`, `tool.call.output_chunk`, `tool.call.completed`, `tool.batch.completed`.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-core`, `rcode-protocol`, `tokio` (`process`, `fs`, `time`, `sync`, `io-util`), `futures-util`, `serde`, `serde_json`, `async-trait`, `tracing`.
- **Cargo Metadata**: Declares `[package.metadata.rcode] entry = "create_extension"` (`BLD-API-01`).
- **Configuration Namespace**: `"tool_runtime"`.

## Acceptance / Verification

- **`TOOL-ACC-01`**: `ToolRegistry` initializes in root `Services`, registers built-in and custom user tools, rejects duplicates, and enforces agent `allowed_tools` restrictions.
- **`TOOL-ACC-02`**: Missing required params, wrong `ParamType` (e.g., string passed for `Array`), unknown params, and unknown tool names return `is_error = true` results, trigger `tool.on_error`, and still complete sibling calls in the batch in original order.
- **`TOOL-ACC-03`**: `read_file` and `write_file` (including creating brand-new files in subdirectories) succeed inside `workspace_root` and reject both `../` traversal and symlink escapes outside `workspace_root`.
- **`TOOL-ACC-04`**: `execute_command` denies all commands when `allowed_commands` is empty, executes allowlisted binaries directly via argv (shell metacharacters like `; rm` are treated literally, not interpreted), kills timed-out/cancelled processes, and caps output at `max_output_bytes` with `truncated = true`.
- **`TOOL-ACC-05`**: A `tool.before_execute` hook returning `HookOutcome::ShortCircuit` prevents tool execution and returns its `short_circuit_result`; hot-reloading `"tool_runtime"` updates policy for subsequent calls without affecting unrelated extensions.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `TOOL-DEC-01` | Structured `serde_json::Map<String, Value>` arguments + `ParamType` validation + argv `Command::new` | Flat `HashMap<String, String>` + `sh -c` | Eliminates shell injection vulnerabilities and supports typed arrays/booleans/integers cleanly. |
| `TOOL-DEC-02` | Implement `dyn ToolExecutor` service executing directly under caller's `&Scope` while emitting `tool.batch.*` and `tool.call.*` as observational `Broadcast` events | Route tool execution asynchronously over `EventBus` without `Scope` handles | Preserves exact caller `WorkspacePolicy`, `AgentContextState`, turn `CancellationToken`, and subagent parent ancestry with zero `batch_id` race or scope retention leaks (`CTR-DEC-07`). |
| `TOOL-DEC-03` | Expose `spawn_subagent` tool via `SubagentSpawner` service lookup | Hard-depend on `rcode-agent-runtime` | Enables LLM-driven subagent delegation with zero crate coupling (`ARCH-INV-02`). |
