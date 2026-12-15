- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `CCM`

# Shared configuration command

## Purpose

Provide one statically linked `/config` implementation for trusted callers, independently of terminal rendering, transports and configuration storage. `rcode-config-command` is a workspace component, not a discoverable extension. Follow `../architecture.spec.md` (`ARCH-INV-02`), `../contracts.spec.md` (`CTR-API-02`, `CTR-EVT-02/03`) and `../core.spec.md` (`DIR-INV-01/02/04/06`).

## Responsibilities

- Bind the single descriptor from `../contracts/command/spec.md` (`CMD-API-01`) to the shared registry through the caller-bound command interface in `../contracts/protocol/spec.md` (`PROTO-API-08/12`). Supply the same handler and descriptor to minimal compositions without Loader. Preserve the history and echo policy before execution, including on invalid input.
- Project safe results into Protocol presentation text and provide safe path completion to both frontends. Loader remains the only producer of editor mutations, plans and their operation identities (`../extensions/config_loader/spec.md`, `CFG-API-09`).

## Public Contract

### `CCM-API-01`: Shared registration and invocation

Expose `register_config_command(&CommandRegistry) -> CoreResult<()>` and the shared `ConfigCommand` implementing Protocol's `CallerCommand`. Loader registers this handler with its root registry alongside `/reload`. An authorized frontend with an unclaimed `/config` name uses the same implementation, grammar and policy through a shared fallback provided here, without installing a different handler or replacing the rest of its command surface. Reject conflicting registrations. Apply one authorized registry view to help, listing, completion and strict preparation; caller-bound names and aliases never appear on unknown daemon origins. Configuration grammar, field classification, save planning and transport authorization must not be duplicated in individual frontends.

Each CLI instance or trusted daemon connection owns a separate, non-serializable `CommandCaller`. Execute against the root `Scope` and the strict parsed invocation. Keep `show` (including bare `/config`), `status`, `set`, `unset`, `save`, and `save confirm` semantics from `CQC-API-03`. Forward the decoded path and `RawRemainder` unchanged. No editor means only owner-attested source-independent defaults may be shown through the verified presentation batch; all other operations receive fixed unavailable feedback. Never inspect the raw snapshot to construct a fallback result.

### `CCM-API-02`: Private presentation

Return a `CallerCommandResult` with a `CommandOutput` containing a plain fallback and an explicit Protocol presentation (`PROTO-API-08/09`). Route inspection, status and confirmation previews to `popup`; short, value-free receipts and safe errors to `message`. Generate styles with the shared brace syntax. Insert projected data as inert literals, escape terminal controls, and never interpolate user input, raw TOML, underlying errors or capabilities. Plain text and styled text must describe the same result. No reply is published as an event or hook, stored in a session, or treated as evidence of an effect. A presentation in a private reply has exactly one audience: the invoking frontend or connection.

### `CCM-API-03`: Admission and confirmation

Preflight errors, reads, empty saves and warning-only previews have no identity. Forward the exact Loader-issued operation ID for an admitted mutation, including an admitted failure. Never allocate another operation ID or emit a completion. Preserve the single immutable plan and process-wide overlay under `CQC-API-03`; a save covers the whole accepted overlay, including changes made by other authorized callers. A preview replaces that caller's pending confirmation; arm it only after the originating preview is written or displayed. At ingress bind an explicit subsequent confirm to the exact armed preview of that caller. A pipelined confirm received before that boundary or after supersession fails without consuming a different plan. Consume the bound capability once, without replanning. Use internal epochs, never a wire capability. Missing, stale, unrelated and already-consumed capabilities fail closed. Serialize caller-bound commands per origin and drop continuation state with its owner. A client-supplied session ID or JSON object is not authority.

### `CCM-API-04`: Completion

Expose `ConfigCompletionPaths`, `safe_completion_paths(&Scope)` and display-only action/field descriptions for Protocol completion. Use `ConfigEditor::complete_path` or, when the service is absent, verified `BindingRegistry` metadata (`CQC-API-02/03`). Fail closed on service errors. Only exact eligible leaves receive their owner's static purpose text; branch stops carry navigation help only. Preserve quoted keys, UTF-8 ranges, spacing and one-component navigation. No value completion, field-name-based editor authorization or inferred schema. The same grammar and annotation apply in CLI and daemon.

## What It MUST NOT Do

- **`CCM-EXC-01`**: MUST NOT depend on an implementation extension, frontend, terminal library, preset or build discovery. MUST NOT create a second registry of settings, parser, configuration store, mutation path, operation issuer or remote endpoint.
- **`CCM-EXC-02`**: MUST NOT serialize or broadcast confirmation tokens, private configuration results, caller capabilities or input. Authorized direct replies may contain only the approved projection. Registration alone does not authorize a daemon connection. Existing Core reload notifications retain their exact section-name payload; they are not editor replies or configuration values.

## Dependencies & Configuration

- **`CCM-INV-01`**: Direct project dependencies are `rcode-core`, `rcode-protocol`, `rcode-command-contract` and `rcode-config-contract` (with `editor`). Only `std` and existing workspace `async-trait` are additionally needed. Loader, CLI and daemon use the library by Cargo path. No `[package.metadata.rcode]`, configuration section, runtime flags or new third-party dependencies.

## Acceptance / Verification

- **`CCM-ACC-01`**: Both frontends list, complete and execute the same descriptor. Exercise Loader presence/absence, safe metadata, literal braces and controls, command/field name collisions, quoted paths, branch and leaf completion, and process-only history.
- **`CCM-ACC-02`**: Verify popup versus message routing and plain fallback. Confirm configuration results bypass generic output hooks, events and other clients. Verify successful, failed and preview-only requests have the correct operation cardinality and that a second caller cannot confirm another caller's save or reuse a token.
- **`CCM-ACC-03`**: Targeted builds and tests complete with zero warnings and zero errors. No change to Core resolution, user configuration, trust outside the approved daemon origins, or persistence rules.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CCM-DEC-01` | One static command implementation and caller-owned continuations | Frontend copies; sibling extension dependencies; presentation logic in Core; a global confirmation slot | Preserves owner isolation, private RPC replies and the same behavior for both frontends. |
