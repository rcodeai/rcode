- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `CCM`

# Configuration command extension

## Purpose

Provide one statically linked `/config` implementation for CLI instances and daemon connections, independently of terminal rendering, transports and configuration storage. `rcode-config-command` is an optional discoverable extension. Follow `../../architecture.spec.md` (`ARCH-INV-02`), `../../contracts.spec.md` (`CTR-API-02`, `CTR-EVT-02/03`) and `../../core.spec.md` (`DIR-INV-01/02/04/06`).

## Responsibilities

- Bind the single descriptor from `../../contracts/command/spec.md` (`CMD-API-01`) to the shared registry through the caller-bound command interface in `../../contracts/protocol/spec.md` (`PROTO-API-08/12`). Provide the same descriptor and handler even without Loader when this extension is composed. Preserve the history and echo policy before execution, including on invalid input.
- Project safe results into Protocol presentation text and provide safe path completion to both frontends. Loader remains the only producer of editor mutations, plans and their operation identities (`../config_loader/spec.md`, `CFG-API-09`).

## Public Contract

### `CCM-API-01`: Shared registration and invocation

Expose `create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>` for the stateless `config_command` extension. In `init`, obtain or initialize the root `CommandRegistry` and register a single caller-bound `/config` handler. Reject conflicting registrations. No hard dependency on Loader or a frontend; resolve optional services at invocation time. Without this extension, frontends never synthesize the command. Use the same registered surface for help, completion, history, preparation and dispatch. Daemon visibility is independent of connection type.

Each CLI instance or daemon connection owns a separate, non-serializable `CommandCaller`. Execute against the root `Scope` and the strict parsed invocation. Keep `show` (including bare `/config`), `status`, `set`, `unset`, `save`, and `save confirm` semantics from `CQC-API-03`. Forward the decoded path and `RawRemainder` unchanged. No editor means only owner-attested source-independent defaults may be shown through the verified presentation batch; all other operations receive fixed unavailable feedback. Never inspect the raw snapshot to construct a fallback result. The `reload` alternative declares the Protocol reload terminal. Preflight `OperationReloader` availability, returning fixed private unavailable feedback without admission if absent. Transfer the ingress root unchanged to Loader; preserve correlation without issuing editor admission, duplicating feedback, or consuming save confirmation.

### `CCM-API-02`: Private presentation

Return a `CallerCommandResult` with a `CommandOutput` containing a plain fallback and an explicit Protocol presentation (`PROTO-API-08/09`). Route inspection, status and confirmation previews to `popup`; short, value-free receipts and safe errors to `message`. Generate styles with the shared brace syntax. Insert projected data as inert literals, escape terminal controls, and never interpolate unparsed user input, raw TOML, underlying errors or capabilities. Plain text and styled text must describe the same result. No reply is published as an event or hook, stored in a session, or treated as evidence of an effect. A presentation in a private reply has exactly one audience: the invoking frontend or connection. Private reports include canonical field paths, the affected source category and actionable failure guidance when known. Distinguish missing Loader, no registered presentation, and insufficient evidence without exposing protected values. List only authorized pending restart, unsaved and saved-but-masked paths and their visible counts in status, with a fixed notice independent of hidden membership; show every staged save path and the masked subset before confirmation. Preserve literal formatting in both renderings. Show groups by TOML parent section, with escaped keys and effective values on assignment lines. Leave one blank line after each group heading and between protected TOML sections. Keep scalar assignments consecutive. Use distinct, moderately saturated colors and bold keys, including inline-table keys. Color strings green, numbers orange and booleans purple throughout nested collections and `(default: …; apply: …; source: …)` annotations. Keep punctuation and labels gray, distinguish apply and source in blue tones, adding `pending` and `origin` per `CQC-API-02` only when applicable. Preserve withheld and absent states without inventing effective values. Group owner-hidden and unrecognized paths under `Protected settings` with fixed `<hidden>` markers. Never descend into an opaque field. Apply the same selector to authorized names with or without Loader. Use `quote_blocks` for private inspection. Replace tables and arrays of tables in each assignment and its annotations with unnumbered `<table>` and `<array of tables>` markers. Follow the assignment with nested Markdown blockquotes, one additional level per descent, full escaped TOML section paths and one `[[path]]` section per table-array element in order. Keep scalar arrays inline. Label each section in gray with its view (effective, default, pending or origin) and only the applicable independently proven source flags; do not infer child-specific sources from a mixed aggregate. Preserve empty collections without inventing elements.
Preserve the actionable public owner diagnostic for validation failures (`CQC-API-03`) in both private text representations. This does not create a second notification.
The Protocol `operation.message` is separate from a caller-bound configuration presentation and is never built by copying this command's `CommandOutput`, `PresentationRow`, direct result, or an observed business event. This command never publishes private presentation data globally. `operation.message` carries only the trusted opaque `source_id`; it has no server-produced `is_self` or viewer field. A TUI or remote RPC client may compare the event's `source_id` locally with its own trusted instance identity; the daemon `events.subscribe` acknowledgment supplies that connection's own `source_id` as specified by `PROTO-API-12`.


### `CCM-API-03`: Admission and confirmation

Preflight errors, reads, empty saves and warning-only previews have no identity. Forward the exact Loader-issued operation ID for an admitted mutation, including an admitted failure. Never allocate another operation ID or emit a completion. Preserve the single immutable plan and process-wide overlay under `CQC-API-03`; a save covers the whole accepted overlay, including changes made by other authorized callers. A preview replaces that caller's pending confirmation; arm it only after the originating preview is written or displayed. At ingress bind an explicit subsequent confirm to the exact armed preview of that caller. A pipelined confirm received before that boundary or after supersession fails without consuming a different plan. Consume the bound capability once, without replanning. Use internal epochs, never a wire capability. For daemon callers, wait for the private `command.confirmation_ready` delivery signal (`DMN-API-03`); its request ID is correlation only. Missing, stale, unrelated and already-consumed capabilities fail closed. Serialize caller-bound commands per origin and drop continuation state with its owner. A client-supplied session ID or JSON object is not authority.
For an admitted editor mutation, forward the active caller's trusted `source_id` unchanged to Loader with the existing mutation input; it is assigned by trusted CLI/daemon ingress, never taken from parsed command arguments or RPC parameters. Loader alone owns the resulting `operation.message`; this handler does not synthesize a duplicate from the typed result, activity, or configuration events. Reads, previews, and pre-admission errors retain only the existing private direct response, with no operation message. Existing command result and operation-ID contents remain unchanged.


### `CCM-API-04`: Completion

Implement the generic caller command input and confirmation contracts (`PROTO-API-08`) with descriptions attached directly to the segmented sources for Protocol completion. The shared descriptor owns action and confirmation descriptions (`CMD-API-01`). Use `ConfigEditor::complete_path` or, when the service is absent, verified `BindingRegistry` metadata (`CQC-API-02/03`). Fail closed on service errors. Only exact eligible leaves receive their owner's static purpose text; branch stops carry navigation help only. Preserve quoted keys, UTF-8 ranges, spacing and one-component navigation. Offer `set` only static syntax for an exact verified owner path: `true`/`false`, paired quotes, explicitly allowed quoted enum choices, paired brackets and matching array element suggestions. Place the cursor inside empty pairs. No protected fields, actual/default values, dynamic inference, field-name-based editor authorization, description lookup by rendered label or inferred schema. The same grammar and sources apply in CLI and daemon.

## What It MUST NOT Do

- **`CCM-EXC-01`**: MUST NOT depend on an implementation extension, frontend, terminal library, preset or build helper. MUST NOT create a second registry of settings, parser, configuration store, mutation path, operation issuer or remote endpoint.
- **`CCM-EXC-02`**: MUST NOT serialize or broadcast confirmation tokens, private configuration results, caller capabilities or input. Direct replies may contain only the approved projection. An RPC reply belongs to the connection that requested it, regardless of transport. Existing Core reload notifications retain their exact section-name payload; they are not editor replies or configuration values.

## Dependencies & Configuration

- **`CCM-INV-01`**: Direct project dependencies are `rcode-core`, `rcode-protocol`, `rcode-command-contract` and `rcode-config-contract` (with `editor`). Only `std` and existing workspace `async-trait` are additionally needed. Declare `[package.metadata.rcode]` per `EXT-INV-02`. No configuration section, runtime flags or new third-party dependencies.

## Acceptance / Verification

- **`CCM-ACC-01`**: When composed, both frontends list, complete and execute the same descriptor. Verify neither frontend advertises or installs `/config` when its extension is absent. Exercise Loader presence/absence, safe metadata, literal braces and controls, command/field name collisions, quoted paths, branch and leaf completion, and process-only history.
- **`CCM-ACC-02`**: Verify popup versus message routing and plain fallback. Confirm configuration results bypass generic output hooks, events and other clients. Verify successful, failed and preview-only requests have the correct operation cardinality and that a second caller cannot confirm another caller's save or reuse a token.
- **`CCM-ACC-03`**: Targeted builds and tests complete with zero warnings and zero errors. No change to Core resolution, user configuration, or persistence rules.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CCM-DEC-01` | One independently composed command extension and caller-owned continuations | Frontend copies; sibling extension dependencies; presentation logic in Core; a global confirmation slot | Preserves owner isolation, private RPC replies and the same behavior for both frontends. |
