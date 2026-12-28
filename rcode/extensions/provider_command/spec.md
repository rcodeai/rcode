- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PCM`

# Provider command

## Purpose and responsibilities

Own the one `/provider` command for all registered provider account handlers. Register at root init as a stateless extension with a `create_extension` factory. Use the shared descriptor, parser, execution and dynamic input APIs (`PROTO-API-08`) for CLI and daemon alike.

## Public contract

`PCM-API-01`: Offer `/provider` and `/provider ls [family]` to list families, methods, accounts, activation, progress and outstanding instructions in the shared long-text presentation. Offer `/provider login <family|account> [method]` for login or account-bound reauthorization, `/provider cancel <family>` for cancellation, `/provider logout <account>` for one account and `/provider reconcile <family>` for supported registration recovery. Validate arguments against the selected handler before dispatch. Never silently use another account. Provide described dynamic completions for families, accounts and methods. Accept no credential arguments. Use the default input policy (`PROTO-API-08`) for process and persistent history and input echo. Unknown or unavailable targets give actionable errors.

`/provider rm <account>` removes an active or signed-out registration via `PAU-API-02` under a single action, never by dispatching two commands. Offer only unambiguous, supported removal targets. Complete logout only with active accounts. Login continues to offer signed-out accounts for reauthorization. Show `(signed out)` in gray, `(active)` in green and pending recovery distinctly. Render optional labeled account details only for active entries in direct list presentations, using `PROTO-API-09` and preserving plain output.

`PCM-API-02`: Route via `PAU-API-01..03`. Direct queries publish nothing. Each admitted action settles its permit once, including rejection by the handler. Publish one action summary and report asynchronous challenges and outcomes through the built-in `provider.auth.*` kinds (`PROTO-API-12`, `CTR-EVT-03`). Do not hold a strong root reference in a callback. No dependence on notification delivery for correctness.

## Exclusions and dependencies

`PCM-EXC-01`: No provider-specific commands, authentication flow logic, credential material, sibling implementations, persistent state or configuration. Depend on Core, Protocol, provider auth contract and workspace async support. Included by chatbot and daemon, not minimal.

## Acceptance

`PCM-ACC-01`: Offline tests cover dispatch, description-bearing completions, listing, login and reauthorization, cancellation, targeted logout and removal, list-only detail visibility, invalid targets and notification lifecycle with an independent handler.

## Decisions

| ID | Choice | Rejected alternatives | Rationale |
|---|---|---|---|
| `PCM-DEC-01` | Single optional command extension | Separate commands per provider | Preserve the same vocabulary across clients and optional providers. |
