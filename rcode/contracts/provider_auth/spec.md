- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PAU`

# Provider account management contract

## Purpose and responsibilities

Make account lifecycle operations available before any inference provider exists. Share only typed metadata, callbacks and a root registry, independent of physical provider activation (`PROTO-API-05`).

## Public contract

`PAU-API-01`: `ProviderAuthRegistry` is created through the root typed service API by the first participant. Register `Arc<dyn ProviderAuth>` during init by stable family ID. Reject empty, ambiguous or duplicate identifiers and missing descriptions. Return stable snapshots without retaining locks over callbacks. Account targets must resolve uniquely; never use registration order to break ties or invoke an unvalidated target.

`PAU-API-02`: Each handler returns a synchronous, nonblocking snapshot with family ID, description, supported methods and descriptions (first is default), account IDs, display labels, active state, current authorization status, transient user instructions when ready and support for reconciliation. Operations return boxed Send futures with public sanitized errors. Login accepts an optional existing account, optional method and a reporter. Return admission promptly, not the authorization outcome. The handler owns bounded workers, cancellation and shutdown. Cancel addresses the family's pending attempt, logout addresses exactly one account, and reconcile republishes local state without forcing login. Reauthorization preserves the selected identity. Refresh snapshots after mutations; queries may load authoritative state asynchronously.

Account removal is opt-in. The handler exposes `can_remove()` (default false) and `remove(account)` (default unsupported). Removal targets exactly one registration, signs out an active account as part of the operation, and forgets its local record. Revalidate at mutation time and prevent delayed credential writers from restoring removed accounts. Retain other registrations. Return a public outcome distinguishing unconfirmed remote revocation from local persistence failure.

Distinguish active, signed-out and pending recovery states. An account may carry labeled display details in a direct list result only while active. Keep the full details out of completion snapshots, command input, activity and global notices. Supply a concise distinguishing label in the account completion description; insert only the stable ID.

`PAU-API-03`: A reporter receives one optional challenge and one terminal success, failure or cancellation per admitted login. Never send an expired challenge after completion. Only user-facing instructions under `CTR-EVT-03` may carry a URL and user code. State must remain queryable if delivery fails.

Terminal reports distinguish successful completion, rejection/failure and cancellation. A completed attempt supersedes any unpublished challenge. The command settles admission before forwarding asynchronous notices.

## Exclusions and dependencies

`PAU-EXC-01`: No discovery metadata, I/O, CLI, network clients, credential storage or provider implementation. Use standard library and optional Core and Protocol only. No config.

## Acceptance

`PAU-ACC-01`: Offline tests exercise duplicate rejection, stable snapshots, method validation and unambiguous targeting with more than one family or account.

## Decisions

| ID | Choice | Rejected alternatives | Rationale |
|---|---|---|---|
| `PAU-DEC-01` | Independent registry | Require an active physical provider | Accounts can log in before activation. |
