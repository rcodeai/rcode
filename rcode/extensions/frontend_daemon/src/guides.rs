//! Static public usage guides for `[frontend.daemon]` presentations (`CQC-API-02`).

pub(crate) const TRANSPORT_GUIDE: &str = r#"The daemon exchanges NDJSON JSON-RPC on one tagged transport table. `type` selects the connection type: `tcp_loopback` with an integer `port` from 0 to 65535, `unix_socket` with a non-empty `path` (Unix targets only), or `stdio_ndjson`, which needs no endpoint member. Unknown object members are ignored. A `tcp_loopback` listener binds only the IPv4 loopback address `127.0.0.1`; port `0` asks the operating system for an ephemeral loopback port when the listener binds, and the actual bound address is reported by runtime transport status. A Unix socket path may begin with `~` or `~/...` to expand against the home directory; its parent directory must already exist because the daemon creates only the socket file. Empty paths, trailing separators, and final `.` or `..` components are rejected before binding; `~user` and relative paths remain literal.

Only a change of connection type (`tcp_loopback`, `unix_socket`, or `stdio_ndjson`) requires a process restart. Such a change is reported as pending, leaves the active listener and established connections untouched, and keeps the active transport while other daemon fields still apply on reload. A same-type endpoint change, meaning a different TCP port or Unix socket path, applies live without a restart: the daemon prepares and activates the new listener asynchronously, shares connection permits and rate buckets across old and new listeners, keeps established connections usable, stops accepting on the old listener, and removes the old socket only if it still owns that path. If binding the new endpoint fails, the active endpoint and all clients remain in place, the failure is reported by transport status, and activation retries until it succeeds or a newer target supersedes it. A raw spelling change that resolves to the endpoint already bound is a no-op and does not rebind.

Omitting `transport` or the whole `[frontend.daemon]` table uses the built-in default; a present malformed value is rejected rather than defaulted.

Illustrative synthetic TOML values (not defaults):

```toml
[frontend.daemon]
transport = { type = "tcp_loopback", port = 0 }
```

```toml
[frontend.daemon]
transport = { type = "unix_socket", path = "~/rcode-example.sock" }
```

```toml
[frontend.daemon]
transport = { type = "stdio_ndjson" }
```
"#;

pub(crate) const MAX_CONNECTIONS_GUIDE: &str = r#"`max_connections` is the maximum number of simultaneously accepted client connections, shared across listener transitions and transports. The value must be a positive integer of at least 1 that fits the platform integer range. It is a next-use limit: a reload changes admission for subsequent connection accepts without closing or resetting already established connections.

If a reload lowers the limit below the current number of active connections, existing connections are grandfathered and remain fully usable; no connection is closed to enforce the new limit. New connections are refused while the active count is at or above the new limit, and admission resumes as existing connections close. Raising the limit applies to subsequent accepts. This connection limit is separate from the per-connection request rate and burst limits, which update existing connections immediately. Omitting the field or the whole table uses the built-in default; an explicit out-of-range or non-integer value rejects the reload.

Illustrative synthetic TOML value (not a default):

```toml
[frontend.daemon]
max_connections = 128
```
"#;

pub(crate) const MAX_FRAME_BYTES_GUIDE: &str = r#"`max_frame_bytes` bounds the content bytes of one inbound NDJSON JSON-RPC frame, excluding its trailing newline or CRLF, and is enforced before JSON parsing or deserialization. The resolved value must be at least 1024 bytes. Supply either a non-negative integer byte count or a strict byte-size string: ASCII decimal digits followed by exactly one case-sensitive unit `B`, `KB`, `MB`, `GB`, or `TB` (powers of 1000) or `KiB`, `MiB`, `GiB`, or `TiB` (powers of 1024). Whitespace, signs, decimal points, exponents, compound expressions, bare numeric strings, and unknown units are rejected; conversion checks overflow and does not round. For example, `1MiB` means 1,048,576 bytes and `1MB` means 1,000,000 bytes; `1023B` and `1.5MiB` are invalid.

The limit applies to frame reads started after a reload's new effective configuration is observed; a frame read already in progress keeps the limit it captured. Raising the limit is an explicit operator choice and matters for requests carrying inline images because the frame is checked before deserialization and before any image normalization or resize. This setting controls inbound frames only; outbound frame, reply-queue, and notification-queue limits are fixed and independent of this value. Omitting the field uses its built-in default; malformed or below-minimum values reject the reload.

Illustrative synthetic TOML value (not a default):

```toml
[frontend.daemon]
max_frame_bytes = "1MiB"
```

The integer byte form is equivalent and accepted:

```toml
[frontend.daemon]
max_frame_bytes = 1048576
```
"#;

pub(crate) const RATE_LIMITS_GUIDE: &str = r#"`max_requests_per_second` and `max_request_burst` jointly define a per-connection token bucket for inbound daemon frames. `max_requests_per_second` is the sustained refill rate, and `max_request_burst` is the bucket capacity that allows short bursts; both must be positive integers of at least 1 within the `u32` range. Every received frame, including a notification, charges one token inside the daemon's admission gate. A fresh connection starts with a full bucket equal to the effective burst. When no token is available, a request receives JSON-RPC error `-32029` (`Rate limit exceeded`), a notification is dropped without a response, and the connection stays open. Each connection has its own bucket, so one client's traffic never consumes another client's tokens.

Unlike `max_connections`, changes to either limit apply immediately to existing connections as well as new ones when a reload commits. At a commit boundary, each existing bucket first accrues tokens up to the boundary at the previous rate, capped at the previous burst, and is then clamped to the new burst; tokens are never reset to full. Lowering the burst clamps the current balance without disconnecting the client, and raising the burst adds no tokens, so subsequent elapsed time fills only toward the new capacity. A commit that does not change the effective configuration, including a pending-only restart-required transport change, records no boundary and neither replenishes nor clamps tokens. Tune the pair together when changing throughput: the rate controls sustained traffic while the burst controls tolerance for spikes. Omitting either field uses its built-in default; values below 1 or outside the `u32` range reject the reload.

Illustrative synthetic TOML values (not defaults):

```toml
[frontend.daemon]
max_requests_per_second = 50
max_request_burst = 100
```
"#;

pub(crate) const SCHEDULES_GUIDE: &str = r#"`schedules` is a hot-reloadable array of periodic trigger tables. Each entry requires all five members: `id` (string identifier), `session_id` (string target session identifier), `interval_secs` (whole seconds or a duration string), `prompt` (string turn input), and `enabled` (boolean). Unknown members inside an entry are ignored; an empty array removes all triggers, and an omitted field uses the built-in empty list. A missing required member, wrong type, or invalid value rejects the reload. Keep `id` values distinct across entries: a firing is matched back to its entry by `id` and `enabled` state.

`interval_secs` accepts either an integer of at least 1 or a strict duration string: ASCII decimal digits followed by exactly one case-sensitive unit `ms`, `s`, `m`, `h`, or `d`, and the duration must convert exactly to whole seconds. For example, `1`, `"1s"`, `"1m"`, and `"1d"` are valid; `"500ms"`, `"1.5s"`, `"1 s"`, `"+1s"`, `"1e3ms"`, `"1s2m"`, and `"0s"` are rejected. Setting `enabled = false` keeps an entry in the list but does not run its timer.

For each enabled entry, the daemon starts a timer after the configuration is active and submits the first trigger only after one full `interval_secs`; it does not fire immediately. Each firing creates fresh operation and turn identifiers and publishes one internal, root-scoped session-turn submission carrying the configured `session_id` verbatim and `prompt` as the turn input. A reload that changes the effective list cancels and replaces all timers for future ticks; an already admitted firing is not altered. The target session is not validated when the configuration is parsed: at firing time the runtime routes the submission by the configured `session_id`, and whether an unknown session is created or the turn fails depends on the separate `agent_runtime.auto_create_session` setting. Triggered submissions produce no JSON-RPC reply and are never delivered through event subscriptions. A prompt is ordinary configuration text submitted verbatim, so avoid placing secrets in it.

Illustrative synthetic TOML values (not defaults or live session IDs):

```toml
[[frontend.daemon.schedules]]
id = "periodic-check"
session_id = "synthetic-session-id"
interval_secs = "5m"
prompt = "Summarize the current status"
enabled = true
```
"#;
