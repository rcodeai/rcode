//! Headless, multi-session programmatic frontend for `rcode`.
//!
//! The daemon exposes a framed JSON-RPC 2.0 / NDJSON transport over stdio, a Unix domain
//! socket, or a loopback TCP socket and bridges every request exclusively through the typed
//! `Services`, `EventBus`, and `ConfigStore` contracts owned by `rcode-core` and
//! `rcode-protocol`. It never depends on a sibling frontend, orchestrator, provider, or tool
//! implementation crate (`DMN-EXC-02`, `ARCH-INV-02`).
//!
//! Spec: `DMN-API-01..05`, `DMN-ACC-01..11`, `DMN-EXC-01..04`, `CTR-INV-07`

#![forbid(unsafe_code)]

mod codec;
mod rpc;
mod outbound;
mod status_api;
mod schedule;
mod transport;
mod config_bindings;
mod guides;
#[cfg(test)]
mod tests;

use rcode_core::{
    BoxFuture, ByteSizeResolver, ConfigDiagnostic, ConfigDocument, ConfigPath,
    ConfigReloadedEvent, ConfigResolutionContext, ConfigSnapshot, ConfigValidationPayload,
    ConfigValueErrorKind, CoreError, CoreResult, DurationResolver, DurationUnit, EventReceiver,
    Extension, HookOutcome, QuiescePhase, Scope, ScopeFilter, HOOK_CONFIG_VALIDATE,
    TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::{OperationIdIssuer, TurnId};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};
use std::time::Duration as StdDuration;
#[cfg(unix)]
use rcode_core::{PathExpansion, PathResolver};

/// Raw parent namespace containing shared and component-owned frontend settings.
pub(crate) const FRONTEND_CONFIG_NAMESPACE: &str = "frontend";
/// Canonical nested configuration path owned by this extension (`DMN-API-02`).
pub(crate) const CONFIG_NAMESPACE: &str = "frontend.daemon";
const DAEMON_CONFIG_SECTION: &str = "daemon";
/// Canonical extension identity (`DMN-API-01`).
pub(crate) const EXTENSION_NAME: &str = "frontend_daemon";
/// `source_frontend` recorded on every submitted turn (`DMN-API-03`).
pub(crate) const SOURCE_FRONTEND: &str = "frontend_daemon";

/// Static owner field labels used by value-free validation diagnostics (`CTR-API-05`).
const FIELD_DAEMON: &str = "frontend.daemon";
const FIELD_TRANSPORT: &str = "frontend.daemon.transport";
const FIELD_TRANSPORT_TYPE: &str = "frontend.daemon.transport.type";
const FIELD_TRANSPORT_PATH: &str = "frontend.daemon.transport.path";
const FIELD_TRANSPORT_PORT: &str = "frontend.daemon.transport.port";
const FIELD_MAX_CONNECTIONS: &str = "frontend.daemon.max_connections";
const FIELD_MAX_FRAME_BYTES: &str = "frontend.daemon.max_frame_bytes";
const FIELD_MAX_REQUESTS_PER_SECOND: &str = "frontend.daemon.max_requests_per_second";
const FIELD_MAX_REQUEST_BURST: &str = "frontend.daemon.max_request_burst";
const FIELD_SCHEDULES: &str = "frontend.daemon.schedules";
const FIELD_SCHEDULE_ID: &str = "frontend.daemon.schedules[*].id";
const FIELD_SCHEDULE_SESSION_ID: &str = "frontend.daemon.schedules[*].session_id";
const FIELD_SCHEDULE_INTERVAL: &str = "frontend.daemon.schedules[*].interval_secs";
const FIELD_SCHEDULE_PROMPT: &str = "frontend.daemon.schedules[*].prompt";
const FIELD_SCHEDULE_ENABLED: &str = "frontend.daemon.schedules[*].enabled";

/// Default cap on simultaneously accepted client connections.
const DEFAULT_MAX_CONNECTIONS: usize = 64;
/// Default maximum accepted NDJSON frame size (1 MiB), always checked before deserialization
/// (`DMN-EXC-03`).
const DEFAULT_MAX_FRAME_BYTES: usize = 1024 * 1024;
/// Default per-connection request refill rate (`DMN-API-02`, `DMN-API-03`).
const DEFAULT_MAX_REQUESTS_PER_SECOND: u32 = 20;
/// Default per-connection request burst capacity (`DMN-API-02`, `DMN-API-03`).
const DEFAULT_MAX_REQUEST_BURST: u32 = 40;
/// Stable comparator ID for the restart-required daemon transport (`DMN-API-04`, `CORE-API-07`).
const TRANSPORT_COMPARATOR_ID: &str = "frontend_daemon.transport";
/// Stable synchronous commit-observer ID for daemon derived state (`DMN-API-04`, `CORE-INV-08`).
const CONFIG_OBSERVER_ID: &str = "frontend_daemon.config";

/// Native home reader for the immutable resolution context (`HOME` / `USERPROFILE` only).
fn process_home_dir() -> Option<PathBuf> {
    #[cfg(unix)]
    {
        std::env::var_os("HOME")
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    }
    #[cfg(windows)]
    {
        std::env::var_os("USERPROFILE")
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    }
    #[cfg(not(any(unix, windows)))]
    {
        None
    }
}

/// Monotonic time source for per-connection token buckets (`DMN-API-03`, `CTR-INV-07`).
///
/// Production connections use [`SystemClock`]; unit tests inject a manually advanced clock so
/// refill behavior is deterministic without sleeping.
pub(crate) trait MonotonicClock: Send + Sync {
    /// Returns a monotonically nondecreasing timestamp.
    fn now(&self) -> std::time::Duration;
}

/// Monotonic process-local clock backed by [`std::time::Instant`].
pub(crate) struct SystemClock {
    start: std::time::Instant,
}

impl SystemClock {
    fn new() -> Self {
        Self {
            start: std::time::Instant::now(),
        }
    }
}

impl MonotonicClock for SystemClock {
    fn now(&self) -> std::time::Duration {
        self.start.elapsed()
    }
}

/// One connection's token-bucket state (`DMN-API-03`, `DMN-API-04`).
///
/// Only the accumulated tokens and the last refill instant persist across reloads; the active
/// rate and burst always come from the commit-linearized effective snapshot passed to
/// `ConfigStore::admit`. A commit boundary accrues at the previous rate, capped by the previous
/// burst, and then clamps to the effective burst (`DMN-ACC-08`).
pub(crate) struct TokenBucket {
    tokens: f64,
    last_refill: StdDuration,
}

impl TokenBucket {
    pub(crate) fn new(now: StdDuration, burst: u32) -> Self {
        Self {
            tokens: f64::from(burst),
            last_refill: now,
        }
    }

    /// Accrues toward `burst` at `requests_per_second` and charges one token.
    pub(crate) fn debit(
        &mut self,
        now: StdDuration,
        requests_per_second: u32,
        burst: u32,
    ) -> bool {
        self.accrue(now, requests_per_second, burst);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// Applies one commit boundary: previous-rate accrual capped by the previous burst, then
    /// clamped to the effective burst without ever replenishing or resetting tokens
    /// (`DMN-API-04`).
    pub(crate) fn apply_boundary(
        &mut self,
        boundary: StdDuration,
        previous_requests_per_second: u32,
        previous_burst: u32,
        effective_burst: u32,
    ) {
        self.accrue(boundary, previous_requests_per_second, previous_burst);
        self.tokens = self.tokens.min(f64::from(effective_burst));
    }

    fn accrue(&mut self, now: StdDuration, requests_per_second: u32, burst: u32) {
        let elapsed = now.saturating_sub(self.last_refill).as_secs_f64();
        self.tokens =
            (self.tokens + elapsed * f64::from(requests_per_second)).min(f64::from(burst));
        self.last_refill = now;
    }
}

/// Resolves the configured transport of the daemon (`DMN-API-02`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DaemonTransport {
    /// Newline-delimited JSON-RPC over stdin/stdout (for IDE/supervisor integration).
    StdioNdjson,
    /// Unix domain socket (Unix targets).
    #[cfg(unix)]
    UnixSocket { path: PathBuf },
    /// Loopback TCP socket (cross-platform; default transport: `127.0.0.1:7878`).
    ///
    /// `port: 0` requests an OS-assigned ephemeral loopback port resolved during `post_init`
    /// (`CTR-INV-07`); the actual address is exposed through
    /// [`FrontendDaemonExtension::bound_endpoint`].
    TcpLoopback { port: u16 },
}

impl Default for DaemonTransport {
    fn default() -> Self {
        Self::TcpLoopback { port: 7878 }
    }
}

/// Actual endpoint bound by [`FrontendDaemonExtension::post_init`], exposed through
/// [`FrontendDaemonExtension::bound_endpoint`] (`DMN-API-02`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundEndpoint {
    Stdio,
    Tcp(std::net::SocketAddr),
    #[cfg(unix)]
    Unix(PathBuf),
}

/// Committed target and observable activation state for the daemon transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportStatus {
    /// Latest committed effective target; same-type endpoint updates replace it without restart.
    pub target: DaemonTransport,
    /// Actual endpoint currently accepting new connections; unchanged by a failed switch.
    pub bound: Option<BoundEndpoint>,
    /// Latest failed activation for `target`, with the attempted endpoint and bind error;
    /// cleared on success or supersession.
    pub error: Option<String>,
}

fn target_matches_bound(target: &DaemonTransport, bound: Option<&BoundEndpoint>) -> bool {
    match (target, bound) {
        (DaemonTransport::StdioNdjson, Some(BoundEndpoint::Stdio)) => true,
        (DaemonTransport::TcpLoopback { port }, Some(BoundEndpoint::Tcp(address))) => {
            address.port() == *port && address.ip().is_loopback()
        }
        #[cfg(unix)]
        (DaemonTransport::UnixSocket { path }, Some(BoundEndpoint::Unix(bound_path))) => {
            path == bound_path
        }
        _ => false,
    }
}

/// One declarative periodic trigger owned by the daemon (`DMN-API-02`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduledTrigger {
    /// Unique identifier for this scheduled trigger.
    pub id: String,
    /// Target session ID receiving the scheduled prompt.
    pub session_id: String,
    /// Trigger interval in seconds (`>= 1`), also accepting duration strings.
    pub interval_secs: u64,
    /// Prompt text submitted on each trigger tick.
    pub prompt: String,
    /// Enables or pauses this scheduled trigger.
    pub enabled: bool,
}

/// Hot-reloadable `[frontend.daemon]` configuration (`DMN-API-02`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonConfig {
    /// Listening or I/O transport (`tcp_loopback`, `stdio_ndjson`, or `unix_socket`). Restart-required.
    pub transport: DaemonTransport,
    /// Connection limit. Default `64`.
    pub max_connections: usize,
    /// Maximum accepted frame size in bytes, enforced before deserialization (`DMN-EXC-03`).
    /// Default `1_048_576` (1 MiB).
    pub max_frame_bytes: usize,
    /// Per-connection token-bucket refill rate in requests per second (`DMN-API-03`).
    /// Must be `>= 1`. Default `20`; hot-reloadable for existing connections.
    pub max_requests_per_second: u32,
    /// Maximum burst size of the per-connection token bucket (`DMN-API-03`).
    /// Must be `>= 1`. Default `40`; hot-reloadable for existing connections.
    pub max_request_burst: u32,
    /// Periodic triggers. Default empty.
    #[serde(default)]
    pub schedules: Vec<ScheduledTrigger>,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            transport: DaemonTransport::default(),
            max_connections: DEFAULT_MAX_CONNECTIONS,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_requests_per_second: DEFAULT_MAX_REQUESTS_PER_SECOND,
            max_request_burst: DEFAULT_MAX_REQUEST_BURST,
            schedules: Vec::new(),
        }
    }
}

impl DaemonConfig {
    /// Validates the daemon's own configuration contract (`DMN-API-01`, `DMN-API-02`).
    ///
    /// A schema-valid transport change is accepted; restart-required equivalence and pending
    /// reporting belong to the registered `"frontend_daemon.transport"` comparator
    /// (`DMN-API-04`, `CORE-API-07`).
    fn validate(&self) -> Result<(), ConfigDiagnostic> {
        if self.max_connections < 1 {
            return Err(config_diagnostic(
                FIELD_MAX_CONNECTIONS,
                "range",
                "use an integer greater than zero",
            ));
        }
        if self.max_frame_bytes < 1024 {
            return Err(config_diagnostic(
                FIELD_MAX_FRAME_BYTES,
                "range",
                "use a value of at least 1024 bytes",
            ));
        }
        if self.max_requests_per_second < 1 {
            return Err(config_diagnostic(
                FIELD_MAX_REQUESTS_PER_SECOND,
                "range",
                "use an integer greater than zero",
            ));
        }
        if self.max_request_burst < 1 {
            return Err(config_diagnostic(
                FIELD_MAX_REQUEST_BURST,
                "range",
                "use an integer greater than zero",
            ));
        }
        if self.schedules.iter().any(|trigger| trigger.interval_secs < 1) {
            return Err(config_diagnostic(
                FIELD_SCHEDULE_INTERVAL,
                "range",
                "use a duration of at least one second",
            ));
        }
        Ok(())
    }
}

/// Resolves the optional daemon child from the raw shared frontend section.
///
/// Shared-only `[frontend]` settings do not make the daemon child present.
fn daemon_section(frontend: Option<&Value>) -> CoreResult<Option<&Value>> {
    let Some(frontend) = frontend else {
        return Ok(None);
    };
    let frontend = frontend.as_object().ok_or_else(|| {
        CoreError::Config(format!(
            "invalid value for '{CONFIG_NAMESPACE}': invalid_type (parent '{FRONTEND_CONFIG_NAMESPACE}' must be an object)"
        ))
    })?;
    Ok(frontend.get(DAEMON_CONFIG_SECTION))
}

/// Restart equivalence for `["frontend", "daemon", "transport"]`
/// (`DMN-API-04`, `DMN-DEC-06`).
///
/// An absent or partial `[frontend.daemon]` section uses per-field defaults. Explicit malformed
/// transport values remain invalid; serde ignores unknown fields and tag/field order. Only the
/// parsed connection-type discriminant is compared: endpoints and raw spellings are ignored with
/// no path expansion, filesystem, or socket I/O.
fn transport_comparator(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    let active = normalized_transport(active, path)?;
    let desired = normalized_transport(desired, path)?;
    Ok(transport_connection_type(&active) == transport_connection_type(&desired))
}

fn transport_connection_type(transport: &DaemonTransport) -> u8 {
    match transport {
        DaemonTransport::StdioNdjson => 0,
        #[cfg(unix)]
        DaemonTransport::UnixSocket { .. } => 1,
        DaemonTransport::TcpLoopback { .. } => 2,
    }
}

fn config_diagnostic(
    field: &'static str,
    code: &'static str,
    guidance: &'static str,
) -> ConfigDiagnostic {
    ConfigDiagnostic::new(EXTENSION_NAME, field, code, guidance)
}

fn byte_size_guidance(kind: ConfigValueErrorKind) -> &'static str {
    match kind {
        ConfigValueErrorKind::InvalidType | ConfigValueErrorKind::InvalidValue => {
            "use a byte count integer or a strict size string such as 512KiB"
        }
        ConfigValueErrorKind::InvalidSyntax => {
            "use a byte count integer or a strict size string such as 512KiB"
        }
        ConfigValueErrorKind::UnsupportedUnit => {
            "use units B, KB, MB, GB, TB, KiB, MiB, GiB, or TiB"
        }
        ConfigValueErrorKind::MissingHome => {
            "use a byte count integer or a strict size string such as 512KiB"
        }
        ConfigValueErrorKind::Overflow | ConfigValueErrorKind::InexactConversion => {
            "use a byte size within the supported range"
        }
    }
}

fn duration_guidance(kind: ConfigValueErrorKind) -> &'static str {
    match kind {
        ConfigValueErrorKind::InvalidType
        | ConfigValueErrorKind::InvalidValue
        | ConfigValueErrorKind::MissingHome => {
            "use a non-negative integer or a duration string such as 30s"
        }
        ConfigValueErrorKind::InvalidSyntax => {
            "use a non-negative integer or a duration string such as 30s"
        }
        ConfigValueErrorKind::UnsupportedUnit => "use duration units ms, s, m, h, or d",
        ConfigValueErrorKind::Overflow => "use a duration within the supported range",
        ConfigValueErrorKind::InexactConversion => {
            "use a duration that converts exactly to whole seconds"
        }
    }
}

fn path_guidance(kind: ConfigValueErrorKind) -> &'static str {
    match kind {
        ConfigValueErrorKind::InvalidType => "use a string socket path",
        ConfigValueErrorKind::InvalidSyntax => "use a supported socket path spelling",
        ConfigValueErrorKind::UnsupportedUnit => "use a string socket path",
        ConfigValueErrorKind::InvalidValue => "use a non-empty socket path",
        ConfigValueErrorKind::MissingHome => {
            "cannot expand '~' without a home directory; use an absolute or relative path"
        }
        ConfigValueErrorKind::Overflow => "use a socket path within the supported length",
        ConfigValueErrorKind::InexactConversion => "use a string socket path",
    }
}

fn parse_bounded_u64(
    value: &Value,
    field: &'static str,
    type_guidance: &'static str,
    range_guidance: &'static str,
) -> Result<u64, ConfigDiagnostic> {
    match value.as_u64() {
        Some(number) => Ok(number),
        None if value.is_number() => Err(config_diagnostic(field, "range", range_guidance)),
        None => Err(config_diagnostic(field, "invalid_type", type_guidance)),
    }
}

fn parse_max_connections(value: &Value) -> Result<usize, ConfigDiagnostic> {
    let number = parse_bounded_u64(
        value,
        FIELD_MAX_CONNECTIONS,
        "use a non-negative integer",
        "use an integer greater than zero within the supported range",
    )?;
    usize::try_from(number).map_err(|_| {
        config_diagnostic(
            FIELD_MAX_CONNECTIONS,
            "range",
            "use an integer greater than zero within the supported range",
        )
    })
}

fn parse_max_frame_bytes(value: &Value) -> Result<usize, ConfigDiagnostic> {
    ByteSizeResolver::new()
        .resolve_usize(value, FIELD_MAX_FRAME_BYTES)
        .map_err(|error| {
            config_diagnostic(error.field(), error.kind().code(), byte_size_guidance(error.kind()))
        })
}

fn parse_bounded_u32(
    value: &Value,
    field: &'static str,
) -> Result<u32, ConfigDiagnostic> {
    let number = parse_bounded_u64(
        value,
        field,
        "use a non-negative integer",
        "use an integer greater than zero within the supported range",
    )?;
    u32::try_from(number).map_err(|_| {
        config_diagnostic(
            field,
            "range",
            "use an integer greater than zero within the supported range",
        )
    })
}

fn parse_max_requests_per_second(value: &Value) -> Result<u32, ConfigDiagnostic> {
    parse_bounded_u32(value, FIELD_MAX_REQUESTS_PER_SECOND)
}

fn parse_max_request_burst(value: &Value) -> Result<u32, ConfigDiagnostic> {
    parse_bounded_u32(value, FIELD_MAX_REQUEST_BURST)
}

fn parse_required_string(
    object: &serde_json::Map<String, Value>,
    key: &str,
    field: &'static str,
) -> Result<String, ConfigDiagnostic> {
    match object.get(key) {
        None => Err(config_diagnostic(
            field,
            "missing",
            "set a value for this required field",
        )),
        Some(Value::String(value)) => Ok(value.clone()),
        Some(_) => Err(config_diagnostic(
            field,
            "invalid_type",
            "use a string",
        )),
    }
}

fn parse_required_bool(
    object: &serde_json::Map<String, Value>,
    key: &str,
    field: &'static str,
) -> Result<bool, ConfigDiagnostic> {
    match object.get(key) {
        None => Err(config_diagnostic(
            field,
            "missing",
            "set a value for this required field",
        )),
        Some(Value::Bool(value)) => Ok(*value),
        Some(_) => Err(config_diagnostic(
            field,
            "invalid_type",
            "use true or false",
        )),
    }
}

fn parse_schedules(value: &Value) -> Result<Vec<ScheduledTrigger>, ConfigDiagnostic> {
    let Some(entries) = value.as_array() else {
        return Err(config_diagnostic(
            FIELD_SCHEDULES,
            "invalid_type",
            "use an array of schedule tables",
        ));
    };
    let resolver = DurationResolver::new(DurationUnit::Seconds);
    let mut schedules = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some(object) = entry.as_object() else {
            return Err(config_diagnostic(
                FIELD_SCHEDULES,
                "invalid_type",
                "each schedule entry must be a table",
            ));
        };
        let id = parse_required_string(object, "id", FIELD_SCHEDULE_ID)?;
        let session_id =
            parse_required_string(object, "session_id", FIELD_SCHEDULE_SESSION_ID)?;
        let Some(interval) = object.get("interval_secs") else {
            return Err(config_diagnostic(
                FIELD_SCHEDULE_INTERVAL,
                "missing",
                "set interval_secs to a non-negative duration of at least one second",
            ));
        };
        let interval_secs = resolver
            .resolve(interval, FIELD_SCHEDULE_INTERVAL)
            .map_err(|error| {
                config_diagnostic(
                    error.field(),
                    error.kind().code(),
                    duration_guidance(error.kind()),
                )
            })?;
        let prompt = parse_required_string(object, "prompt", FIELD_SCHEDULE_PROMPT)?;
        let enabled = parse_required_bool(object, "enabled", FIELD_SCHEDULE_ENABLED)?;
        schedules.push(ScheduledTrigger {
            id,
            session_id,
            interval_secs,
            prompt,
            enabled,
        });
    }
    Ok(schedules)
}

#[cfg(unix)]
const TRANSPORT_TYPE_GUIDANCE: &str =
    "use stdio_ndjson, unix_socket, or tcp_loopback";
#[cfg(not(unix))]
const TRANSPORT_TYPE_GUIDANCE: &str = "use stdio_ndjson or tcp_loopback";

/// Parses one typed transport, including the immutable Unix-path context.
fn parse_transport_value(
    value: &Value,
    context: &ConfigResolutionContext,
) -> Result<DaemonTransport, ConfigDiagnostic> {
    #[cfg(not(unix))]
    let _ = context;
    let Some(object) = value.as_object() else {
        return Err(config_diagnostic(
            FIELD_TRANSPORT,
            "invalid_type",
            "configure a transport table such as { type = \"tcp_loopback\", port = 7878 }",
        ));
    };
    let Some(kind) = object.get("type") else {
        return Err(config_diagnostic(
            FIELD_TRANSPORT_TYPE,
            "missing",
            "set type to a supported transport type",
        ));
    };
    let Some(kind) = kind.as_str() else {
        return Err(config_diagnostic(
            FIELD_TRANSPORT_TYPE,
            "invalid_type",
            TRANSPORT_TYPE_GUIDANCE,
        ));
    };
    match kind {
        "stdio_ndjson" => Ok(DaemonTransport::StdioNdjson),
        "tcp_loopback" => {
            let Some(port) = object.get("port") else {
                return Err(config_diagnostic(
                    FIELD_TRANSPORT_PORT,
                    "missing",
                    "set port to an integer between 0 and 65535",
                ));
            };
            let number = parse_bounded_u64(
                port,
                FIELD_TRANSPORT_PORT,
                "use an integer between 0 and 65535",
                "use an integer between 0 and 65535",
            )?;
            let port = u16::try_from(number).map_err(|_| {
                config_diagnostic(
                    FIELD_TRANSPORT_PORT,
                    "range",
                    "use an integer between 0 and 65535",
                )
            })?;
            Ok(DaemonTransport::TcpLoopback { port })
        }
        #[cfg(unix)]
        "unix_socket" => {
            let Some(path_value) = object.get("path") else {
                return Err(config_diagnostic(
                    FIELD_TRANSPORT_PATH,
                    "missing",
                    "set path to a string socket path",
                ));
            };
            let Some(raw_path) = path_value.as_str() else {
                return Err(config_diagnostic(
                    FIELD_TRANSPORT_PATH,
                    "invalid_type",
                    "use a string socket path",
                ));
            };
            if !valid_unix_socket_path(std::path::Path::new(raw_path)) {
                return Err(config_diagnostic(
                    FIELD_TRANSPORT_PATH,
                    "invalid_value",
                    "use a socket path without a trailing separator or final '.' or '..'",
                ));
            }
            let path = PathResolver::new(PathExpansion::ExpandHome)
                .resolve(path_value, FIELD_TRANSPORT_PATH, context)
                .map_err(|error| {
                    config_diagnostic(
                        error.field(),
                        error.kind().code(),
                        path_guidance(error.kind()),
                    )
                })?;
            if !valid_unix_socket_path(&path) {
                return Err(config_diagnostic(
                    FIELD_TRANSPORT_PATH,
                    "invalid_value",
                    "use a socket path without a trailing separator or final '.' or '..'",
                ));
            }
            Ok(DaemonTransport::UnixSocket { path })
        }
        _ => Err(config_diagnostic(
            FIELD_TRANSPORT_TYPE,
            "invalid_value",
            TRANSPORT_TYPE_GUIDANCE,
        )),
    }
}

fn parse_daemon_section(
    section: Option<&Value>,
    context: &ConfigResolutionContext,
) -> Result<DaemonConfig, ConfigDiagnostic> {
    let Some(section) = section else {
        return Ok(DaemonConfig::default());
    };
    let Some(object) = section.as_object() else {
        return Err(config_diagnostic(
            FIELD_DAEMON,
            "invalid_type",
            "configure [frontend.daemon] as a table",
        ));
    };
    let defaults = DaemonConfig::default();
    let transport = match object.get("transport") {
        None => defaults.transport,
        Some(value) => parse_transport_value(value, context)?,
    };
    let max_connections = match object.get("max_connections") {
        None => defaults.max_connections,
        Some(value) => parse_max_connections(value)?,
    };
    let max_frame_bytes = match object.get("max_frame_bytes") {
        None => defaults.max_frame_bytes,
        Some(value) => parse_max_frame_bytes(value)?,
    };
    let max_requests_per_second = match object.get("max_requests_per_second") {
        None => defaults.max_requests_per_second,
        Some(value) => parse_max_requests_per_second(value)?,
    };
    let max_request_burst = match object.get("max_request_burst") {
        None => defaults.max_request_burst,
        Some(value) => parse_max_request_burst(value)?,
    };
    let schedules = match object.get("schedules") {
        None => defaults.schedules,
        Some(value) => parse_schedules(value)?,
    };
    Ok(DaemonConfig {
        transport,
        max_connections,
        max_frame_bytes,
        max_requests_per_second,
        max_request_burst,
        schedules,
    })
}

/// Parses a candidate `[frontend]` section for daemon validation (`DMN-API-02`).
fn read_section(
    frontend: Option<&Value>,
    context: &ConfigResolutionContext,
) -> Result<DaemonConfig, ConfigDiagnostic> {
    let section = match frontend {
        None => None,
        Some(frontend) => {
            let Some(object) = frontend.as_object() else {
                return Err(config_diagnostic(
                    FIELD_DAEMON,
                    "invalid_type",
                    "configure [frontend] and its daemon child as tables",
                ));
            };
            object.get(DAEMON_CONFIG_SECTION)
        }
    };
    parse_daemon_section(section, context)
}

fn invalid_transport() -> CoreError {
    CoreError::Config(format!(
        "invalid value for '{CONFIG_NAMESPACE}.transport': invalid_value"
    ))
}

fn validate_transport_spelling(value: &Value) -> CoreResult<()> {
    #[cfg(unix)]
    if value.get("type").and_then(Value::as_str) == Some("unix_socket") {
        let raw_path = value
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| CoreError::Config(format!(
                "invalid value for '{CONFIG_NAMESPACE}.transport.path': invalid_type"
            )))?;
        if !valid_unix_socket_path(std::path::Path::new(raw_path)) {
            return Err(CoreError::Config(format!(
                "invalid value for '{CONFIG_NAMESPACE}.transport.path': invalid_value"
            )));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn valid_unix_socket_path(path: &std::path::Path) -> bool {
    use std::os::unix::ffi::OsStrExt;

    let bytes = path.as_os_str().as_bytes();
    let final_component = bytes.rsplit(|byte| *byte == b'/').next().unwrap_or(bytes);
    !(bytes.is_empty()
        || bytes.last() == Some(&b'/')
        || final_component == b"."
        || final_component == b"..")
}

/// Normalizes one document's `[frontend.daemon].transport` under the declared serde schema.
///
/// Missing fields use their owner defaults; explicit malformed transport values remain invalid.
/// Only the raw transport is deserialized here, with no resolver or filesystem I/O.
fn normalized_transport(
    document: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<DaemonTransport> {
    let segments = path.segments();
    if segments.len() != 3
        || segments[0] != FRONTEND_CONFIG_NAMESPACE
        || segments[1] != DAEMON_CONFIG_SECTION
        || segments[2] != "transport"
    {
        return Err(CoreError::Config(format!(
            "{CONFIG_NAMESPACE}.transport comparator received an unexpected path"
        )));
    }
    let Some(section) = daemon_section(document.get(FRONTEND_CONFIG_NAMESPACE))? else {
        return Ok(DaemonConfig::default().transport);
    };
    let section = section.as_object().ok_or_else(|| {
        CoreError::Config(format!(
            "invalid value for '{CONFIG_NAMESPACE}': invalid_type"
        ))
    })?;
    let Some(transport) = section.get("transport") else {
        return Ok(DaemonConfig::default().transport);
    };
    validate_transport_spelling(transport)?;
    DaemonTransport::deserialize(transport).map_err(|_| invalid_transport())
}

/// Parses a present raw daemon section for focused owner-parser assertions.
#[cfg(test)]
pub(crate) fn resolve_config(
    section: &Value,
    context: &ConfigResolutionContext,
) -> Result<DaemonConfig, ConfigDiagnostic> {
    parse_daemon_section(Some(section), context)
}

/// Durable graceful-ingress latch and admitted-work accounting for graceful drain
/// (`DMN-API-05`, `CORE-API-09`).
///
/// `quiesce(StopIngress)` closes the latch once and it never reopens, so a later hot reload of
/// `schedules` or any other daemon-owned field cannot restart admission. Every externally
/// admitted unit of work (connection route setup, one frame reservation that is completed by
/// its token-bucket debit plus handler enqueue, one scheduled trigger publication) holds an
/// [`AdmittedWork`] permit; `DrainProducers` waits for the count to reach zero, which proves no
/// daemon task can mutate producer-visible state after the drain returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IngressAdmissionFailure {
    Closed,
    RateLimited,
}

#[derive(Clone)]
pub(crate) struct IngressGate {
    inner: Arc<IngressGateInner>,
}

struct IngressGateInner {
    state: Mutex<IngressState>,
    closed: tokio::sync::Notify,
    drained: tokio::sync::Notify,
}

struct IngressState {
    closed: bool,
    admitted: usize,
}

impl IngressGate {
    fn new() -> Self {
        Self {
            inner: Arc::new(IngressGateInner {
                state: Mutex::new(IngressState {
                    closed: false,
                    admitted: 0,
                }),
                closed: tokio::sync::Notify::new(),
                drained: tokio::sync::Notify::new(),
            }),
        }
    }

    /// Installs the durable latch exactly once (`DMN-API-05`).
    pub(crate) fn close(&self) {
        let was_closed = {
            let mut state = lock_or_recover(&self.inner.state);
            let was_closed = state.closed;
            state.closed = true;
            was_closed
        };
        if !was_closed {
            // Wake every accept loop, connection reader, and scheduler waiting on the latch.
            self.inner.closed.notify_waiters();
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        lock_or_recover(&self.inner.state).closed
    }

    /// Runs `action` while the ingress latch is open, holding the latch lock so a concurrent
    /// `close` cannot interleave with the action. Returns `None` when the latch is already
    /// closed (`DMN-API-04`, `DMN-API-05`).
    pub(crate) fn with_open<T>(&self, action: impl FnOnce() -> T) -> Option<T> {
        let state = lock_or_recover(&self.inner.state);
        if state.closed {
            return None;
        }
        Some(action())
    }

    /// Reserves one unit of external work that needs no per-frame token debit (`DMN-API-05`).
    /// The check and count increment are linearized with [`Self::close`], so
    /// `DrainProducers` cannot observe zero while admitted setup or scheduled work is active.
    /// Frame ingress uses `try_admit_charged` to combine its debit and reservation.
    pub(crate) fn try_admit(&self) -> Option<AdmittedWork> {
        let mut state = lock_or_recover(&self.inner.state);
        if state.closed {
            return None;
        }
        state.admitted += 1;
        Some(AdmittedWork {
            gate: Arc::clone(&self.inner),
        })
    }

    /// Debits and reserves one frame atomically with the ingress latch (`DMN-API-05`).
    ///
    /// The caller runs this inside `ConfigStore::admit`, so effective limits and the ingress
    /// decision share one commit boundary. The latch lock is held only around the synchronous
    /// debit and permit count; `StopIngress` never waits for the config admission guard.
    pub(crate) fn try_admit_charged(
        &self,
        charge: impl FnOnce() -> bool,
    ) -> Result<AdmittedWork, IngressAdmissionFailure> {
        let mut state = lock_or_recover(&self.inner.state);
        if state.closed {
            return Err(IngressAdmissionFailure::Closed);
        }
        if !charge() {
            return Err(IngressAdmissionFailure::RateLimited);
        }
        state.admitted += 1;
        Ok(AdmittedWork {
            gate: Arc::clone(&self.inner),
        })
    }


    /// Clears the latch for a fresh daemon lifetime (`DMN-API-01`).
    ///
    /// `init` is the single point where admission may become available again; a hot reload
    /// never calls this, so the sealed state installed by `StopIngress` is durable within one
    /// engine lifetime (`DMN-API-05`).
    pub(crate) fn reopen(&self) {
        let mut state = lock_or_recover(&self.inner.state);
        state.closed = false;
        state.admitted = 0;
    }

    /// Resolves once the latch is installed, without spinning; safe when already closed.
    pub(crate) async fn wait_closed(&self) {
        loop {
            let notified = self.inner.closed.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if self.is_closed() {
                return;
            }
            notified.await;
        }
    }

    /// Resolves once every admitted unit of work has completed (`DMN-API-05`).
    pub(crate) async fn wait_drained(&self) {
        loop {
            let notified = self.inner.drained.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if lock_or_recover(&self.inner.state).admitted == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// One admitted unit of external daemon work (`DMN-API-05`).
///
/// Dropping the permit (including through task cancellation/abort during teardown) releases the
/// producer-drain slot, so a natural `run` exit or a forced cancellation can never leave the
/// drain barrier waiting on a task that no longer exists.
pub(crate) struct AdmittedWork {
    gate: Arc<IngressGateInner>,
}


impl Drop for AdmittedWork {
    fn drop(&mut self) {
        let drained = {
            let mut state = lock_or_recover(&self.gate.state);
            state.admitted -= 1;
            state.admitted == 0
        };
        if drained {
            self.gate.drained.notify_waiters();
        }
    }
}

/// Test-only gate that holds one admitted unit of work before its dispatch
/// (`DMN-API-05`, `DMN-ACC-11`).
///
/// The daemon's drain-window tests install one gate per daemon instance after their setup
/// requests completed. Every subsequently admitted request handler or scheduled publication
/// parks as its first action, holding its [`AdmittedWork`] permit, so tests can prove
/// `StopIngress` returns before admitted work starts and `DrainProducers` joins it. Each parked
/// unit announces itself through `entered` and consumes one independent `proceed` permit, so
/// multiple units can be held and released separately. The type is compiled only for tests.
#[cfg(test)]
pub(crate) struct TestDispatchGate {
    pub(crate) entered: tokio::sync::Semaphore,
    pub(crate) proceed: tokio::sync::Semaphore,
}

#[cfg(test)]
impl TestDispatchGate {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: tokio::sync::Semaphore::new(0),
            proceed: tokio::sync::Semaphore::new(0),
        })
    }

    /// Announces that one admitted unit is parked, then consumes one release permit.
    async fn park(&self) {
        self.entered.add_permits(1);
        let permit = self
            .proceed
            .acquire()
            .await
            .expect("test handler dispatch gate proceed semaphore closed");
        // Consume the permit instead of returning it to the semaphore; every released gate
        // admits exactly one parked handler.
        permit.forget();
    }
}

/// Headless multi-session JSON-RPC/NDJSON daemon frontend (`DMN-API-01`).
pub struct FrontendDaemonExtension {
    inner: Arc<DaemonInner>,
}

impl FrontendDaemonExtension {
    pub fn new() -> Self {
        Self { inner: Arc::new(DaemonInner::new()) }
    }

    /// Returns the actual bound endpoint once `post_init` succeeds, e.g. the resolved
    /// ephemeral port when configured with `TcpLoopback { port: 0 }` (`DMN-API-02`, `CTR-INV-07`).
    pub fn bound_endpoint(&self) -> Option<BoundEndpoint> {
        self.inner.bound_endpoint()
    }

    /// Reports the committed target, actual bound endpoint, and latest transport activation failure.
    pub fn transport_status(&self) -> Option<TransportStatus> {
        self.inner.transport_status()
    }

    /// Replaces the monotonic clock before clients connect; test-only deterministic time source.
    #[cfg(test)]
    pub(crate) fn set_clock_for_test(&self, clock: Arc<dyn MonotonicClock>) {
        self.inner.set_clock_for_test(clock);
    }

    /// Replaces the injected home used by `ExpandHome` path resolution (`DMN-ACC-16`).
    #[cfg(test)]
    pub(crate) fn set_home_dir_for_test(&self, home_dir: Option<PathBuf>) {
        self.inner.set_home_dir_for_test(home_dir);
    }

    /// Snapshot of the config currently used for admission/accept decisions.
    #[cfg(test)]
    pub(crate) fn active_config_for_test(&self) -> Arc<DaemonConfig> {
        self.inner.config()
    }

    /// Installs the per-instance pre-handler dispatch gate used by drain-window tests
    /// (`DMN-API-05`, `DMN-ACC-11`). Requests admitted after installation park before their
    /// handler starts.
    #[cfg(test)]
    pub(crate) fn set_handler_dispatch_gate_for_test(&self, gate: Arc<TestDispatchGate>) {
        self.inner.set_handler_dispatch_gate(gate);
    }

    /// Installs the per-instance gate parked after scheduled-trigger admission and before the
    /// publication dispatch (`DMN-ACC-11`).
    #[cfg(test)]
    pub(crate) fn set_schedule_dispatch_gate_for_test(&self, gate: Arc<TestDispatchGate>) {
        self.inner.set_schedule_dispatch_gate(gate);
    }

    /// Arms a one-shot signal fired at the start of the next `DrainProducers` callback
    /// (`DMN-ACC-11`); tests poll the drain future once after this barrier to prove pending.
    #[cfg(test)]
    pub(crate) fn set_drain_entered_for_test(&self, signal: Arc<tokio::sync::Semaphore>) {
        self.inner.set_drain_entered(signal);
    }

    /// Serves one injectable in-memory stdio connection; used by unit tests so the stdio
    /// transport can be verified without touching process-wide stdin/stdout (`CTR-INV-07`).
    #[cfg(test)]
    pub(crate) async fn serve_stdio_for_test<R, W>(
        &self,
        scope: Scope,
        reader: R,
        writer: W,
    ) -> CoreResult<()>
    where
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let Some(setup_work) = self.inner.ingress().try_admit() else {
            scope.cancellation().cancelled().await;
            return Ok(());
        };
        rpc::serve_connection(
            Arc::clone(&self.inner),
            scope,
            reader,
            writer,
            setup_work,
        )
        .await
    }
}

impl Default for FrontendDaemonExtension {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl Extension for FrontendDaemonExtension {
    // Spec: DMN-API-01
    fn name(&self) -> &str {
        EXTENSION_NAME
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &["config_loader", "agent_runtime", "llm_balancer"]
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        if lock_or_recover(&self.inner.prepared).is_some()
            || lock_or_recover(&self.inner.reload_rx).is_some()
            || self.inner.bound_endpoint().is_some()
        {
            return Err(CoreError::External {
                extension: EXTENSION_NAME.to_string(),
                message: "frontend_daemon is already initialized".to_string(),
            });
        }
        scope.get_or_init_service::<OperationIdIssuer, _>(|| Arc::new(OperationIdIssuer::new()));
        self.inner.ingress().reopen();
        self.inner.reset_transport_shutdown();
        let context = self.inner.config_context();
        let bindings =
            config_bindings::DaemonConfigBindings::register(scope, context.as_ref())?;
        self.inner.set_config_bindings(bindings.clone());
        let reload_rx = scope.event_bus().subscribe(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?;
        let hook_bindings = bindings.clone();
        let hook_context = Arc::clone(&context);
        scope
            .hooks()
            .register(&HOOK_CONFIG_VALIDATE, 0, move |scope, payload| {
                validate_daemon_reload(
                    hook_bindings.clone(),
                    hook_context.clone(),
                    scope,
                    payload,
                )
            })?;
        config_bindings::register_presentation_hook(scope, bindings.presentation_owner())?;
        scope.config_store().declare_restart_required_with_comparator(
            ConfigPath::new([FRONTEND_CONFIG_NAMESPACE, DAEMON_CONFIG_SECTION, "transport"])?,
            TRANSPORT_COMPARATOR_ID,
            transport_comparator,
        )?;
        let observer_inner = Arc::downgrade(&self.inner);
        scope
            .config_store()
            .register_observer(CONFIG_OBSERVER_ID, move |previous, effective| {
                if let Some(inner) = observer_inner.upgrade() {
                    inner.apply_commit(previous, effective);
                }
            })?;
        *lock_or_recover(&self.inner.reload_rx) = Some(reload_rx);
        Ok(())
    }

    // Spec: DMN-API-02, CORE-API-02. Core has validated and frozen the effective startup
    // candidate before this callback; no endpoint or transport resource is published in init.
    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        if lock_or_recover(&self.inner.prepared).is_some()
            || self.inner.bound_endpoint().is_some()
        {
            return Err(CoreError::External {
                extension: EXTENSION_NAME.to_string(),
                message: "frontend_daemon is already initialized".to_string(),
            });
        }
        if lock_or_recover(&self.inner.reload_rx).is_none() {
            return Err(CoreError::External {
                extension: EXTENSION_NAME.to_string(),
                message: "frontend_daemon post_init called before init completed".to_string(),
            });
        }
        let bindings = self.inner.config_bindings().ok_or_else(|| CoreError::External {
            extension: EXTENSION_NAME.to_string(),
            message: "frontend_daemon config bindings are not initialized".to_string(),
        })?;
        let graph = bindings
            .verify()
            .map_err(|error| CoreError::Config(error.to_string()))?;
        loop {
            let config = Arc::new(bindings.evaluate(&graph, scope.config())?);
            config
                .validate()
                .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))?;
            let (prepared, endpoint) = transport::PreparedListener::bind(&config.transport)?;
            let target = config.transport.clone();
            let admission_bindings = bindings.clone();
            let graph_ref = &graph;
            let inner = Arc::clone(&self.inner);
            let published = match scope.config_store().admit(move |snapshot| {
                let current = admission_bindings.evaluate(graph_ref, Arc::new(snapshot.clone()))?;
                current
                    .validate()
                    .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))?;
                if current.transport != target {
                    drop(prepared);
                    return Ok(false);
                }
                inner.set_config(Arc::new(current));
                inner.publish_initial_transport(target, endpoint);
                *lock_or_recover(&inner.prepared) = Some(prepared);
                Ok(true)
            }) {
                Ok(Ok(published)) => published,
                Ok(Err(error)) | Err(error) => return Err(error),
            };
            if published {
                break;
            }
        }
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let prepared = self.inner.take_prepared().ok_or_else(|| CoreError::External {
            extension: EXTENSION_NAME.to_string(),
            message: "run called before post_init completed".to_string(),
        })?;
        // Spec: DMN-API-05. Application-level admission begins only here, after `init` returned
        // `Initialized`. Publish the scheduler-stop acknowledgement slot before sampling the latch, so a
        // concurrent `DrainProducers` either observes a scheduler that may still spawn and
        // waits for its stop, or observes a sealed latch and no scheduler at all.
        let stop_tx = self.inner.install_scheduler_stop();
        let scheduler = if self.inner.ingress().is_closed() {
            // No scheduler may start; the dropped sender completes `wait_scheduler_stopped`.
            drop(stop_tx);
            None
        } else {
            let scheduler_inner = Arc::clone(&self.inner);
            let scheduler_scope = scope.fork();
            let publish_scope = scope.clone();
            Some((
                scheduler_scope.clone(),
                tokio::spawn(async move {
                    schedule::run_scheduler(scheduler_inner, scheduler_scope, publish_scope).await;
                    // Ack only after every trigger timer stopped; `DrainProducers` awaits this.
                    let _ = stop_tx.send(());
                }),
            ))
        };
        let result = transport::serve_transport(Arc::clone(&self.inner), prepared, scope).await;
        // The transport loop ends on root cancellation (or stdio EOF); stop the scheduler and
        // wait for its trigger tasks so no submission escapes after `run` returns.
        if let Some((scheduler_scope, scheduler)) = scheduler {
            scheduler_scope.cancel();
            if let Err(error) = scheduler.await {
                tracing::warn!(%error, "frontend_daemon scheduler task failed");
            }
        }
        result
    }

    // Spec: DMN-API-05, CORE-API-09. The daemon owns external ingress (accepts, frame reads,
    // schedule triggers) and admitted request producers, so every phase is explicit and none
    // serializes state. A fatal/forced cancellation never reaches this hook, so no admission or
    // drain is attempted on that path.
    async fn quiesce(&self, _scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        let ingress = self.inner.ingress();
        match phase {
            QuiescePhase::StopIngress => {
                // Spec: DMN-API-05. Durably seal application-level accepts, frame admission,
                // and scheduled-trigger admission by closing the latch and waking every waiter
                // (accept loops, connection readers, scheduler). This phase never waits for
                // admitted work and has no private timeout: an already-admitted handler or
                // schedule publication keeps running until `DrainProducers` joins it. The
                // listener, bound endpoint, and established connections remain untouched until
                // teardown.
                ingress.close();
            }
            QuiescePhase::DrainProducers => {
                // Test-only positive barrier: fired before the first await so a test can
                // deterministically observe that this callback started, then poll its join
                // future once to prove the task remains pending on the admitted work.
                #[cfg(test)]
                self.inner.signal_drain_entered();
                self.inner.wait_scheduler_stopped().await;
                ingress.wait_drained().await;
            }
            QuiescePhase::DrainObservers => {
                // Drain queued lifecycle and status notifications through existing bounded
                // forwarders under the slow-client loss rule. Nothing is fabricated or replayed,
                // no write barrier is awaited, and no connection is closed here.
                rpc::drain_observers(self.inner.connections()).await;
            }
        }
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        // Spec: DMN-API-05. Seal the durable latch so a late accept or frame read cannot
        // restart work, cancel pending activation/retry, close prepared and active listeners,
        // and let each Unix listener owner unlink only its own socket (`DMN-API-01`,
        // `DMN-API-04`, `DMN-ACC-04`).
        self.inner.ingress().close();
        self.inner.request_transport_shutdown();
        drop(lock_or_recover(&self.inner.prepared).take());
        self.inner.wait_active_listeners_released().await;
        self.inner.clear_transport_state();
        Ok(())
    }
}

/// Static factory discovered through `[package.metadata.rcode]` (`DMN-API-01`, `BLD-API-01`).
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(FrontendDaemonExtension::new()))
}

/// `config.validate` gatekeeper for the `[frontend.daemon]` section (`DMN-API-02`).
fn validate_daemon_reload<'a>(
    bindings: config_bindings::DaemonConfigBindings,
    context: Arc<ConfigResolutionContext>,
    _scope: &'a Scope,
    payload: &'a mut ConfigValidationPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let graph = match bindings.verify() {
            Ok(graph) => graph,
            Err(error) => {
                payload.rejection_reason = Some(error.diagnostic(EXTENSION_NAME));
                return Ok(HookOutcome::ShortCircuit);
            }
        };
        let parsed = match read_section(
            payload.candidate.raw_section(FRONTEND_CONFIG_NAMESPACE),
            context.as_ref(),
        ) {
            Ok(config) => config,
            Err(diagnostic) => {
                payload.rejection_reason = Some(diagnostic);
                return Ok(HookOutcome::ShortCircuit);
            }
        };
        let candidate = match bindings.evaluate(&graph, Arc::clone(&payload.candidate)) {
            Ok(candidate) if candidate == parsed => candidate,
            Ok(_) => {
                payload.rejection_reason = Some(config_diagnostic(
                    "",
                    "fact_mismatch",
                    "daemon configuration facts do not match parsed values",
                ));
                return Ok(HookOutcome::ShortCircuit);
            }
            Err(_) => {
                payload.rejection_reason = Some(config_diagnostic(
                    "",
                    "resolve_failed",
                    "daemon configuration values could not be resolved",
                ));
                return Ok(HookOutcome::ShortCircuit);
            }
        };
        match candidate.validate() {
            Ok(()) => Ok(HookOutcome::Continue),
            Err(diagnostic) => {
                payload.rejection_reason = Some(diagnostic);
                Ok(HookOutcome::ShortCircuit)
            }
        }
    })
}

/// Committed and active transport state kept coherent across commits and activation.
struct TransportState {
    target: Option<DaemonTransport>,
    active_target: Option<DaemonTransport>,
    bound: Option<BoundEndpoint>,
    error: Option<String>,
}

/// Shared daemon state. One `Arc` is held by the extension and every serve/schedule task.
pub(crate) struct DaemonInner {
    config: RwLock<Arc<DaemonConfig>>,
    /// Immutable owner context used to resolve raw path/timeout/byte-size fields.
    config_context: RwLock<Arc<ConfigResolutionContext>>,
    config_bindings: Mutex<Option<config_bindings::DaemonConfigBindings>>,
    clock: RwLock<Arc<dyn MonotonicClock>>,
    prepared: Mutex<Option<transport::PreparedListener>>,
    transport_state: Mutex<TransportState>,
    /// Wakes the run-time activation loop when a commit changes the transport target.
    transport_changed: tokio::sync::Notify,
    /// Set by `shutdown` so an active accept loop releases its listener promptly.
    transport_shutdown: std::sync::atomic::AtomicBool,
    transport_shutdown_notify: tokio::sync::Notify,
    /// Number of active accept listeners; zero allows `shutdown` to finish cleanup.
    active_listeners: AtomicUsize,
    listener_released: tokio::sync::Notify,
    reload_rx: Mutex<Option<EventReceiver<ConfigReloadedEvent>>>,
    active_connections: AtomicUsize,
    /// Live per-connection token buckets; dead entries are pruned at each commit boundary
    /// (`DMN-API-04`).
    buckets: Mutex<Vec<Weak<Mutex<TokenBucket>>>>,
    /// Durable graceful-ingress latch and admitted-work counter (`DMN-API-05`).
    ingress: IngressGate,
    /// Live connection routing states, used only by graceful quiescence
    /// (`DrainProducers`/`DrainObservers`); dead entries are pruned on access.
    connections: Mutex<Vec<Weak<rpc::ConnectionState>>>,
    /// Resolves when the `run`-spawned scheduler has stopped all trigger timers.
    scheduler_stopped: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    /// Test-only pre-handler dispatch gate (`DMN-API-05`, `DMN-ACC-11`).
    #[cfg(test)]
    handler_dispatch_gate: Mutex<Option<Arc<TestDispatchGate>>>,
    /// Test-only gate at the admitted scheduled-publication boundary (`DMN-ACC-11`).
    #[cfg(test)]
    schedule_dispatch_gate: Mutex<Option<Arc<TestDispatchGate>>>,
    /// Test-only one-shot signal fired at `DrainProducers` entry (`DMN-ACC-11`).
    #[cfg(test)]
    drain_entered: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
}

impl DaemonInner {
    fn new() -> Self {
        Self {
            config: RwLock::new(Arc::new(DaemonConfig::default())),
            config_context: RwLock::new(Arc::new(ConfigResolutionContext::new(
                process_home_dir(),
            ))),
            config_bindings: Mutex::new(None),
            clock: RwLock::new(Arc::new(SystemClock::new())),
            prepared: Mutex::new(None),
            transport_state: Mutex::new(TransportState {
                target: None,
                active_target: None,
                bound: None,
                error: None,
            }),
            transport_changed: tokio::sync::Notify::new(),
            transport_shutdown: std::sync::atomic::AtomicBool::new(false),
            transport_shutdown_notify: tokio::sync::Notify::new(),
            active_listeners: AtomicUsize::new(0),
            listener_released: tokio::sync::Notify::new(),
            reload_rx: Mutex::new(None),
            active_connections: AtomicUsize::new(0),
            buckets: Mutex::new(Vec::new()),
            ingress: IngressGate::new(),
            connections: Mutex::new(Vec::new()),
            scheduler_stopped: Mutex::new(None),
            #[cfg(test)]
            handler_dispatch_gate: Mutex::new(None),
            #[cfg(test)]
            schedule_dispatch_gate: Mutex::new(None),
            #[cfg(test)]
            drain_entered: Mutex::new(None),
        }
    }

    pub(crate) fn config(&self) -> Arc<DaemonConfig> {
        let config = read_lock_or_recover(&self.config);
        Arc::clone(&config)
    }

    pub(crate) fn config_context(&self) -> Arc<ConfigResolutionContext> {
        let context = read_lock_or_recover(&self.config_context);
        Arc::clone(&context)
    }

    pub(crate) fn set_config_bindings(&self, bindings: config_bindings::DaemonConfigBindings) {
        *lock_or_recover(&self.config_bindings) = Some(bindings);
    }

    pub(crate) fn config_bindings(&self) -> Option<config_bindings::DaemonConfigBindings> {
        lock_or_recover(&self.config_bindings).clone()
    }

    /// Test-only replacement of the injected home used by `ExpandHome` resolution.
    #[cfg(test)]
    pub(crate) fn set_home_dir_for_test(&self, home_dir: Option<PathBuf>) {
        *write_lock_or_recover(&self.config_context) =
            Arc::new(ConfigResolutionContext::new(home_dir));
    }

    pub(crate) fn clock(&self) -> Arc<dyn MonotonicClock> {
        let clock = read_lock_or_recover(&self.clock);
        Arc::clone(&clock)
    }

    pub(crate) fn ingress(&self) -> IngressGate {
        self.ingress.clone()
    }

    /// Installs the test-only pre-handler dispatch gate for this daemon instance.
    #[cfg(test)]
    fn set_handler_dispatch_gate(&self, gate: Arc<TestDispatchGate>) {
        *lock_or_recover(&self.handler_dispatch_gate) = Some(gate);
    }

    /// Clones the installed pre-handler dispatch gate without holding the lock across an
    /// await; each admitted request handler captures it at admission and parks with it before
    /// dispatching.
    #[cfg(test)]
    pub(crate) fn handler_dispatch_gate(&self) -> Option<Arc<TestDispatchGate>> {
        lock_or_recover(&self.handler_dispatch_gate).clone()
    }

    /// Installs the test-only admitted scheduled-publication gate for this daemon instance.
    #[cfg(test)]
    fn set_schedule_dispatch_gate(&self, gate: Arc<TestDispatchGate>) {
        *lock_or_recover(&self.schedule_dispatch_gate) = Some(gate);
    }

    /// Clones the installed scheduled-publication gate without holding the lock across an
    /// await; the scheduler parks with it after admission and before publishing.
    #[cfg(test)]
    pub(crate) fn schedule_dispatch_gate(&self) -> Option<Arc<TestDispatchGate>> {
        lock_or_recover(&self.schedule_dispatch_gate).clone()
    }

    /// Arms the test-only one-shot `DrainProducers` entry signal for this daemon instance.
    #[cfg(test)]
    fn set_drain_entered(&self, signal: Arc<tokio::sync::Semaphore>) {
        *lock_or_recover(&self.drain_entered) = Some(signal);
    }

    /// Fires the armed `DrainProducers` entry signal without holding the lock across an await.
    #[cfg(test)]
    fn signal_drain_entered(&self) {
        let signal = {
            let mut armed = lock_or_recover(&self.drain_entered);
            armed.take()
        };
        if let Some(signal) = signal {
            signal.add_permits(1);
        }
    }

    /// Publishes the scheduler's stop acknowledgement slot before the scheduler task is
    /// spawned; `DrainProducers` consumes it to join trigger-timer teardown (`DMN-API-05`).
    pub(crate) fn install_scheduler_stop(&self) -> tokio::sync::oneshot::Sender<()> {
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        *lock_or_recover(&self.scheduler_stopped) = Some(stop_rx);
        stop_tx
    }

    /// Waits for the scheduler task to finish stopping every trigger timer. Returns promptly
    /// when no scheduler was ever started or it already exited (`DMN-API-05`).
    pub(crate) async fn wait_scheduler_stopped(&self) {
        let stopped = lock_or_recover(&self.scheduler_stopped).take();
        if let Some(stopped) = stopped {
            let _ = stopped.await;
        }
    }

    /// Registers one connection's routing state for the graceful drain phases
    /// (`DMN-API-05`). Registration happens before the first frame is read.
    pub(crate) fn register_connection(&self, state: &Arc<rpc::ConnectionState>) {
        let mut connections = lock_or_recover(&self.connections);
        connections.retain(|registered| registered.strong_count() > 0);
        connections.push(Arc::downgrade(state));
    }

    /// Snapshots every live connection routing state; exited connections are skipped.
    pub(crate) fn connections(&self) -> Vec<Arc<rpc::ConnectionState>> {
        let mut connections = lock_or_recover(&self.connections);
        connections.retain(|registered| registered.strong_count() > 0);
        connections
            .iter()
            .filter_map(|registered| registered.upgrade())
            .collect()
    }

    /// Installs the startup or observer-derived effective configuration cache.
    ///
    /// This is written only during startup initialization and by the synchronous commit
    /// observer; watch/`config.reloaded` consumers never write it (`DMN-API-04`).
    pub(crate) fn set_config(&self, config: Arc<DaemonConfig>) {
        *write_lock_or_recover(&self.config) = config;
    }

    /// Replaces the monotonic clock before clients connect (test-only).
    #[cfg(test)]
    fn set_clock_for_test(&self, clock: Arc<dyn MonotonicClock>) {
        *write_lock_or_recover(&self.clock) = clock;
    }

    /// Registers one connection's bucket; the caller runs inside `ConfigStore::admit` so the
    /// initial full bucket is linearized against commits (`DMN-API-04`).
    pub(crate) fn register_bucket(&self, bucket: &Arc<Mutex<TokenBucket>>) {
        let mut buckets = lock_or_recover(&self.buckets);
        buckets.retain(|registered| registered.strong_count() > 0);
        buckets.push(Arc::downgrade(bucket));
    }

    /// Applies one effective commit to daemon-owned derived state (`DMN-API-04`, `CORE-INV-08`).
    ///
    /// Runs synchronously under the store commit write gate: no admission can observe a torn
    /// pair, and the boundary is sampled once from the injected clock. Parse failures are
    /// impossible for validated commits and merely leave the previous derived state intact.
    fn apply_commit(&self, _previous: &ConfigSnapshot, effective: &ConfigSnapshot) {
        let Some(bindings) = self.config_bindings() else {
            return;
        };
        let previous_config = self.config();
        let Ok(effective_config) = bindings.evaluate_snapshot(Arc::new(effective.clone())) else {
            return;
        };
        let effective_config = Arc::new(effective_config);
        let boundary = self.clock().now();
        self.set_config(Arc::clone(&effective_config));
        self.apply_rate_boundary(&previous_config, &effective_config, boundary);
        if self.commit_transport_target(effective_config.transport.clone()) {
            self.transport_changed.notify_one();
        }
    }

    /// Applies the reload boundary to every live connection bucket, idle ones included.
    fn apply_rate_boundary(
        &self,
        previous: &DaemonConfig,
        effective: &DaemonConfig,
        boundary: StdDuration,
    ) {
        let mut buckets = lock_or_recover(&self.buckets);
        buckets.retain(|registered| {
            let Some(bucket) = registered.upgrade() else {
                return false;
            };
            lock_or_recover(&bucket).apply_boundary(
                boundary,
                previous.max_requests_per_second,
                previous.max_request_burst,
                effective.max_request_burst,
            );
            true
        });
    }

    pub(crate) fn bound_endpoint(&self) -> Option<BoundEndpoint> {
        lock_or_recover(&self.transport_state).bound.clone()
    }

    pub(crate) fn transport_status(&self) -> Option<TransportStatus> {
        let state = lock_or_recover(&self.transport_state);
        let bound = state.bound.clone()?;
        let target = state.target.as_ref()?.clone();
        Some(TransportStatus {
            target,
            bound: Some(bound),
            error: state.error.clone(),
        })
    }

    pub(crate) fn publish_initial_transport(
        &self,
        target: DaemonTransport,
        endpoint: BoundEndpoint,
    ) {
        let mut state = lock_or_recover(&self.transport_state);
        state.target = Some(target.clone());
        state.active_target = Some(target);
        state.bound = Some(endpoint);
        state.error = None;
    }

    /// Records a committed effective target and clears a superseded failure without listener I/O.
    fn commit_transport_target(&self, target: DaemonTransport) -> bool {
        let mut state = lock_or_recover(&self.transport_state);
        if state.target.as_ref() == Some(&target) {
            return false;
        }
        state.target = Some(target);
        state.error = None;
        true
    }

    /// Returns the committed target when runtime activation still needs to bind or retry.
    ///
    /// A target whose concrete endpoint already equals the active bound endpoint is a no-op:
    /// it becomes the active target and any activation error clears without binding.
    pub(crate) fn transport_activation_target(&self) -> Option<DaemonTransport> {
        let mut state = lock_or_recover(&self.transport_state);
        let target = state.target.clone()?;
        if state.active_target.as_ref() == Some(&target) {
            state.error = None;
            return None;
        }
        if target_matches_bound(&target, state.bound.as_ref()) {
            state.active_target = Some(target);
            state.error = None;
            return None;
        }
        Some(target)
    }

    /// Atomically, with respect to `StopIngress`, validates the committed target, swaps the
    /// active accept listener, and publishes the bound endpoint (`DMN-API-04`, `DMN-API-05`).
    ///
    /// Returns the retired listener to drop outside all locks. When `None` is returned,
    /// `new_listener` still holds the prepared listener for the caller to close outside locks.
    pub(crate) fn publish_transport_activation(
        &self,
        attempted: &DaemonTransport,
        endpoint: BoundEndpoint,
        active_listener: &mut transport::Listener,
        new_listener: &mut Option<transport::Listener>,
    ) -> Option<transport::Listener> {
        self.ingress
            .with_open(|| {
                let mut state = lock_or_recover(&self.transport_state);
                if state.target.as_ref() != Some(attempted) {
                    return None;
                }
                let replacement = new_listener.take()?;
                let retired = std::mem::replace(active_listener, replacement);
                state.active_target = Some(attempted.clone());
                state.bound = Some(endpoint);
                state.error = None;
                Some(retired)
            })
            .flatten()
    }

    /// Records a bind failure only for the still-current target while ingress is open.
    ///
    /// Returns `Some(true)` when this is a new or changed failure message, `Some(false)` when
    /// the same failure repeats for an ongoing retry, and `None` when stale.
    pub(crate) fn record_transport_failure(
        &self,
        attempted: &DaemonTransport,
        message: String,
    ) -> Option<bool> {
        self.ingress
            .with_open(|| {
                let mut state = lock_or_recover(&self.transport_state);
                if state.target.as_ref() != Some(attempted) {
                    return None;
                }
                let changed = state.error.as_deref() != Some(message.as_str());
                state.error = Some(message);
                Some(changed)
            })
            .flatten()
    }

    fn clear_transport_state(&self) {
        let mut state = lock_or_recover(&self.transport_state);
        state.target = None;
        state.active_target = None;
        state.bound = None;
        state.error = None;
    }

    pub(crate) async fn wait_transport_change(&self) {
        self.transport_changed.notified().await;
    }

    fn reset_transport_shutdown(&self) {
        self.transport_shutdown.store(false, Ordering::Release);
    }

    pub(crate) fn request_transport_shutdown(&self) {
        if !self.transport_shutdown.swap(true, Ordering::AcqRel) {
            self.transport_shutdown_notify.notify_waiters();
        }
    }

    pub(crate) fn transport_shutdown_requested(&self) -> bool {
        self.transport_shutdown.load(Ordering::Acquire)
    }

    pub(crate) async fn wait_transport_shutdown(&self) {
        loop {
            let notified = self.transport_shutdown_notify.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if self.transport_shutdown_requested() {
                return;
            }
            notified.await;
        }
    }

    pub(crate) fn mark_active_listener(&self) {
        self.active_listeners.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn release_active_listener(&self) {
        if self.active_listeners.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.listener_released.notify_waiters();
        }
    }

    pub(crate) async fn wait_active_listeners_released(&self) {
        loop {
            let notified = self.listener_released.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if self.active_listeners.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }

    pub(crate) fn take_prepared(&self) -> Option<transport::PreparedListener> {
        lock_or_recover(&self.prepared).take()
    }

    pub(crate) fn take_reload_receiver(&self) -> Option<EventReceiver<ConfigReloadedEvent>> {
        lock_or_recover(&self.reload_rx).take()
    }
}

/// Reserves one connection slot against the live `max_connections` limit.
pub(crate) fn try_acquire_connection(inner: &Arc<DaemonInner>) -> Option<ConnectionPermit> {
    let max = inner.config().max_connections.max(1);
    let mut observed = inner.active_connections.load(Ordering::Acquire);
    loop {
        if observed >= max {
            return None;
        }
        match inner.active_connections.compare_exchange_weak(
            observed,
            observed + 1,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => return Some(ConnectionPermit { inner: Arc::clone(inner) }),
            Err(actual) => observed = actual,
        }
    }
}

/// Decrements the live connection count on every teardown path.
pub(crate) struct ConnectionPermit {
    inner: Arc<DaemonInner>,
}

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        self.inner
            .active_connections
            .fetch_sub(1, Ordering::AcqRel);
    }
}

/// Mints a fresh UUIDv4-backed `turn-<uuid>` identifier (`DMN-API-02`, `DMN-API-03`).
pub(crate) fn next_turn_id() -> TurnId {
    TurnId::new(format!("turn-{}", uuid::Uuid::new_v4()))
}

pub(crate) fn lock_or_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn read_lock_or_recover<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn write_lock_or_recover<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|poisoned| poisoned.into_inner())
}
