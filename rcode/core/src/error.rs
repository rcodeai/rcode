//! Structured core error model shared by `rcode-protocol`, extensions, and presets (`CTR-ERR-01`).
use crate::config::ConfigDiagnostic;
use std::fmt;
/// Canonical result alias for every `rcode-core` API (`CTR-ERR-01`).
pub type CoreResult<T> = Result<T, CoreError>;
impl CoreError {
    /// Full diagnostic rendering with framework wrappers for structured logs (`CTR-ERR-01`).
    pub fn diagnostic(&self) -> impl fmt::Display + '_ { Diagnostic(self) }
}
struct Diagnostic<'a>(&'a CoreError);
impl fmt::Display for Diagnostic<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            CoreError::HookExecutionFailed { hook, source } => {
                write!(f, "hook '{hook}' execution failed: ")?;
                fmt_source(f, source.as_ref())
            }
            CoreError::EventPublishFailed { topic, reason } => {
                write!(f, "event publish failed on topic '{topic}': {reason}")
            }
            CoreError::Config(message) => write!(f, "configuration error: {message}"),
            CoreError::ConfigReloadRejected { reason } => {
                write!(f, "configuration reload rejected: {reason}")
            }
            CoreError::Checkpoint(message) => write!(f, "checkpoint error: {message}"),
            CoreError::Io(error) => {
                write!(f, "I/O error: ")?;
                fmt_io_error(f, error)
            }
            CoreError::External { extension, message } => {
                write!(f, "extension '{extension}' error: {message}")
            }
            other => fmt::Display::fmt(other, f),
        }
    }
}
fn fmt_source(f: &mut fmt::Formatter<'_>, source: &(dyn std::error::Error + 'static)) -> fmt::Result {
    if let Some(error) = source.downcast_ref::<CoreError>() {
        return write!(f, "{}", error.diagnostic());
    }
    if let Some(error) = source.downcast_ref::<std::io::Error>() {
        return fmt_io_error(f, error);
    }
    write!(f, "{source}")
}
fn fmt_io_error(f: &mut fmt::Formatter<'_>, error: &std::io::Error) -> fmt::Result {
    match error.get_ref().and_then(|inner| inner.downcast_ref::<CoreError>()) {
        Some(inner) => write!(f, "{}", inner.diagnostic()),
        None => write!(f, "{error}"),
    }
}
#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error("extension not found: {0}")] ExtensionNotFound(String),
    #[error("duplicate extension name: {0}")] DuplicateExtension(String),
    #[error("extension dependency cycle detected: {0:?}")] DependencyCycle(Vec<String>),
    #[error("extension '{extension}' requires missing dependency '{dependency}'")]
    MissingDependency { extension: String, dependency: String },
    #[error("invalid engine lifecycle state: expected {expected}, actual {actual}")]
    InvalidLifecycleState { expected: &'static str, actual: &'static str },
    #[error("service already registered: {0}")] DuplicateService(&'static str),
    #[error("required service not registered: {0}")] ServiceMissing(&'static str),
    #[error("{source}")]
    HookExecutionFailed {
        hook: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("hook payload type mismatch for '{hook}': expected {expected}")]
    HookTypeMismatch { hook: String, expected: &'static str },
    #[error("{reason}")]
    EventPublishFailed { topic: String, reason: String },
    #[error("event topic type mismatch for '{topic}': expected {expected}")]
    EventTypeMismatch { topic: String, expected: &'static str },
    #[error("state key not found: {0}")] StateKeyMissing(String),
    #[error("state type mismatch for key '{key}': expected {expected}")]
    StateTypeMismatch { key: String, expected: &'static str },
    #[error("{0}")] Config(String),
    #[error("{reason}")]
    ConfigReloadRejected { reason: ConfigDiagnostic },
    #[error("config store startup is not frozen; hot reload is not ready")]
    ConfigStoreNotReady,
    #[error("config store startup is closed: {operation} is startup-only")]
    ConfigStoreStartupClosed { operation: &'static str },
    #[error("config store is terminal after observer '{observer_id}' panicked while committing configuration version {version}")]
    ConfigObserverPanicked { observer_id: &'static str, version: u64 },
    #[error("{0}")] Checkpoint(String),
    #[error("resource limit exceeded: {resource} (limit: {limit})")]
    LimitExceeded { resource: String, limit: usize },
    #[error("operation timed out after {timeout_ms}ms: {operation}")]
    Timeout { operation: String, timeout_ms: u64 },
    #[error("operation cancelled")] Cancelled,
    #[error("{0}")] Io(#[from] std::io::Error),
    #[error("{message}")]
    External { extension: String, message: String },
}
