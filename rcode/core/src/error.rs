//! Structured core error model shared by `rcode-protocol`, extensions, and presets (`CTR-ERR-01`).
use crate::config::ConfigDiagnostic;
/// Canonical result alias for every `rcode-core` API (`CTR-ERR-01`).
pub type CoreResult<T> = Result<T, CoreError>;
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
    #[error("hook '{hook}' execution failed: {source}")]
    HookExecutionFailed {
        hook: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("hook payload type mismatch for '{hook}': expected {expected}")]
    HookTypeMismatch { hook: String, expected: &'static str },
    #[error("event publish failed on topic '{topic}': {reason}")]
    EventPublishFailed { topic: String, reason: String },
    #[error("event topic type mismatch for '{topic}': expected {expected}")]
    EventTypeMismatch { topic: String, expected: &'static str },
    #[error("state key not found: {0}")] StateKeyMissing(String),
    #[error("state type mismatch for key '{key}': expected {expected}")]
    StateTypeMismatch { key: String, expected: &'static str },
    #[error("configuration error: {0}")] Config(String),
    #[error("configuration reload rejected: {reason}")]
    ConfigReloadRejected { reason: ConfigDiagnostic },
    #[error("config store startup is not frozen; hot reload is not ready")]
    ConfigStoreNotReady,
    #[error("config store startup is closed: {operation} is startup-only")]
    ConfigStoreStartupClosed { operation: &'static str },
    #[error("config store is terminal after observer '{observer_id}' panicked while committing configuration version {version}")]
    ConfigObserverPanicked { observer_id: &'static str, version: u64 },
    #[error("checkpoint error: {0}")] Checkpoint(String),
    #[error("resource limit exceeded: {resource} (limit: {limit})")]
    LimitExceeded { resource: String, limit: usize },
    #[error("operation timed out after {timeout_ms}ms: {operation}")]
    Timeout { operation: String, timeout_ms: u64 },
    #[error("operation cancelled")] Cancelled,
    #[error("I/O error: {0}")] Io(#[from] std::io::Error),
    #[error("extension '{extension}' error: {message}")]
    External { extension: String, message: String },
}
