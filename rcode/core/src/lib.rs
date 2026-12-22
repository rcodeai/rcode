//! `rcode-core`: minimal, pure-async, domain-free microkernel for extensible agents.
//! It owns the [`Scope`] tree (typed services, scoped state, hierarchical cancellation), the
//! typed [`HookRegistry`], the dual-semantic [`EventBus`], the atomic [`ConfigStore`], and the
//! two-phase [`Engine`] lifecycle. It performs no I/O and knows no domain concepts.
//! Spec: CORE-API-01..08, CORE-EXC-01..06, ARCH-INV-01, CTR-INV-01..04
#![forbid(unsafe_code)]
mod checkpoint;
mod config;
mod config_value;
mod engine;
mod error;
mod events;
mod hooks;
mod keys;
mod scope;
mod sources;
mod util;
pub use checkpoint::{
    CheckpointBackend, CheckpointData, CheckpointParticipant, CheckpointParticipation,
    CheckpointStaging, InMemoryCheckpointBackend, ParticipantSnapshot, PreparedRestore,
    QuiescePhase, CHECKPOINT_FORMAT_VERSION, ROOT_PARTICIPANT_ID,
};
pub use config::{
    ConfigComparator, ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigValue, ConfigReloadFailedEvent, ConfigReloadOutcome,
    ConfigReloadStatus, ConfigReloadedEvent, ConfigReloader, ConfigRestartRequiredEvent,
    ConfigSnapshot, ConfigSourceAuthority, ConfigStore, ConfigValidationPayload,
    InterruptSignalPayload,
    HOOK_CONFIG_VALIDATE, HOOK_SIGNAL_INTERRUPT, TOPIC_CONFIG_RELOAD_FAILED, TOPIC_CONFIG_RELOADED,
    TOPIC_CONFIG_RESTART_REQUIRED,
};
pub use config_value::{
    ByteSizeResolver, ConfigResolutionContext, ConfigResolver, ConfigResolverFn, ConfigValueError,
    ConfigValueErrorKind, DurationResolver, DurationUnit, PathExpansion, PathResolver,
};
pub use engine::{Engine, EngineBuilder, Extension, ExtensionRegistry};
pub use error::{CoreError, CoreResult};
pub use events::{EventBus, EventReceiver, ScopeFilter};
pub use hooks::HookRegistry;
pub use keys::{
    BoxFuture, DeliveryMode, EventEnvelope, EventOwner, EventTopic, HookErrorPolicy, HookKey,
    HookOutcome, StateKey,
};
pub use scope::{Scope, ScopeId};
pub use sources::{PreparedSources, SourceContext, SourceInputs, SourcePass};
