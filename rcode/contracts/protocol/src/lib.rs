//! Shared, zero-I/O domain protocol for rcode agents (`rcode-protocol`).
//!
//! This crate owns the frozen core domain identifiers, extensible conversation/tool/LLM/session/
//! subagent DTOs, the service/registry contracts consumed by official and user extensions, and the
//! compile-time typed `StateKey<T>` / `EventTopic<T>` / `HookKey<P>` constants that keep every
//! component interoperating without sibling coupling.
//!
//! It deliberately contains no I/O, no runtime, and no orchestration logic (`PROTO-INV-01`,
//! `PROTO-EXC-01..04`): only plain data, pure narrowing helpers, and thin thread-safe registries.
//!
//! Spec: PROTO-API-01..15

mod child_display;
mod artifact;
mod diagnostic;
mod bgtask;
mod catalog;
mod commands;
mod data;
mod domain;
mod context;
mod deferred;
mod events;
mod history;
mod llm;
mod mailbox;
mod metrics;
mod presentation;
mod operation;
mod private_results;
pub mod prompt_cache;
mod provider_registry;
pub mod routing;
pub mod usage;
mod recovery;
mod session;
mod approval;
mod approval_clock;
mod shell_policy;
mod status;
mod tool_presentation;
mod tools;
mod virtual_files;
mod workspace_scope;

pub mod keys;

pub use child_display::*;
pub use artifact::*;
pub use diagnostic::redact_upstream_diagnostic;
pub use bgtask::*;
pub use commands::*;
pub use catalog::*;
pub use data::*;
pub use domain::*;
pub use context::*;
pub use deferred::*;
pub use events::*;
pub use history::*;
pub use llm::*;
pub use mailbox::*;
pub use prompt_cache::*;
pub use provider_registry::*;
pub use routing::*;
pub use usage::*;
pub use metrics::*;
pub use operation::*;
pub use private_results::*;
pub use recovery::*;
pub use session::*;
pub use presentation::*;
pub use approval::*;
pub use approval_clock::*;
pub use shell_policy::*;
pub use status::*;
pub use tool_presentation::*;
pub use tools::*;
pub use virtual_files::*;
pub use workspace_scope::*;
