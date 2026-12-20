//! Pure, composition-bound configuration declarations and safe presentation contracts.
//!
//! Owner-specific parsing, defaults, validation, and activation remain with their owners;
//! this crate verifies explicit typed edges and evaluates them against supplied snapshots.
//! Spec: CQC-API-01..04

#[cfg(feature = "editor")]
mod editor;
mod graph;
mod inventory;
mod lower;
mod overrides;
mod presentation;

#[cfg(feature = "editor")]
pub use editor::*;
pub use graph::*;
pub use inventory::*;
pub use lower::*;
pub use overrides::*;
pub use presentation::*;
