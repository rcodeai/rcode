//! Injectable home lookup for explicit JSONL paths (`STR-API-02`).
//!
//! `HOME` (Unix) / `USERPROFILE` (Windows) is resolved through a [`HomeReader`] closure so
//! tests inject a temporary directory and never observe or touch the real user home
//! (`STR-ACC-04`, `CTR-INV-07`). This module only reads that input; it never mutates it and
//! performs no filesystem I/O.

use std::path::PathBuf;
use std::sync::Arc;

/// Injectable, side-effect-free home-directory reader.
pub(crate) type HomeReader = Arc<dyn Fn() -> Option<PathBuf> + Send + Sync>;

/// Reads `HOME` on Unix and `USERPROFILE` on Windows (`STR-API-02`).
pub(crate) fn system_home() -> Option<PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";
    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

