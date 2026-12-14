//! Injectable home-directory lookup for the JSONL default layout (`STR-API-02`).
//!
//! `HOME` (Unix) / `USERPROFILE` (Windows) is resolved through a [`HomeReader`] closure so
//! tests inject a temporary directory and never observe or touch the real user home
//! (`STR-ACC-04`, `CTR-INV-07`). This module only reads the environment; it never mutates it.

use rcode_core::{ConfigResolutionContext, CoreError, CoreResult};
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

/// Resolves the home directory used by the JSONL default data directory.
pub(crate) fn resolve(context: &ConfigResolutionContext) -> CoreResult<PathBuf> {
    context
        .home_dir()
        .map(|home| home.to_path_buf())
        .filter(|home| !home.as_os_str().is_empty())
        .ok_or_else(|| {
            CoreError::Config(
                "session_store JSONL default data directory requires HOME (Unix) or \
                 USERPROFILE (Windows) to be set"
                    .to_string(),
            )
        })
}
