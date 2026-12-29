//! Injectable home-directory lookup for default data-store roots (`DST-API-02`).
//!
//! `HOME` (Unix) / `USERPROFILE` (Windows) is resolved through a [`HomeReader`] closure so
//! tests inject a temporary directory and never observe or touch the real user home
//! (`CTR-INV-07`, `CTR-INV-09`). Only the environment is read; it is never mutated.

use rcode_core::ConfigResolutionContext;
use std::path::PathBuf;
use std::sync::Arc;

/// Injectable, side-effect-free home-directory reader.
pub(crate) type HomeReader = Arc<dyn Fn() -> Option<PathBuf> + Send + Sync>;

/// Reads `HOME` on Unix and `USERPROFILE` on Windows (`DST-API-02`).
pub(crate) fn system_home() -> Option<PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";
    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// Captures one immutable resolution context from the injected home seam.
pub(crate) fn capture_context(home: &HomeReader) -> Arc<ConfigResolutionContext> {
    Arc::new(ConfigResolutionContext::new(home()))
}
