//! Injectable home lookup for the JSONL default layout (`STR-API-02`).
//!
//! `HOME` (Unix) / `USERPROFILE` (Windows) is resolved through a [`HomeReader`] closure so
//! tests inject a temporary directory and never observe or touch the real user home
//! (`STR-ACC-04`, `CTR-INV-07`). This module only reads that input; it never mutates it and
//! performs no filesystem I/O.

use rcode_core::{CoreError, CoreResult};
use rcode_protocol::DataRoot;
use std::path::{Path, PathBuf};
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

/// Resolves the default JSONL `DataRoot` when no root service is registered.
///
/// Delegates to the pure shared selector `DataRoot::resolve(None, None, None, home)` so only
/// the injected home fact is used (`PROTO-API-15`); the process environment is not sampled.
/// An absent root keeps the existing missing-home `CoreError::Config` behavior and never falls
/// back to the current directory.
pub(crate) fn resolve_default_data_root(home: Option<&Path>) -> CoreResult<PathBuf> {
    let home = home.filter(|path| !path.as_os_str().is_empty());
    match DataRoot::resolve(None, None, None, home)? {
        Some(root) => Ok(root.path().to_path_buf()),
        None => Err(CoreError::Config(
            "session_store JSONL default data directory requires HOME (Unix) or \
             USERPROFILE (Windows) to be set"
                .to_string(),
        )),
    }
}
