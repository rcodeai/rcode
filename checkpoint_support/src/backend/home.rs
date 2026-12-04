//! Injectable home-directory resolution seam.
//!
//! Spec: CSP-API-02, CSP-API-08

use std::path::PathBuf;

/// Home-directory reader used only to expand a leading `~` in `checkpoint.directory`.
pub trait HomeDir: Send + Sync {
    fn home(&self) -> Option<PathBuf>;
}

/// Production home reader: `HOME` on Unix and `USERPROFILE` on Windows, nothing else.
#[derive(Debug, Default, Clone, Copy)]
pub struct ProcessHomeDir;

impl HomeDir for ProcessHomeDir {
    fn home(&self) -> Option<PathBuf> {
        #[cfg(unix)]
        {
            std::env::var_os("HOME").map(PathBuf::from)
        }
        #[cfg(windows)]
        {
            std::env::var_os("USERPROFILE").map(PathBuf::from)
        }
        #[cfg(not(any(unix, windows)))]
        {
            None
        }
    }
}
