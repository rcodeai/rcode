//! Race-safe checked disk primitives for terminal forwarded disk endpoints.
//!
//! All containment requirements (every route `within` root plus every disk workspace/ancestry
//! ceiling) are enforced through opened platform handles at the actual regular-file open or
//! through verified parent directory handles for mutations. Symlinks, non-regular entries,
//! identity races, and unavailable platform handle enforcement fail closed.
//!
//! Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, PROTO-ACC-25, TOOL-ACC-17

use rcode_core::{CoreError, CoreResult};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

#[cfg(unix)]
#[path = "checked_io/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "checked_io/windows.rs"]
mod platform;

/// Pinned canonical containment roots with their opened platform directory handles.
///
/// Every root is required simultaneously. Construction fails closed when a root is relative,
/// missing, a symlink, not a directory, or cannot be opened through platform handle APIs.
#[derive(Clone, Debug)]
pub(crate) struct CheckedRoots {
    inner: Arc<platform::Roots>,
}

/// Stable filesystem identity of a checked regular file or directory.
///
/// Used for race-safe preimage verification and as the encoded preimage identity for credit
/// settlement. Opaque outside this module.
#[cfg(unix)]
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct FileIdentity {
    pub(super) device: u64,
    pub(super) inode: u64,
}

/// Stable filesystem identity of a checked regular file or directory.
///
/// Used for race-safe preimage verification and as the encoded preimage identity for credit
/// settlement. Opaque outside this module.
#[cfg(windows)]
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct FileIdentity {
    pub(super) volume: u32,
    pub(super) index: u64,
}

impl FileIdentity {
    /// Stable platform-tagged token for ordered credit chain identity.
    ///
    /// Spec: TOOL-API-06, PROTO-INV-05, TOOL-ACC-17
    pub(crate) fn encode(&self) -> String {
        #[cfg(unix)]
        {
            format!("unix:{}:{}", self.device, self.inode)
        }
        #[cfg(windows)]
        {
            format!("windows:{}:{}", self.volume, self.index)
        }
    }
}

/// Canonical checked target path and its observed regular-file identity.
///
/// `path` is internal destination identity and MUST never appear in ordinary model-visible
/// errors, results, titles, or feedback for forwarded endpoints.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct CheckedTarget {
    pub(crate) path: PathBuf,
    pub(crate) identity: FileIdentity,
}

/// Complete checked regular-file read with its target identity.
#[derive(Clone, Debug)]
pub(crate) struct CheckedRead {
    pub(crate) target: CheckedTarget,
    pub(crate) bytes: Vec<u8>,
}

/// Bounded checked regular-file read with opened-handle identity.
#[derive(Clone, Debug)]
pub(crate) struct BoundedRead {
    pub(crate) target: CheckedTarget,
    pub(crate) bytes: Vec<u8>,
    /// True when the opened file had more than `max_bytes`; `bytes` is capped at `max_bytes`.
    pub(crate) exceeded: bool,
}

/// Preimage condition verified under the checked parent directory handle before a mutation.
#[derive(Clone, Debug)]
pub(crate) enum PreimageExpectation {
    /// No prior-entry condition: a missing target or an existing regular file is accepted.
    Any,
    /// The target entry must be absent.
    Missing,
    /// The target entry must exist as a regular file with this identity and exact bytes.
    Matches { identity: FileIdentity, bytes: Vec<u8> },
}

impl CheckedRoots {
    /// Validates and pins every required containment root.
    ///
    /// `within` is the route's optional `Disk.within` list (`Some(empty)` is rejected);
    /// `ceilings` are the canonical disk `workspace_root` and `ancestor_roots` boundaries.
    /// Every combined root must be absolute, existing, a directory, and non-symlink.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05
    pub(crate) fn new(within: Option<&[PathBuf]>, ceilings: &[PathBuf]) -> CoreResult<Self> {
        Ok(Self { inner: Arc::new(platform::Roots::new(within, ceilings)?) })
    }

    /// Captures the opened regular-file handle identity through every pinned root handle.
    ///
    /// Returns `None` only when the target is missing under every root; a symlink, non-regular
    /// file, identity race, or root failure fails closed.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05
    pub(crate) fn identity(&self, target: &Path) -> CoreResult<Option<FileIdentity>> {
        Ok(self.inner.identity(target)?.map(|target| target.identity))
    }

    /// Cancellable bounded read from a checked regular-file handle.
    ///
    /// Opens through platform checked handles (Unix nonblocking), rejects non-regular entries
    /// before reading, reads at most `max_bytes + 1` bytes in finite chunks off the async poll,
    /// compares the actually opened identity against `expected` (`None` accepts any present
    /// opened identity; `Some` requires that exact identity), and returns at most `max_bytes`
    /// bytes plus `exceeded` when more bytes remain. Dropping or timing out the future stops
    /// the blocking reader at the next finite chunk.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, TOOL-ACC-17
    pub(crate) async fn read_bounded(
        &self,
        target: &Path,
        max_bytes: usize,
        expected: Option<&FileIdentity>,
    ) -> CoreResult<BoundedRead> {
        let roots = self.clone();
        let target = target.to_path_buf();
        let expected = expected.cloned();
        let stop = Arc::new(AtomicBool::new(false));
        let guard = CancelOnDrop(Arc::clone(&stop));
        let result = tokio::task::spawn_blocking(move || {
            let check = move || stop.load(Ordering::SeqCst);
            roots
                .inner
                .read_bounded_sync(&target, max_bytes, expected.as_ref(), &check)
        })
        .await;
        drop(guard);
        match result {
            Ok(result) => result,
            Err(join_error) => Err(error(
                "read file",
                format!("bounded read task failed: {join_error}"),
            )),
        }
    }

    /// Reads the complete checked regular file off the async poll in finite chunks, checking
    /// `cancelled()` before open and before each chunk and setting an internal stop if the
    /// caller future is dropped or times out.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, TOOL-ACC-17
    pub(crate) async fn read_full_cancellable<F>(
        &self,
        target: &Path,
        expected: Option<&FileIdentity>,
        cancelled: F,
    ) -> CoreResult<CheckedRead>
    where
        F: Fn() -> bool + Send + 'static,
    {
        let roots = self.clone();
        let target = target.to_path_buf();
        let expected = expected.cloned();
        let stop = Arc::new(AtomicBool::new(false));
        let guard = CancelOnDrop(Arc::clone(&stop));
        let task_stop = Arc::clone(&stop);
        let result = tokio::task::spawn_blocking(move || {
            let check = move || {
                task_stop.load(Ordering::SeqCst) || cancelled()
            };
            roots.inner.read_full_sync(&target, expected.as_ref(), &check)
        })
        .await;
        drop(guard);
        match result {
            Ok(result) => result,
            Err(join_error) => Err(error(
                "read file",
                format!("full read task failed: {join_error}"),
            )),
        }
    }

    /// Verifies the preimage condition, writes a unique same-directory temporary file through
    /// the verified parent directory handle, renames it relative to that handle, and reopens
    /// and verifies the resulting regular target under every required root.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05
    pub(crate) fn write(
        &self,
        target: &Path,
        contents: &[u8],
        create_parents: bool,
        expectation: PreimageExpectation,
    ) -> CoreResult<CheckedTarget> {
        self.inner.write(target, contents, create_parents, expectation)
    }

    /// Verifies the preimage condition and unlinks the verified regular entry relative to the
    /// checked parent directory handle.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05
    pub(crate) fn delete(
        &self,
        target: &Path,
        expectation: PreimageExpectation,
    ) -> CoreResult<()> {
        self.inner.delete(target, expectation)
    }
}

/// Path-free checked-IO error for caller-side mapping to the original requested display path.
///
/// Callers MUST NOT expose checked target paths or containment roots to the model.
///
/// Spec: TOOL-API-06, PROTO-INV-05
pub(crate) fn error(operation: &str, source: impl std::fmt::Display) -> CoreError {
    crate::policy::tool_error(format!("checked disk {operation} failed: {source}"))
}

struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn io_failure(operation: &str, source: std::io::Error) -> CoreError {
    CoreError::Io(std::io::Error::new(
        source.kind(),
        format!("checked disk {operation} failed: {source}"),
    ))
}

fn conflict(operation: &str, detail: impl std::fmt::Display) -> CoreError {
    crate::policy::tool_error(format!(
        "file path identity is unstable: checked disk {operation} {detail}"
    ))
}

fn requested_roots(
    within: Option<&[PathBuf]>,
    ceilings: &[PathBuf],
) -> CoreResult<Vec<PathBuf>> {
    let mut roots = Vec::new();
    if let Some(within) = within {
        if within.is_empty() {
            return Err(error("validate roots", "within list is empty"));
        }
        roots.extend(within.iter().cloned());
    }
    roots.extend(ceilings.iter().cloned());
    if roots.is_empty() {
        return Err(error("validate roots", "no containment root was supplied"));
    }
    if roots.iter().any(|root| !root.is_absolute()) {
        return Err(error("validate roots", "containment root is not absolute"));
    }
    Ok(roots)
}
