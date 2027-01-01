//! Host-owned physical `DataRoot` lifetime exclusive ownership (`DST-API-05`, `PROTO-API-15`).
//!
//! Only composition hosts acquire this guard before `Engine::init` and drop it after
//! shutdown, surviving root I/O and runtime worker termination. DataStore itself and
//! namespace/session operations never acquire it (`DST-EXC-03`).

use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::DataRoot;
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const LOCK_FILE_NAME: &str = ".rcode-data-root.lock";

/// Non-`Clone` RAII guard over `<canonical_root>/.rcode-data-root.lock`.
///
/// Holds the open OS file lock for its lifetime; dropping it closes the handle and
/// releases exclusion without deleting, unlinking, truncating or replacing the lock file.
/// Never registered in `Services`.
pub struct DataRootOwnership {
    _file: File,
}

impl DataRootOwnership {
    /// Validates/creates the real canonical root directory and takes one non-blocking
    /// `File::try_lock` on its stable root lock file (`DST-API-05`).
    ///
    /// Contention, symlink/non-regular targets, unsafe replacement or lock failure all
    /// fail closed with the same value-free error before touching config/store data.
    pub fn acquire(root: &DataRoot) -> CoreResult<Self> {
        let canonical_root = ensure_canonical_root(root.path())
            .map_err(|_| ownership_unavailable())?;
        let lock_path = canonical_root.join(LOCK_FILE_NAME);
        let file = open_stable_lock_file(&lock_path, &canonical_root)
            .map_err(|_| ownership_unavailable())?;
        file.try_lock().map_err(|_| ownership_unavailable())?;
        Ok(Self { _file: file })
    }
}

/// Purely resolves the `DataRoot` selector before any I/O, acquires lifetime ownership,
/// and registers `Arc<DataRoot>` on `scope` only when none is already registered (`DST-API-05`).
pub fn bootstrap_data_root(
    scope: &Scope,
    argument: Option<&Path>,
    environment: Option<&Path>,
    home: Option<&Path>,
) -> CoreResult<Option<DataRootOwnership>> {
    let existing = scope.service::<DataRoot>();
    let resolved = DataRoot::resolve(argument, environment, existing.as_deref(), home)?;
    if let (Some(existing), Some(resolved)) = (existing.as_deref(), resolved.as_ref()) {
        if existing.path() != resolved.path() {
            return Err(CoreError::Config(
                "resolved data root conflicts with registered DataRoot".to_string(),
            ));
        }
    }
    let Some(resolved) = resolved else {
        return Ok(None);
    };
    let guard = DataRootOwnership::acquire(&resolved)?;
    if scope.service::<DataRoot>().is_none() {
        scope.register_service::<DataRoot>(Arc::new(resolved))?;
    }
    Ok(Some(guard))
}

fn ownership_unavailable() -> CoreError {
    CoreError::External {
        extension: "data_store".to_string(),
        message: "data root ownership is unavailable".to_string(),
    }
}

fn is_link_like(metadata: &fs::Metadata) -> bool {
    if metadata.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return true;
        }
    }
    false
}

fn inspect_real_root(path: &Path) -> Result<(), ()> {
    let metadata = fs::symlink_metadata(path).map_err(|_| ())?;
    if is_link_like(&metadata) || !metadata.is_dir() {
        return Err(());
    }
    Ok(())
}

/// Mirrors activation root containment rules (`DST-API-02`, `DST-API-05`) without
/// creating any `shared`/`local` layout or touching config files.
fn ensure_canonical_root(path: &Path) -> Result<PathBuf, ()> {
    if !path.is_absolute() {
        return Err(());
    }
    match fs::symlink_metadata(path) {
        Ok(_) => inspect_real_root(path)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir_all(path).map_err(|_| ())?;
            inspect_real_root(path)?;
        }
        Err(_) => return Err(()),
    }
    let canonical = fs::canonicalize(path).map_err(|_| ())?;
    if !canonical.is_absolute() {
        return Err(());
    }
    inspect_real_root(&canonical)?;
    Ok(canonical)
}

fn open_stable_lock_file(lock_path: &Path, canonical_root: &Path) -> Result<File, ()> {
    match fs::symlink_metadata(lock_path) {
        Ok(metadata) => {
            if is_link_like(&metadata) || !metadata.is_file() {
                return Err(());
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(()),
    }
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock_path)
        .map_err(|_| ())?;
    if !file.metadata().map_err(|_| ())?.is_file() {
        return Err(());
    }
    let path_metadata = fs::symlink_metadata(lock_path).map_err(|_| ())?;
    if is_link_like(&path_metadata) || !path_metadata.is_file() {
        return Err(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let opened = file.metadata().map_err(|_| ())?;
        if opened.dev() != path_metadata.dev() || opened.ino() != path_metadata.ino() {
            return Err(());
        }
    }
    let resolved = fs::canonicalize(lock_path).map_err(|_| ())?;
    if resolved.parent() != Some(canonical_root)
        || resolved.file_name() != lock_path.file_name()
    {
        return Err(());
    }
    Ok(file)
}
