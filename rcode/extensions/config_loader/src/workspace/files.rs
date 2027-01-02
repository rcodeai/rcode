//! Safe project source paths, logical file watches, source parsing/signatures, and atomic
//! project save publication (`CFG-API-09`, `CFG-API-13`, `CFG-ACC-46`).
//!
//! Project saves never delete user files: failure before atomic rename only removes the
//! loader-owned unpublished same-directory temporary file (and only when its inode still
//! matches the open handle), and a completed rename handoff is never rolled back.

use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher};
use rcode_config_contract::{EditorError, ProjectFile};
use rcode_core::ConfigDocument;
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::SystemTime;
use tokio::sync::mpsc::UnboundedSender;

#[cfg(windows)]
use std::fs::OpenOptions;

const DOT_RCODE_DIR: &str = ".rcode";
const SHARED_FILE_NAME: &str = "config.toml";
const LOCAL_FILE_NAME: &str = "config.local.toml";

static NEXT_TEMP_FILE_ID: AtomicU64 = AtomicU64::new(0);

/// Value-free failures for workspace source paths, reads, and signatures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProjectFileError {
    Unavailable,
    UnsafeTarget,
    InvalidToml,
    Conflict,
    Io,
}

impl fmt::Display for ProjectFileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::Unavailable => "The project configuration source is unavailable.",
            Self::UnsafeTarget => "The project configuration target path is unsafe.",
            Self::InvalidToml => "The project configuration document is invalid TOML.",
            Self::Conflict => "The project configuration file changed during observation.",
            Self::Io => "The project configuration file could not be read or saved.",
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for ProjectFileError {}

fn map_io_error(error: std::io::Error) -> ProjectFileError {
    if error.kind() == std::io::ErrorKind::NotFound {
        ProjectFileError::Unavailable
    } else {
        ProjectFileError::Io
    }
}

#[cfg(unix)]
fn map_errno(error: rustix::io::Errno) -> ProjectFileError {
    map_io_error(std::io::Error::from(error))
}

#[cfg(unix)]
fn is_errno_kind(error: rustix::io::Errno, kind: std::io::ErrorKind) -> bool {
    std::io::Error::from(error).kind() == kind
}

fn save_failure() -> EditorError {
    EditorError::SaveFailed
}

fn save_error_from_project(error: ProjectFileError) -> EditorError {
    match error {
        ProjectFileError::Conflict => EditorError::Conflict,
        ProjectFileError::Unavailable
        | ProjectFileError::UnsafeTarget
        | ProjectFileError::InvalidToml
        | ProjectFileError::Io => save_failure(),
    }
}

fn file_leaf_name(file: ProjectFile) -> &'static str {
    match file {
        ProjectFile::Shared => SHARED_FILE_NAME,
        ProjectFile::Local => LOCAL_FILE_NAME,
    }
}

/// Exact `<canonical_cwd>/.rcode/config.toml` (Shared) or `config.local.toml` (Local).
pub(crate) fn project_file_path(canonical_cwd: &Path, file: ProjectFile) -> PathBuf {
    canonical_cwd
        .join(DOT_RCODE_DIR)
        .join(file_leaf_name(file))
}

/// Canonicalizes and validates an existing workspace directory for exact projection keys.
pub(crate) fn validate_canonical_workspace(cwd: &Path) -> Result<PathBuf, ProjectFileError> {
    let resolved = fs::canonicalize(cwd).map_err(map_io_error)?;
    let metadata = fs::metadata(&resolved).map_err(map_io_error)?;
    if !metadata.is_dir() {
        return Err(ProjectFileError::UnsafeTarget);
    }
    Ok(resolved)
}

fn requested_parent(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn is_dot_rcode_parent(path: &Path) -> bool {
    path.parent()
        .and_then(Path::file_name)
        .is_some_and(|name| name == OsStr::new(DOT_RCODE_DIR))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct DirectoryIdentity {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(windows)]
    volume_serial: u64,
    #[cfg(windows)]
    file_index: u64,
}

/// Stable file metadata that is unaffected by a directory rename of the same inode.
#[derive(Clone, Debug, PartialEq, Eq)]
struct FileMetadata {
    regular: bool,
    len: u64,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(unix)]
    owner: u32,
    #[cfg(unix)]
    group: u32,
    #[cfg(unix)]
    mode: u32,
    #[cfg(windows)]
    volume_serial: u64,
    #[cfg(windows)]
    file_index: u64,
}

#[cfg(unix)]
type UnixWriteStamp = (i128, i128, i128, i128, i128);

#[cfg(unix)]
fn unix_write_stamp(stat: &rustix::fs::Stat) -> UnixWriteStamp {
    (
        stat.st_size as i128,
        stat.st_mtime as i128,
        stat.st_mtime_nsec as i128,
        stat.st_ctime as i128,
        stat.st_ctime_nsec as i128,
    )
}

/// Cheap filesystem signature for watcher transition detection and baseline tracking.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ProjectFileSignature {
    pub(crate) present: bool,
    pub(crate) is_regular: bool,
    pub(crate) len: u64,
    pub(crate) modified: Option<SystemTime>,
}

fn signature_from_path(path: &Path) -> ProjectFileSignature {
    match fs::symlink_metadata(path) {
        Ok(metadata) => ProjectFileSignature {
            present: true,
            is_regular: metadata.file_type().is_file(),
            len: metadata.len(),
            modified: metadata.modified().ok(),
        },
        Err(_) => ProjectFileSignature {
            present: false,
            is_regular: false,
            len: 0,
            modified: None,
        },
    }
}

/// Full observed byte + identity/metadata + parent-identity binding of one project target.
///
/// Equality covers regular bytes, stable file metadata/inode identity, and parent directory
/// identity; two observations of a missing target are equal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProjectFileObservation {
    metadata: Option<FileMetadata>,
    parent_identity: Option<DirectoryIdentity>,
    regular_bytes: Option<Vec<u8>>,
}

impl ProjectFileObservation {
    pub(crate) fn is_missing(&self) -> bool {
        self.metadata.is_none()
    }

    pub(crate) fn regular_bytes(&self) -> Option<&[u8]> {
        self.regular_bytes.as_deref()
    }

    pub(crate) fn contents(&self) -> Option<&str> {
        self.regular_bytes()
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
    }

    fn missing(parent_identity: Option<DirectoryIdentity>) -> Self {
        Self {
            metadata: None,
            parent_identity,
            regular_bytes: None,
        }
    }
}

/// Raw project source layer read result (`CFG-API-13`).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ProjectSourceRead {
    pub(crate) document: ConfigDocument,
    pub(crate) present: bool,
    pub(crate) bytes: Vec<u8>,
    pub(crate) signature: ProjectFileSignature,
    pub(crate) observation: ProjectFileObservation,
}

impl ProjectSourceRead {
    #[cfg(test)]
    pub(crate) fn file_signature(&self) -> &ProjectFileSignature {
        &self.signature
    }
}

/// Observes one project target file without following symlinks or requiring `.rcode` to exist.
///
/// An absent `.rcode` directory or absent leaf returns an `Ok` missing observation. A
/// symlink or non-regular leaf, or a symlink/non-directory `.rcode` parent, fails with
/// `EditorError::SaveFailed`.
pub(crate) fn observe_project_file(
    path: &Path,
) -> Result<ProjectFileObservation, EditorError> {
    observe_project_file_inner(path).map_err(save_error_from_project)
}

fn check_target_shape(path: &Path) -> Result<&Path, ProjectFileError> {
    if path.file_name().is_none() || !is_dot_rcode_parent(path) {
        return Err(ProjectFileError::UnsafeTarget);
    }
    Ok(requested_parent(path))
}

/// Reads and TOML-parses one project source layer without executing `!command` strings.
///
/// `Ok` with `present == false` means deletion/absence (an empty `document` and empty
/// `bytes`); unreadable, unsafe, or malformed sources return `Err` so callers can apply
/// their last-good policy.
pub(crate) fn read_project_source(
    path: &Path,
    file: ProjectFile,
) -> Result<ProjectSourceRead, ProjectFileError> {
    if path.file_name() != Some(OsStr::new(file_leaf_name(file))) {
        return Err(ProjectFileError::UnsafeTarget);
    }
    check_target_shape(path)?;
    let observation = observe_project_file_inner(path)?;
    let present = !observation.is_missing();
    let signature = ProjectFileSignature {
        present,
        is_regular: observation.metadata.as_ref().is_some_and(|meta| meta.regular),
        len: observation.metadata.as_ref().map_or(0, |meta| meta.len),
        modified: signature_from_path(path).modified,
    };
    match observation.regular_bytes() {
        None => Ok(ProjectSourceRead {
            document: ConfigDocument::new(),
            present: false,
            bytes: Vec::new(),
            signature,
            observation,
        }),
        Some(bytes) => {
            let text = std::str::from_utf8(bytes).map_err(|_| ProjectFileError::InvalidToml)?;
            let document = crate::merge::parse_toml_document(text)
                .map_err(|_| ProjectFileError::InvalidToml)?;
            Ok(ProjectSourceRead {
                document,
                present: true,
                bytes: bytes.to_vec(),
                signature,
                observation,
            })
        }
    }
}

#[cfg(unix)]
fn open_unix_dir(path: &Path) -> Result<File, ProjectFileError> {
    use rustix::fs::{open, Mode, OFlags};

    let fd = open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )
    .map_err(map_errno)?;
    Ok(File::from(fd))
}

#[cfg(unix)]
fn unix_metadata(stat: &rustix::fs::Stat) -> FileMetadata {
    use rustix::fs::FileType;

    let file_type = FileType::from_raw_mode(stat.st_mode);
    FileMetadata {
        regular: file_type.is_file(),
        len: stat.st_size.max(0) as u64,
        device: stat.st_dev as u64,
        inode: stat.st_ino as u64,
        owner: stat.st_uid as u32,
        group: stat.st_gid as u32,
        mode: (stat.st_mode & 0o7777) as u32,
    }
}

#[cfg(unix)]
fn unix_directory_identity(parent: &File) -> Result<DirectoryIdentity, ProjectFileError> {
    use rustix::fs::{fstat, FileType};

    let stat = fstat(parent).map_err(map_errno)?;
    if !FileType::from_raw_mode(stat.st_mode).is_dir() {
        return Err(ProjectFileError::UnsafeTarget);
    }
    Ok(DirectoryIdentity {
        device: stat.st_dev as u64,
        inode: stat.st_ino as u64,
    })
}

#[cfg(unix)]
fn verify_unix_parent_path(
    path: &Path,
    pinned_parent: &File,
    expected: &DirectoryIdentity,
) -> Result<(), ProjectFileError> {
    let pinned = unix_directory_identity(pinned_parent)?;
    let named = open_unix_dir(path)?;
    let selected = unix_directory_identity(&named)?;
    if pinned != *expected || selected != *expected {
        return Err(ProjectFileError::Conflict);
    }
    Ok(())
}

fn matches_file_bytes(file: &mut File, expected: &[u8]) -> Result<bool, ProjectFileError> {
    file.seek(SeekFrom::Start(0)).map_err(map_io_error)?;
    let mut offset = 0;
    let mut buffer = [0u8; 8192];
    loop {
        let read = file.read(&mut buffer).map_err(map_io_error)?;
        if read == 0 {
            return Ok(offset == expected.len());
        }
        if expected.get(offset..offset.saturating_add(read)) != Some(&buffer[..read]) {
            return Ok(false);
        }
        offset += read;
    }
}

#[cfg(unix)]
fn read_unix_regular_bytes(
    parent: &File,
    leaf: &OsStr,
    file: &mut File,
    expected: &FileMetadata,
) -> Result<Vec<u8>, ProjectFileError> {
    use rustix::fs::{fstat, statat, AtFlags};

    let before_stat = fstat(&*file).map_err(map_errno)?;
    let before = unix_metadata(&before_stat);
    if !before.regular || before != *expected {
        return Err(ProjectFileError::Conflict);
    }
    let stamp_before = unix_write_stamp(&before_stat);
    let entry_before = unix_metadata(
        &statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(map_errno)?,
    );
    if entry_before != before {
        return Err(ProjectFileError::Conflict);
    }

    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(map_io_error)?;

    let after_stat = fstat(&*file).map_err(map_errno)?;
    let after = unix_metadata(&after_stat);
    let entry_after = unix_metadata(
        &statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(map_errno)?,
    );
    if unix_write_stamp(&after_stat) != stamp_before
        || after != before
        || entry_after != before
        || bytes.len() as u64 != before.len
    {
        return Err(ProjectFileError::Conflict);
    }
    Ok(bytes)
}

#[cfg(unix)]
struct UnixLeafInspection {
    metadata: Option<FileMetadata>,
    bytes: Option<Vec<u8>>,
}

#[cfg(unix)]
fn inspect_unix_leaf(
    parent: &File,
    leaf: &OsStr,
) -> Result<UnixLeafInspection, ProjectFileError> {
    use rustix::fs::{openat, statat, AtFlags, Mode, OFlags};

    let entry_stat = match statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => stat,
        Err(error) if is_errno_kind(error, std::io::ErrorKind::NotFound) => {
            return Ok(UnixLeafInspection {
                metadata: None,
                bytes: None,
            });
        }
        Err(error) => return Err(map_errno(error)),
    };
    let entry_metadata = unix_metadata(&entry_stat);
    if !entry_metadata.regular {
        return Err(ProjectFileError::UnsafeTarget);
    }
    let fd = openat(
        parent,
        leaf,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(map_errno)?;
    let mut file = File::from(fd);
    let opened = unix_metadata(&rustix::fs::fstat(&file).map_err(map_errno)?);
    if opened != entry_metadata || !opened.regular {
        return Err(ProjectFileError::Conflict);
    }
    let bytes = read_unix_regular_bytes(parent, leaf, &mut file, &opened)?;
    Ok(UnixLeafInspection {
        metadata: Some(opened),
        bytes: Some(bytes),
    })
}

fn observe_project_file_inner(
    path: &Path,
) -> Result<ProjectFileObservation, ProjectFileError> {
    let parent_path = check_target_shape(path)?;

    #[cfg(unix)]
    {
        match fs::symlink_metadata(parent_path) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    return Err(ProjectFileError::UnsafeTarget);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(ProjectFileObservation::missing(None));
            }
            Err(error) => return Err(map_io_error(error)),
        }
        let parent = open_unix_dir(parent_path)?;
        let parent_identity = unix_directory_identity(&parent)?;
        verify_unix_parent_path(parent_path, &parent, &parent_identity)?;
        let leaf = path.file_name().ok_or(ProjectFileError::UnsafeTarget)?;
        let inspected = inspect_unix_leaf(&parent, leaf)?;
        verify_unix_parent_path(parent_path, &parent, &parent_identity)?;
        Ok(ProjectFileObservation {
            metadata: inspected.metadata,
            parent_identity: Some(parent_identity),
            regular_bytes: inspected.bytes,
        })
    }
    #[cfg(windows)]
    {
        let parent_identity = windows_parent_identity_if_present(parent_path)?;
        let Some(parent_identity) = parent_identity else {
            return Ok(ProjectFileObservation::missing(None));
        };
        let metadata = match fs::symlink_metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(ProjectFileObservation::missing(Some(parent_identity)));
            }
            Err(error) => return Err(map_io_error(error)),
        };
        let mut file = open_windows_regular(path, &metadata)?;
        let handle_meta = windows_metadata(&file)?;
        let before = windows_write_stamp(&file)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).map_err(map_io_error)?;
        let after = windows_write_stamp(&file)?;
        if before != after || handle_meta.len != bytes.len() as u64 {
            return Err(ProjectFileError::Conflict);
        }
        Ok(ProjectFileObservation {
            metadata: Some(handle_meta),
            parent_identity: Some(parent_identity),
            regular_bytes: Some(bytes),
        })
    }
    #[cfg(not(any(unix, windows)))]
    {
        Err(ProjectFileError::UnsafeTarget)
    }
}

fn observations_match_expected(
    current: &ProjectFileObservation,
    expected: &ProjectFileObservation,
) -> bool {
    if expected.is_missing() {
        current.is_missing()
    } else {
        current == expected
    }
}

/// Atomically creates or replaces a project target from a private same-directory temporary file.
///
/// Synchronous: intended to be called inside `tokio::task::spawn_blocking`. Before creating
/// `.rcode` or writing any temporary bytes, verifies the current target against `expected`
/// (`EditorError::Conflict` on mismatch) and invokes `authorize`. Invokes `authorize` a second
/// time at the final rename handoff: after staging, after the last full target-byte and
/// parent-identity recheck, and immediately before atomic rename (zero target re-reads after
/// `authorize` returns `Ok`). If `authorize` fails, the unpublished temporary file is removed
/// and zero rename occurs. Once rename handoff completes, there is no rollback.
pub(crate) fn atomic_save_project<F>(
    path: &Path,
    expected: &ProjectFileObservation,
    replacement: &str,
    authorize: F,
) -> Result<ProjectFileObservation, EditorError>
where
    F: Fn() -> Result<(), EditorError>,
{
    #[cfg(unix)]
    {
        atomic_save_unix(path, expected, replacement, authorize)
    }
    #[cfg(windows)]
    {
        atomic_save_windows(path, expected, replacement, authorize)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (path, expected, replacement, authorize);
        Err(EditorError::SaveFailed)
    }
}

#[cfg(unix)]
fn temporary_file_name() -> OsString {
    let id = NEXT_TEMP_FILE_ID.fetch_add(1, Ordering::Relaxed);
    let mut name = OsString::from(".rcode-config-save-");
    name.push(std::process::id().to_string());
    name.push("-");
    name.push(id.to_string());
    name.push(".tmp");
    name
}

#[cfg(unix)]
struct UnixTemporaryFile {
    name: OsString,
    parent: File,
    file: Option<File>,
    published: bool,
}

#[cfg(unix)]
impl UnixTemporaryFile {
    fn create(parent: &File) -> Result<Self, EditorError> {
        use rustix::fs::{openat, Mode, OFlags};

        let cleanup_parent = parent.try_clone().map_err(|_| save_failure())?;
        for _ in 0..128 {
            let name = temporary_file_name();
            let fd = match openat(
                parent,
                name.as_os_str(),
                OFlags::RDWR
                    | OFlags::CREATE
                    | OFlags::EXCL
                    | OFlags::CLOEXEC
                    | OFlags::NOFOLLOW,
                Mode::from_bits_retain(0o600),
            ) {
                Ok(fd) => fd,
                Err(error) if is_errno_kind(error, std::io::ErrorKind::AlreadyExists) => {
                    continue;
                }
                Err(_) => return Err(save_failure()),
            };
            return Ok(Self {
                name,
                parent: cleanup_parent,
                file: Some(File::from(fd)),
                published: false,
            });
        }
        Err(save_failure())
    }
}

#[cfg(unix)]
impl Drop for UnixTemporaryFile {
    fn drop(&mut self) {
        if self.published {
            return;
        }
        use rustix::fs::{fstat, statat, unlinkat, AtFlags};

        let owned_name_matches = self.file.as_ref().is_some_and(|file| {
            let Ok(handle_stat) = fstat(file) else {
                return false;
            };
            let Ok(entry_stat) =
                statat(&self.parent, self.name.as_os_str(), AtFlags::SYMLINK_NOFOLLOW)
            else {
                return false;
            };
            handle_stat.st_dev == entry_stat.st_dev && handle_stat.st_ino == entry_stat.st_ino
        });
        if owned_name_matches {
            let _ = unlinkat(&self.parent, self.name.as_os_str(), AtFlags::empty());
        }
    }
}

#[cfg(unix)]
fn ensure_unix_parent_dir(parent_path: &Path) -> Result<(), EditorError> {
    for _ in 0..2 {
        match fs::symlink_metadata(parent_path) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    return Err(save_failure());
                }
                return Ok(());
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                match fs::create_dir(parent_path) {
                    Ok(()) => return Ok(()),
                    Err(create_error)
                        if create_error.kind() == std::io::ErrorKind::AlreadyExists =>
                    {
                        continue;
                    }
                    Err(_) => return Err(save_failure()),
                }
            }
            Err(_) => return Err(save_failure()),
        }
    }
    Err(save_failure())
}

#[cfg(unix)]
fn apply_unix_attributes(
    file: &File,
    expected: Option<&FileMetadata>,
) -> Result<FileMetadata, EditorError> {
    use rustix::fs::{fchmod, fchown, fstat, Gid, Mode, Uid};

    let mode = expected.map_or(0o600, |meta| meta.mode);
    if let Some(meta) = expected {
        let current = unix_metadata(&fstat(file).map_err(|_| save_failure())?);
        if current.owner != meta.owner || current.group != meta.group {
            fchown(
                file,
                Some(Uid::from_raw(meta.owner as _)),
                Some(Gid::from_raw(meta.group as _)),
            )
            .map_err(|_| save_failure())?;
        }
    }
    fchmod(file, Mode::from_bits_retain(mode as _)).map_err(|_| save_failure())?;
    file.sync_all().map_err(|_| save_failure())?;
    let updated = unix_metadata(&fstat(file).map_err(|_| save_failure())?);
    if !updated.regular || updated.mode != mode {
        return Err(save_failure());
    }
    Ok(updated)
}

#[cfg(unix)]
fn check_unix_expected(
    parent: &File,
    parent_path: &Path,
    parent_identity: &DirectoryIdentity,
    leaf: &OsStr,
    expected: &ProjectFileObservation,
) -> Result<(), EditorError> {
    verify_unix_parent_path(parent_path, parent, parent_identity)
        .map_err(|_| EditorError::Conflict)?;
    let inspected = inspect_unix_leaf(parent, leaf).map_err(|error| match error {
        ProjectFileError::UnsafeTarget | ProjectFileError::Conflict => EditorError::Conflict,
        other => save_error_from_project(other),
    })?;
    let current = ProjectFileObservation {
        metadata: inspected.metadata,
        parent_identity: Some(parent_identity.clone()),
        regular_bytes: inspected.bytes,
    };
    if !observations_match_expected(&current, expected) {
        return Err(EditorError::Conflict);
    }
    verify_unix_parent_path(parent_path, parent, parent_identity)
        .map_err(|_| EditorError::Conflict)?;
    Ok(())
}

#[cfg(unix)]
fn verify_staged_name(
    parent: &File,
    temporary: &mut UnixTemporaryFile,
    expected: &FileMetadata,
    expected_bytes: &[u8],
) -> Result<(), EditorError> {
    use rustix::fs::{fstat, statat, AtFlags};

    let file = temporary.file.as_mut().ok_or_else(save_failure)?;
    let before_stat = fstat(&*file).map_err(|_| save_failure())?;
    let before_meta = unix_metadata(&before_stat);
    let entry_meta = unix_metadata(
        &statat(parent, temporary.name.as_os_str(), AtFlags::SYMLINK_NOFOLLOW)
            .map_err(|_| save_failure())?,
    );
    if &before_meta != expected || &entry_meta != expected {
        return Err(save_failure());
    }
    if !matches_file_bytes(&mut *file, expected_bytes).map_err(save_error_from_project)? {
        return Err(save_failure());
    }
    let after_stat = fstat(&*file).map_err(|_| save_failure())?;
    if unix_write_stamp(&after_stat) != unix_write_stamp(&before_stat) {
        return Err(save_failure());
    }
    Ok(())
}

#[cfg(unix)]
fn atomic_save_unix<F>(
    path: &Path,
    expected: &ProjectFileObservation,
    replacement: &str,
    authorize: F,
) -> Result<ProjectFileObservation, EditorError>
where
    F: Fn() -> Result<(), EditorError>,
{
    use rustix::fs::renameat;

    let parent_path = check_target_shape(path).map_err(save_error_from_project)?;
    let leaf = path.file_name().ok_or_else(save_failure)?;

    // Pre-staging gate: verify before any `.rcode` creation or temporary file write.
    match observe_project_file_inner(path) {
        Ok(current) => {
            if !observations_match_expected(&current, expected) {
                return Err(EditorError::Conflict);
            }
        }
        Err(ProjectFileError::UnsafeTarget | ProjectFileError::Conflict) => {
            return Err(EditorError::Conflict);
        }
        Err(error) => return Err(save_error_from_project(error)),
    }

    authorize()?;
    ensure_unix_parent_dir(parent_path)?;
    let parent = open_unix_dir(parent_path).map_err(save_error_from_project)?;
    let parent_identity = unix_directory_identity(&parent).map_err(save_error_from_project)?;
    verify_unix_parent_path(parent_path, &parent, &parent_identity)
        .map_err(save_error_from_project)?;

    check_unix_expected(&parent, parent_path, &parent_identity, leaf, expected)?;

    let replacement_bytes = replacement.as_bytes().to_vec();
    let mut temporary = UnixTemporaryFile::create(&parent)?;
    let staged_metadata = {
        let file = temporary.file.as_mut().ok_or_else(save_failure)?;
        file.write_all(&replacement_bytes)
            .map_err(|_| save_failure())?;
        file.flush().map_err(|_| save_failure())?;
        file.sync_all().map_err(|_| save_failure())?;
        apply_unix_attributes(file, expected.metadata.as_ref())?
    };
    verify_staged_name(&parent, &mut temporary, &staged_metadata, &replacement_bytes)?;

    check_unix_expected(&parent, parent_path, &parent_identity, leaf, expected)?;

    // Final authorization cutoff runs after the full byte/metadata recheck, immediately
    // before atomic rename handoff with no target re-read afterwards.
    authorize()?;
    renameat(&parent, &temporary.name, &parent, leaf).map_err(|_| save_failure())?;
    temporary.published = true;

    Ok(ProjectFileObservation {
        metadata: Some(staged_metadata),
        parent_identity: Some(parent_identity),
        regular_bytes: Some(replacement_bytes),
    })
}

// ---------------------------------------------------------------------------
// Windows atomic create/replace support (no owner/SID/DACL claims).
// ---------------------------------------------------------------------------

#[cfg(windows)]
const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
#[cfg(windows)]
const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
#[cfg(windows)]
const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;

#[cfg(windows)]
fn windows_metadata(file: &File) -> Result<FileMetadata, ProjectFileError> {
    use std::os::windows::fs::MetadataExt;

    let file_type = winapi_util::file::typ(file).map_err(map_io_error)?;
    if !file_type.is_disk() {
        return Err(ProjectFileError::UnsafeTarget);
    }
    let metadata = file.metadata().map_err(map_io_error)?;
    let information = winapi_util::file::information(file).map_err(map_io_error)?;
    Ok(FileMetadata {
        regular: metadata.is_file()
            && metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0,
        len: metadata.len(),
        volume_serial: information.volume_serial_number(),
        file_index: information.file_index(),
    })
}

#[cfg(windows)]
fn windows_write_stamp(file: &File) -> Result<(u64, u64), ProjectFileError> {
    let information = winapi_util::file::information(file).map_err(map_io_error)?;
    let last_write_time = information.last_write_time().ok_or(ProjectFileError::Io)?;
    Ok((last_write_time, information.file_size()))
}

#[cfg(windows)]
fn open_windows_regular(
    path: &Path,
    entry: &fs::Metadata,
) -> Result<File, ProjectFileError> {
    use std::os::windows::fs::{MetadataExt, OpenOptionsExt};

    if entry.file_type().is_symlink()
        || entry.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || !entry.is_file()
    {
        return Err(ProjectFileError::UnsafeTarget);
    }
    let mut options = OpenOptions::new();
    options
        .read(true)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .share_mode(0x0000_0001 | 0x0000_0004);
    let file = options.open(path).map_err(map_io_error)?;
    let handle_meta = windows_metadata(&file)?;
    if !handle_meta.regular {
        return Err(ProjectFileError::UnsafeTarget);
    }
    Ok(file)
}

#[cfg(windows)]
fn windows_parent_identity_if_present(
    parent_path: &Path,
) -> Result<Option<DirectoryIdentity>, ProjectFileError> {
    use std::os::windows::fs::{MetadataExt, OpenOptionsExt};

    match fs::symlink_metadata(parent_path) {
        Ok(metadata) => {
            if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
                || !metadata.is_dir()
            {
                return Err(ProjectFileError::UnsafeTarget);
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(map_io_error(error)),
    }
    let mut options = OpenOptions::new();
    options.read(true).custom_flags(FILE_FLAG_BACKUP_SEMANTICS);
    let handle = options.open(parent_path).map_err(map_io_error)?;
    let meta = windows_metadata(&handle)?;
    Ok(Some(DirectoryIdentity {
        volume_serial: meta.volume_serial,
        file_index: meta.file_index,
    }))
}

#[cfg(windows)]
struct WindowsTemporaryFile {
    path: PathBuf,
    file_index: u64,
    published: bool,
}

#[cfg(windows)]
impl Drop for WindowsTemporaryFile {
    fn drop(&mut self) {
        if self.published {
            return;
        }
        use std::os::windows::fs::OpenOptionsExt;

        let owned = (|| -> Option<bool> {
            let mut options = OpenOptions::new();
            options
                .read(true)
                .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
                .share_mode(0x0000_0001 | 0x0000_0004);
            let file = options.open(&self.path).ok()?;
            let information = winapi_util::file::information(&file).ok()?;
            Some(information.file_index() == self.file_index)
        })()
        .unwrap_or(false);
        if owned {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[cfg(windows)]
fn atomic_save_windows<F>(
    path: &Path,
    expected: &ProjectFileObservation,
    replacement: &str,
    authorize: F,
) -> Result<ProjectFileObservation, EditorError>
where
    F: Fn() -> Result<(), EditorError>,
{
    let parent_path = check_target_shape(path).map_err(save_error_from_project)?;
    let current = observe_project_file_inner(path).map_err(|error| match error {
        ProjectFileError::UnsafeTarget | ProjectFileError::Conflict => EditorError::Conflict,
        other => save_error_from_project(other),
    })?;
    if !observations_match_expected(&current, expected) {
        return Err(EditorError::Conflict);
    }
    authorize()?;
    if fs::symlink_metadata(parent_path).is_err() {
        fs::create_dir(parent_path).map_err(|_| save_failure())?;
    }
    let parent_identity = windows_parent_identity_if_present(parent_path)
        .map_err(save_error_from_project)?
        .ok_or_else(save_failure)?;

    let mut temp_created = None;
    for _ in 0..128 {
        let candidate = parent_path.join(temporary_file_name());
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(true);
        match options.open(&candidate) {
            Ok(file) => {
                temp_created = Some((candidate, file));
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(_) => return Err(save_failure()),
        }
    }
    let (temp_path, mut temp_file) = temp_created.ok_or_else(save_failure)?;
    let replacement_bytes = replacement.as_bytes().to_vec();
    temp_file
        .write_all(&replacement_bytes)
        .and_then(|()| temp_file.flush())
        .and_then(|()| temp_file.sync_all())
        .map_err(|_| save_failure())?;
    let staged_meta = windows_metadata(&temp_file).map_err(save_error_from_project)?;
    let file_index = staged_meta.file_index;
    let mut temporary = WindowsTemporaryFile {
        path: temp_path,
        file_index,
        published: false,
    };

    let verify_now = || -> Result<(), EditorError> {
        let latest = observe_project_file_inner(path).map_err(|error| match error {
            ProjectFileError::UnsafeTarget | ProjectFileError::Conflict => EditorError::Conflict,
            other => save_error_from_project(other),
        })?;
        if !observations_match_expected(&latest, expected) {
            return Err(EditorError::Conflict);
        }
        let latest_parent = windows_parent_identity_if_present(parent_path)
            .map_err(save_error_from_project)?
            .ok_or_else(save_failure)?;
        if latest_parent != parent_identity {
            return Err(EditorError::Conflict);
        }
        Ok(())
    };
    verify_now()?;
    drop(temp_file);
    authorize()?;
    fs::rename(&temporary.path, path).map_err(|_| save_failure())?;
    temporary.published = true;

    Ok(ProjectFileObservation {
        metadata: Some(staged_meta),
        parent_identity: Some(parent_identity),
        regular_bytes: Some(replacement_bytes),
    })
}

// ---------------------------------------------------------------------------
// Two logical project file watches backed by one native directory watch.
// ---------------------------------------------------------------------------

fn desired_watch_directory(canonical_cwd: &Path) -> PathBuf {
    let rc_dir = canonical_cwd.join(DOT_RCODE_DIR);
    match fs::symlink_metadata(&rc_dir) {
        Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => rc_dir,
        _ => canonical_cwd.to_path_buf(),
    }
}

/// One logical project target invalidation emitted by a workspace's watcher pair.
#[derive(Debug)]
pub(crate) struct ProjectWatchEvent {
    pub(crate) file: ProjectFile,
}

fn logical_targets_for_event(
    event: &Event,
    targets: &[PathBuf; 2],
    reattached: bool,
) -> [bool; 2] {
    if reattached {
        return [true, true];
    }
    [
        crate::watch::event_targets_file(event, Some(targets[0].as_path())),
        crate::watch::event_targets_file(event, Some(targets[1].as_path())),
    ]
}

struct LogicalWatchState {
    cwd: PathBuf,
    targets: [PathBuf; 2],
    watched_dir: PathBuf,
    watched_identity: Option<DirectoryIdentity>,
    out: UnboundedSender<ProjectWatchEvent>,
}

fn watch_directory_identity(dir: &Path) -> Option<DirectoryIdentity> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = fs::metadata(dir).ok()?;
        if !metadata.is_dir() {
            return None;
        }
        Some(DirectoryIdentity {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
    #[cfg(windows)]
    {
        windows_parent_identity_if_present(dir).ok().flatten()
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = dir;
        None
    }
}

fn needs_watch_reattach(state: &LogicalWatchState, desired: &Path) -> bool {
    desired != state.watched_dir
        || watch_directory_identity(desired) != state.watched_identity
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn handle_notify_result(
    state: &mut LogicalWatchState,
    watcher: &mut RecommendedWatcher,
    result: notify::Result<Event>,
) {
    let desired = desired_watch_directory(&state.cwd);
    let mut reattached = false;
    if needs_watch_reattach(state, &desired) {
        let next_identity = watch_directory_identity(&desired);
        if desired == state.watched_dir {
            // Same path but replaced directory inode: drop the stale watch on the old
            // directory before subscribing so path-keyed backends cannot unwatch the new one.
            let _ = watcher.unwatch(&state.watched_dir);
            match watcher.watch(&desired, RecursiveMode::NonRecursive) {
                Ok(()) => {
                    state.watched_identity = next_identity;
                    reattached = true;
                }
                Err(error) => {
                    state.watched_identity = None;
                    tracing::warn!(
                        %error,
                        "failed to reattach workspace configuration watcher directory"
                    );
                }
            }
        } else {
            match watcher.watch(&desired, RecursiveMode::NonRecursive) {
                Ok(()) => {
                    let _ = watcher.unwatch(&state.watched_dir);
                    state.watched_dir = desired;
                    state.watched_identity = next_identity;
                    reattached = true;
                }
                Err(error) => {
                    tracing::warn!(
                        %error,
                        "failed to reattach workspace configuration watcher directory"
                    );
                }
            }
        }
    }

    match result {
        Ok(event) => {
            let targets = logical_targets_for_event(&event, &state.targets, reattached);
            if targets[0] {
                let _ = state.out.send(ProjectWatchEvent {
                    file: ProjectFile::Shared,
                });
            }
            if targets[1] {
                let _ = state.out.send(ProjectWatchEvent {
                    file: ProjectFile::Local,
                });
            }
        }
        Err(_) => {
            // Backend error/overflow: conservatively invalidate both logical targets.
            let _ = state.out.send(ProjectWatchEvent {
                file: ProjectFile::Shared,
            });
            let _ = state.out.send(ProjectWatchEvent {
                file: ProjectFile::Local,
            });
        }
    }
}

/// Guard owning the two logical project file watchers (one native directory watch at a time).
///
/// While `.rcode` is absent, watches `canonical_cwd` solely to observe `.rcode` creation and
/// immediately reattaches to `.rcode`. Dropping the guard releases the native watcher and OS
/// handles and closes the event channel once drained. No task or debounce timer runs inside
/// this guard.
pub(crate) struct ProjectFileWatches {
    _watcher: Arc<Mutex<Option<RecommendedWatcher>>>,
    _state: Arc<Mutex<LogicalWatchState>>,
    _keepalive: UnboundedSender<ProjectWatchEvent>,
}

impl Drop for ProjectFileWatches {
    fn drop(&mut self) {
        // Take and drop the native watcher synchronously so OS handles and the callback's
        // raw sender are released immediately, which also stops the forwarding thread.
        let taken = lock_mutex(&self._watcher).take();
        drop(taken);
    }
}

/// Starts the two logical watches for `<cwd>/.rcode/config.toml` and `config.local.toml`.
///
/// When `watch_enabled` is false (or native watch setup fails), returns a live guard that
/// emits nothing and keeps `tx`'s receiver open without spinning (`CFG-EXC-03`).
pub(crate) fn watch_project_files(
    cwd: &Path,
    watch_enabled: bool,
    tx: UnboundedSender<ProjectWatchEvent>,
) -> ProjectFileWatches {
    let targets = [
        project_file_path(cwd, ProjectFile::Shared),
        project_file_path(cwd, ProjectFile::Local),
    ];
    let initial_dir = desired_watch_directory(cwd);
    let initial_identity = watch_directory_identity(&initial_dir);
    let state = Arc::new(Mutex::new(LogicalWatchState {
        cwd: cwd.to_path_buf(),
        targets,
        watched_dir: initial_dir.clone(),
        watched_identity: initial_identity,
        out: tx.clone(),
    }));
    let watcher_slot: Arc<Mutex<Option<RecommendedWatcher>>> = Arc::new(Mutex::new(None));

    if watch_enabled {
        // Native callbacks only enqueue into a non-blocking channel; directory watch
        // switches run on a dedicated forwarder thread, never reentrantly inside notify.
        let (raw_tx, raw_rx) = std::sync::mpsc::channel::<notify::Result<Event>>();
        match notify::recommended_watcher(move |result: notify::Result<Event>| {
            let _ = raw_tx.send(result);
        }) {
            Ok(mut watcher) => match watcher.watch(&initial_dir, RecursiveMode::NonRecursive) {
                Ok(()) => {
                    *lock_mutex(&watcher_slot) = Some(watcher);
                    let weak_watcher = Arc::downgrade(&watcher_slot);
                    let weak_state = Arc::downgrade(&state);
                    if let Err(error) = std::thread::Builder::new()
                        .name("rcode-project-files-watch".to_string())
                        .spawn(move || {
                            while let Ok(result) = raw_rx.recv() {
                                let (Some(watcher_slot), Some(state)) =
                                    (weak_watcher.upgrade(), weak_state.upgrade())
                                else {
                                    break;
                                };
                                let mut watcher_guard = lock_mutex(&watcher_slot);
                                let Some(watcher) = watcher_guard.as_mut() else {
                                    break;
                                };
                                let mut state_guard = lock_mutex(&state);
                                handle_notify_result(&mut state_guard, watcher, result);
                            }
                        })
                    {
                        tracing::warn!(%error, "failed to spawn project watcher forwarder");
                        let removed = lock_mutex(&watcher_slot).take();
                        drop(removed);
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "failed to start workspace configuration watcher");
                }
            },
            Err(error) => {
                tracing::warn!(%error, "failed to create workspace configuration watcher");
            }
        }
    }

    ProjectFileWatches {
        _watcher: watcher_slot,
        _state: state,
        _keepalive: tx,
    }
}

// ---------------------------------------------------------------------------
// Tests (`project_` / `workspace_`)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use notify::event::{AccessKind, DataChange, ModifyKind};
    use notify::EventKind;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::mpsc::{self, UnboundedReceiver};

    fn save_temp_leftovers(dir: &Path) -> Vec<PathBuf> {
        fs::read_dir(dir)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|entry| entry.path())
                    .filter(|path| {
                        path.file_name()
                            .and_then(OsStr::to_str)
                            .is_some_and(|name| name.starts_with(".rcode-config-save-"))
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    fn drain_events(receiver: &mut UnboundedReceiver<ProjectWatchEvent>) {
        while receiver.try_recv().is_ok() {}
    }

    async fn wait_for_target(
        receiver: &mut UnboundedReceiver<ProjectWatchEvent>,
        wanted: ProjectFile,
    ) -> bool {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            match tokio::time::timeout_at(deadline, receiver.recv()).await {
                Ok(Some(event)) if event.file == wanted => return true,
                Ok(Some(_)) => continue,
                Ok(None) | Err(_) => return false,
            }
        }
    }

    #[test]
    fn project_file_paths_and_canonical_workspace_are_exact() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        assert_eq!(
            project_file_path(&canonical, ProjectFile::Shared),
            canonical.join(".rcode").join("config.toml")
        );
        assert_eq!(
            project_file_path(&canonical, ProjectFile::Local),
            canonical.join(".rcode").join("config.local.toml")
        );
        let child = canonical.join("child");
        fs::create_dir(&child).expect("child dir");
        assert_ne!(
            validate_canonical_workspace(&child).expect("canonical child"),
            canonical
        );
        assert!(validate_canonical_workspace(&canonical.join("missing")).is_err());
    }

    #[test]
    fn project_observe_handles_missing_parent_absent_and_symlink_safely() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        let shared_path = project_file_path(&canonical, ProjectFile::Shared);
        let missing = observe_project_file(&shared_path).expect("missing parent observation");
        assert!(missing.is_missing());
        assert_eq!(missing.regular_bytes(), None);
        assert_eq!(missing.contents(), None);

        fs::create_dir(canonical.join(".rcode")).expect("create .rcode");
        let absent_leaf = observe_project_file(&shared_path).expect("absent leaf");
        assert!(absent_leaf.is_missing());

        fs::write(&shared_path, b"x = 1\n").expect("write target");
        let present = observe_project_file(&shared_path).expect("present observation");
        assert!(!present.is_missing());
        assert_eq!(present.regular_bytes(), Some(&b"x = 1\n"[..]));
        assert_eq!(present.contents(), Some("x = 1\n"));
        assert_ne!(present, absent_leaf);

        #[cfg(unix)]
        {
            let link_path = project_file_path(&canonical, ProjectFile::Local);
            std::os::unix::fs::symlink(&shared_path, &link_path).expect("symlink");
            assert_eq!(
                observe_project_file(&link_path),
                Err(EditorError::SaveFailed)
            );
        }

        fs::remove_file(&shared_path).expect("remove regular leaf");
        fs::create_dir(&shared_path).expect("create directory at leaf");
        assert_eq!(
            observe_project_file(&shared_path),
            Err(EditorError::SaveFailed)
        );
        assert_eq!(
            read_project_source(&shared_path, ProjectFile::Shared),
            Err(ProjectFileError::UnsafeTarget)
        );
    }

    #[test]
    fn project_read_source_distinguishes_absent_valid_malformed_and_never_executes() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        let path = project_file_path(&canonical, ProjectFile::Shared);

        let absent = read_project_source(&path, ProjectFile::Shared).expect("absent source");
        assert!(!absent.present);
        assert!(absent.bytes.is_empty());
        assert!(absent.document.is_empty());
        assert!(!absent.file_signature().present);

        let raw = b"title = 'demo'\ncmd = '!echo must-not-execute'\n";
        fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        fs::write(&path, raw).expect("write toml");
        let read = read_project_source(&path, ProjectFile::Shared).expect("valid source");
        assert!(read.present);
        assert_eq!(read.bytes, raw);
        assert_eq!(
            read.document.get("title").and_then(|value| value.as_str()),
            Some("demo")
        );
        assert_eq!(
            read.document.get("cmd").and_then(|value| value.as_str()),
            Some("!echo must-not-execute")
        );
        assert_eq!(
            read.observation,
            read_project_source(&path, ProjectFile::Shared)
                .expect("re-read")
                .observation
        );

        fs::write(&path, b"a = [").expect("write malformed");
        assert_eq!(
            read_project_source(&path, ProjectFile::Shared),
            Err(ProjectFileError::InvalidToml)
        );
        assert_eq!(
            read_project_source(&path, ProjectFile::Local),
            Err(ProjectFileError::UnsafeTarget)
        );
    }

    #[test]
    fn project_atomic_save_creates_parent_and_file_and_preserves_siblings() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        let rc_dir = canonical.join(".rcode");
        let shared_path = project_file_path(&canonical, ProjectFile::Shared);
        let local_path = project_file_path(&canonical, ProjectFile::Local);

        let expected = observe_project_file(&shared_path).expect("expected missing");
        assert!(expected.is_missing());
        let published = atomic_save_project(&shared_path, &expected, "a = 1\n", || Ok(()))
            .expect("create shared via atomic save");
        assert!(!published.is_missing());
        assert_eq!(published.contents(), Some("a = 1\n"));
        assert_eq!(observe_project_file(&shared_path).expect("observe"), published);
        assert!(!local_path.exists());

        fs::write(rc_dir.join("user-keep.txt"), b"keep").expect("user sentinel");
        let updated = atomic_save_project(&shared_path, &published, "a = 2\n", || Ok(()))
            .expect("replace shared");
        assert_eq!(updated.contents(), Some("a = 2\n"));
        assert_eq!(observe_project_file(&shared_path).expect("observe 2"), updated);

        let local_expected = observe_project_file(&local_path).expect("local missing");
        atomic_save_project(&local_path, &local_expected, "b = 9\n", || Ok(()))
            .expect("create local independently");
        assert_eq!(
            fs::read_to_string(&shared_path).expect("shared contents"),
            "a = 2\n"
        );
        assert_eq!(
            fs::read_to_string(&local_path).expect("local contents"),
            "b = 9\n"
        );
        assert_eq!(
            fs::read_to_string(rc_dir.join("user-keep.txt")).expect("sentinel"),
            "keep"
        );
        assert!(save_temp_leftovers(&rc_dir).is_empty());
    }

    #[test]
    fn project_atomic_save_conflict_blocks_overwrite_and_temp_leak() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        let rc_dir = canonical.join(".rcode");
        let path = project_file_path(&canonical, ProjectFile::Shared);
        let missing = observe_project_file(&path).expect("missing expected");

        atomic_save_project(&path, &missing, "base = true\n", || Ok(())).expect("seed file");
        let stale_plan = observe_project_file(&path).expect("stale plan");
        fs::write(&path, b"external = 42\n").expect("external edit");

        let called = AtomicBool::new(false);
        let result = atomic_save_project(&path, &stale_plan, "ours = 1\n", || {
            called.store(true, Ordering::SeqCst);
            Ok(())
        });
        assert_eq!(result, Err(EditorError::Conflict));
        assert!(
            !called.load(Ordering::SeqCst),
            "pre-staging conflict performs zero temp staging or rename hook"
        );
        assert_eq!(
            fs::read_to_string(&path).expect("external bytes intact"),
            "external = 42\n"
        );
        assert!(save_temp_leftovers(&rc_dir).is_empty());

        fs::remove_file(&path).expect("remove target");
        fs::write(&path, b"created-externally = true\n").expect("recreate externally");
        assert_eq!(
            atomic_save_project(&path, &missing, "x = 1\n", || Ok(())),
            Err(EditorError::Conflict)
        );
        assert_eq!(
            fs::read_to_string(&path).expect("external create intact"),
            "created-externally = true\n"
        );
    }

    #[test]
    fn project_atomic_save_pre_rename_hook_failure_removes_temp_and_never_renames() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        let rc_dir = canonical.join(".rcode");
        let path = project_file_path(&canonical, ProjectFile::Shared);

        fs::create_dir(&rc_dir).expect("mkdir .rcode");
        fs::write(&path, b"old = 1\n").expect("seed");
        let expected = observe_project_file(&path).expect("expected");
        let calls = AtomicUsize::new(0);
        let result = atomic_save_project(&path, &expected, "new = 2\n", || {
            if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                Err(EditorError::InvalidConfirmation)
            } else {
                Ok(())
            }
        });
        assert_eq!(result, Err(EditorError::InvalidConfirmation));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(fs::read_to_string(&path).expect("old intact"), "old = 1\n");
        assert!(save_temp_leftovers(&rc_dir).is_empty());

        let missing_path = project_file_path(&canonical, ProjectFile::Local);
        let missing_expected = observe_project_file(&missing_path).expect("missing expected");
        let create_revoked = atomic_save_project(
            &missing_path,
            &missing_expected,
            "revoked = true\n",
            || Err(EditorError::InvalidInput),
        );
        assert_eq!(create_revoked, Err(EditorError::InvalidInput));
        assert!(!missing_path.exists(), "revoked create must not publish target");
        assert!(save_temp_leftovers(&rc_dir).is_empty());
    }

    #[test]
    fn project_atomic_save_completed_handoff_is_not_rolled_back_by_later_revoke() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        let path = project_file_path(&canonical, ProjectFile::Shared);
        let expected = observe_project_file(&path).expect("expected missing");
        let mut granted = true;
        let published = atomic_save_project(&path, &expected, "kept = true\n", || {
            if granted {
                Ok(())
            } else {
                Err(EditorError::InvalidConfirmation)
            }
        })
        .expect("handoff completes");
        assert_eq!(published.contents(), Some("kept = true\n"));
        // Revocation observed only after rename handoff must not unlink or restore the file.
        granted = false;
        assert!(!granted);
        assert_eq!(
            fs::read_to_string(&path).expect("published file retained"),
            "kept = true\n"
        );
        assert_eq!(observe_project_file(&path).expect("observed"), published);
    }

    #[cfg(unix)]
    #[test]
    fn project_atomic_save_never_follows_symlink_swap_or_deletes_user_files() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        let rc_dir = canonical.join(".rcode");
        let path = project_file_path(&canonical, ProjectFile::Shared);
        fs::create_dir(&rc_dir).expect("mkdir .rcode");
        fs::write(&path, b"original = 1\n").expect("original target");
        let expected = observe_project_file(&path).expect("expected");

        let victim = dir.path().join("victim.toml");
        fs::write(&victim, b"victim = true\n").expect("victim");
        fs::remove_file(&path).expect("remove original");
        std::os::unix::fs::symlink(&victim, &path).expect("replace with symlink");

        let result = atomic_save_project(&path, &expected, "overwrite = true\n", || Ok(()));
        assert_eq!(result, Err(EditorError::Conflict));
        assert_eq!(
            fs::read_to_string(&victim).expect("victim untouched"),
            "victim = true\n"
        );
        assert!(save_temp_leftovers(&rc_dir).is_empty());
    }

    #[test]
    fn project_watch_classification_and_missing_parent_transition_rules() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        let targets = [
            project_file_path(&canonical, ProjectFile::Shared),
            project_file_path(&canonical, ProjectFile::Local),
        ];
        assert_eq!(desired_watch_directory(&canonical), canonical);

        let access = Event::new(EventKind::Access(AccessKind::Read)).add_path(targets[0].clone());
        assert_eq!(logical_targets_for_event(&access, &targets, false), [false, false]);

        let shared_modify = Event::new(EventKind::Modify(ModifyKind::Data(DataChange::Any)))
            .add_path(targets[0].clone());
        assert_eq!(
            logical_targets_for_event(&shared_modify, &targets, false),
            [true, false]
        );
        let local_modify = Event::new(EventKind::Modify(ModifyKind::Data(DataChange::Any)))
            .add_path(targets[1].clone());
        assert_eq!(
            logical_targets_for_event(&local_modify, &targets, false),
            [false, true]
        );
        assert_eq!(logical_targets_for_event(&access, &targets, true), [true, true]);

        let rc_dir = canonical.join(".rcode");
        fs::create_dir(&rc_dir).expect("create .rcode");
        assert_eq!(desired_watch_directory(&canonical), rc_dir);
        fs::remove_dir(&rc_dir).expect("remove .rcode");
        assert_eq!(desired_watch_directory(&canonical), canonical);
    }

    #[tokio::test]
    async fn project_watch_observes_missing_dot_rcode_create_and_replace() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        let (tx, mut rx) = mpsc::unbounded_channel();
        let guard = watch_project_files(&canonical, true, tx);
        assert!(lock_mutex(&guard._watcher).is_some());

        let rc_dir = canonical.join(".rcode");
        fs::create_dir(&rc_dir).expect("create .rcode while watching cwd");
        let shared_path = project_file_path(&canonical, ProjectFile::Shared);
        fs::write(&shared_path, b"v = 1\n").expect("create shared config");
        assert!(
            wait_for_target(&mut rx, ProjectFile::Shared).await,
            "expected Shared event after .rcode creation and initial file write"
        );

        drain_events(&mut rx);
        let staging = rc_dir.join("external-editor.tmp");
        fs::write(&staging, b"v = 2\n").expect("write external temp");
        fs::rename(&staging, &shared_path).expect("atomic rename replace");
        assert!(
            wait_for_target(&mut rx, ProjectFile::Shared).await,
            "expected Shared event for atomic replacement"
        );

        drain_events(&mut rx);
        let local_path = project_file_path(&canonical, ProjectFile::Local);
        fs::write(&local_path, b"l = 1\n").expect("create local config");
        assert!(
            wait_for_target(&mut rx, ProjectFile::Local).await,
            "expected Local event for local file create"
        );
        drop(guard);

        // watch_enabled = false holds no native watcher and keeps the receiver open silently.
        let (disabled_tx, mut disabled_rx) = mpsc::unbounded_channel();
        let disabled_guard = watch_project_files(&canonical, false, disabled_tx);
        assert!(lock_mutex(&disabled_guard._watcher).is_none());
        fs::write(&shared_path, b"v = 3\n").expect("write while disabled");
        let waited = tokio::time::timeout(Duration::from_millis(150), disabled_rx.recv()).await;
        assert!(
            waited.is_err(),
            "disabled watch must neither emit nor close the channel prematurely"
        );
        drop(disabled_guard);
    }

    #[test]
    fn gate3_save_authorization_cutoffs_run_before_write_and_at_handoff() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        let rc_dir = canonical.join(".rcode");
        let path = project_file_path(&canonical, ProjectFile::Shared);

        // Pre-write revoke: zero `.rcode` creation and zero staging temp write.
        let missing = observe_project_file(&path).expect("missing expected");
        let denied_early = atomic_save_project(&path, &missing, "a = 1\n", || {
            Err(EditorError::InvalidInput)
        });
        assert_eq!(denied_early, Err(EditorError::InvalidInput));
        assert!(!rc_dir.exists(), "first auth cutoff precedes directory/temp writes");

        // Success: first call sees no write I/O yet; second call runs after staging and
        // before rename (target still absent on disk, temp file already written).
        let calls = AtomicUsize::new(0);
        let published = atomic_save_project(&path, &missing, "a = 1\n", || {
            let call = calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                assert!(!rc_dir.exists());
            } else {
                assert!(!path.exists(), "target must not be renamed before handoff check");
                assert!(!save_temp_leftovers(&rc_dir).is_empty());
            }
            Ok(())
        })
        .expect("authorized save publishes");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(published.contents(), Some("a = 1\n"));

        // Handoff revoke after staging: staged temp is removed, target bytes untouched.
        let expected = observe_project_file(&path).expect("expected present");
        let calls = AtomicUsize::new(0);
        let denied_handoff = atomic_save_project(&path, &expected, "a = 2\n", || {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Ok(())
            } else {
                assert_eq!(fs::read_to_string(&path).expect("read old"), "a = 1\n");
                Err(EditorError::InvalidConfirmation)
            }
        });
        assert_eq!(denied_handoff, Err(EditorError::InvalidConfirmation));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(fs::read_to_string(&path).expect("old intact"), "a = 1\n");
        assert!(save_temp_leftovers(&rc_dir).is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn gate3_save_rejects_same_size_and_same_byte_replacement_conflicts() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        let rc_dir = canonical.join(".rcode");
        let path = project_file_path(&canonical, ProjectFile::Shared);
        fs::create_dir(&rc_dir).expect("mkdir .rcode");
        fs::write(&path, b"a = 1\n").expect("seed target");
        let expected = observe_project_file(&path).expect("expected observation");

        // Same inode, same length, changed bytes: metadata-only checks would miss this.
        fs::write(&path, b"b = 2\n").expect("in-place same-size rewrite");
        let parent = open_unix_dir(&rc_dir).expect("open parent");
        let parent_identity = unix_directory_identity(&parent).expect("parent identity");
        assert_eq!(
            check_unix_expected(
                &parent,
                &rc_dir,
                &parent_identity,
                path.file_name().expect("leaf"),
                &expected,
            ),
            Err(EditorError::Conflict)
        );
        assert_eq!(
            atomic_save_project(&path, &expected, "c = 3\n", || Ok(())),
            Err(EditorError::Conflict)
        );
        assert_eq!(fs::read_to_string(&path).expect("rewrite kept"), "b = 2\n");

        // Same-byte atomic replacement (new inode, identical bytes) also conflicts.
        fs::write(&path, b"a = 1\n").expect("restore expected bytes");
        let restored = observe_project_file(&path).expect("restored observation");
        let replacement_tmp = rc_dir.join("other-editor.tmp");
        fs::write(&replacement_tmp, b"a = 1\n").expect("write same-byte replacement");
        fs::rename(&replacement_tmp, &path).expect("replace via rename");
        assert_eq!(fs::read_to_string(&path).expect("same bytes"), "a = 1\n");
        assert_ne!(
            observe_project_file(&path).expect("replaced observation"),
            restored
        );
        assert_eq!(
            atomic_save_project(&path, &restored, "d = 4\n", || Ok(())),
            Err(EditorError::Conflict)
        );
        assert_eq!(fs::read_to_string(&path).expect("replacement kept"), "a = 1\n");
        assert!(save_temp_leftovers(&rc_dir).is_empty());
    }

    #[test]
    fn gate3_watcher_reattaches_replaced_dot_rcode_with_same_path() {
        let dir = tempfile::tempdir().expect("temp workspace");
        let canonical = validate_canonical_workspace(dir.path()).expect("canonical cwd");
        let rc_dir = canonical.join(".rcode");
        fs::create_dir(&rc_dir).expect("create initial .rcode");
        let initial_identity = watch_directory_identity(&rc_dir).expect("initial identity");
        let (tx, _rx) = mpsc::unbounded_channel();
        let state = LogicalWatchState {
            cwd: canonical.clone(),
            targets: [
                project_file_path(&canonical, ProjectFile::Shared),
                project_file_path(&canonical, ProjectFile::Local),
            ],
            watched_dir: rc_dir.clone(),
            watched_identity: Some(initial_identity.clone()),
            out: tx,
        };
        assert!(!needs_watch_reattach(&state, &desired_watch_directory(&canonical)));

        // Rename old `.rcode` aside (keeping its inode alive) and recreate at the same path.
        let old_dir = canonical.join(".rcode-old");
        fs::rename(&rc_dir, &old_dir).expect("move old .rcode aside");
        fs::create_dir(&rc_dir).expect("recreate .rcode at same path");
        assert_eq!(desired_watch_directory(&canonical), rc_dir);
        assert_ne!(watch_directory_identity(&rc_dir), Some(initial_identity));
        assert!(needs_watch_reattach(&state, &desired_watch_directory(&canonical)));

        fs::remove_dir_all(&old_dir).expect("cleanup old directory");
    }

    #[test]
    fn workspace_watch_guard_is_send_and_static() {
        fn assert_send_static<T: Send + 'static>(_: &T) {}
        let (tx, _rx) = mpsc::unbounded_channel();
        let guard = ProjectFileWatches {
            _watcher: Arc::new(Mutex::new(None)),
            _state: Arc::new(Mutex::new(LogicalWatchState {
                cwd: PathBuf::from("."),
                targets: [
                    PathBuf::from("config.toml"),
                    PathBuf::from("config.local.toml"),
                ],
                watched_dir: PathBuf::from("."),
                watched_identity: None,
                out: tx.clone(),
            })),
            _keepalive: tx,
        };
        assert_send_static(&guard);
    }
}
